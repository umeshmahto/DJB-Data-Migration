import os
import re
import time
import json
import sqlite3
import threading
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
import requests

# --- CONFIGURATION ---
CREATE_METER_READING_URL = "https://dev-djberp.nitcon.in/ws-calculator/meterConnection/_create"
SEARCH_METER_READING_URL = "https://dev-djberp.nitcon.in/ws-calculator/meterConnection/_search"
WC_SEARCH_URL = "https://dev-djberp.nitcon.in/ws-services/wc/_search"

AUTH_TOKEN = os.getenv("DJB_AUTH_TOKEN", "").strip()
if not AUTH_TOKEN:
    raise RuntimeError(
        "ERROR: DJB_AUTH_TOKEN is not set! "
        "Run: export DJB_AUTH_TOKEN='your_token'"
    )

EMPLOYEE_UUID = os.getenv("DJB_EMP_UUID", "780185e4-b5ba-42c0-a0e1-63a26c7a359f")
EMPLOYEE_ID = int(os.getenv("DJB_EMP_ID", "866"))

TENANT_ID = "dl.djb"
MD_EXCEL_FILE = "2025-05_md.xlsx"
MD_SHEET_NAME = "2025-05"
MASTER_EXCEL_FILE = "Sangam_Vihar_masterdata.xlsx"

FIXED_BILLING_PERIOD = os.getenv("METER_BILLING_PERIOD", "").strip()

DEFAULT_LAST_READING = 0
WORKING_STATUS_CODES = {"WORKING", "OK"}

LOCKED_QUALITY_CODE_MAP = {
    "UNMT": "UNMT",
    "STP": "STP",
    "NUW": "NUW",
    "MLOC": "MLOC",
    "DUST": "DUST",
    "ADF": "ADF",
    "LOCKED": "LOCKED",
}

UNSUPPORTED_QUALITY_CODES = {
    c.strip().upper()
    for c in os.getenv("SKIP_QUALITY_CODES", "NUW").split(",")
    if c.strip()
}

METER_READING_DB = "wc_meter_reading_migration.db"
MAIN_REPORT_CSV = "sangam_vihar_meter_reading_report.csv"
SKIPPED_CODES_CSV = "sangam_vihar_meter_reading_skipped_codes.csv"
MAX_WORKERS = 2
PROGRESS_EVERY = 10

IST_TZ = timezone(timedelta(hours=5, minutes=30))
DAY_MS = 24 * 60 * 60 * 1000
db_lock = threading.Lock()
print_lock = threading.Lock()


def log_console(msg):
    with print_lock:
        print(msg, flush=True)


def format_10_digit_acctid(raw_val):
    if raw_val is None or pd.isna(raw_val):
        return ""
    s = str(raw_val).strip()
    if not s or s.lower() in {"nan", "none", "null"}:
        return ""
    if re.fullmatch(r"\d+\.0", s):
        s = s[:-2]
    if s.isdigit() and len(s) < 10:
        s = s.zfill(10)
    return s


def clean_code(raw_val):
    if raw_val is None or pd.isna(raw_val):
        return ""
    return re.sub(r"[^A-Za-z0-9_]+", "", str(raw_val)).strip().upper()


def parse_reading_str(raw_val):
    if raw_val is None or pd.isna(raw_val):
        return "0"
    s = str(raw_val).strip()
    if not s or s.lower() in {"nan", "none", "null", "na", "n/a", "-"}:
        return "0"
    if re.fullmatch(r"\d+\.0", s):
        s = s[:-2]
    try:
        num = float(s)
        if num < 0:
            return "0"
        return str(int(num)) if num.is_integer() else str(num)
    except ValueError:
        return "0"


def parse_excel_date_to_ist_ms(raw_val, fallback_ms=None):
    if raw_val is None or pd.isna(raw_val):
        return fallback_ms
    s = str(raw_val).strip()
    if not s or s.lower() in {"nan", "none", "null", "na", "n/a", "-"}:
        return fallback_ms
    if re.fullmatch(r"\d+(\.0)?", s):
        val_int = int(float(s))
        return val_int * 1000 if val_int < 10**11 else val_int
    ts = pd.to_datetime(s, errors="coerce")
    if pd.isna(ts):
        ts = pd.to_datetime(s, dayfirst=True, errors="coerce")
    if pd.isna(ts):
        return fallback_ms
    dt_ist = datetime(ts.year, ts.month, ts.day, 0, 0, 0, tzinfo=IST_TZ)
    return int(dt_ist.timestamp() * 1000)


def format_d_m_yyyy_ist(ms_val):
    dt_ist = datetime.fromtimestamp(int(ms_val) / 1000, tz=IST_TZ)
    return f"{dt_ist.day}/{dt_ist.month}/{dt_ist.year}"


def resolve_billing_period(last_date_ms, curr_date_ms):
    if FIXED_BILLING_PERIOD:
        return FIXED_BILLING_PERIOD
    return f"{format_d_m_yyyy_ist(last_date_ms)} - {format_d_m_yyyy_ist(curr_date_ms)}"


def resolve_meter_status_and_quality(raw_mtr_status):
    raw_code = clean_code(raw_mtr_status)
    if raw_code in WORKING_STATUS_CODES:
        return "Working", "OK", raw_code
    quality_code = LOCKED_QUALITY_CODE_MAP.get(raw_code) or (raw_code if raw_code else "UNMT")
    return "Locked", quality_code, raw_code


def init_db():
    with db_lock:
        conn = sqlite3.connect(METER_READING_DB)
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS meter_reading_status (
                acctid TEXT PRIMARY KEY,
                application_no TEXT,
                connection_no TEXT,
                billing_period TEXT,
                meter_status TEXT,
                reading_quality_code TEXT,
                current_reading TEXT,
                current_reading_date_ms INTEGER,
                status TEXT,
                reason_or_error TEXT
            )
        """)
        cur.execute("PRAGMA table_info(meter_reading_status)")
        existing_cols = {row[1] for row in cur.fetchall()}
        if "billing_period" not in existing_cols:
            cur.execute("ALTER TABLE meter_reading_status ADD COLUMN billing_period TEXT")
        conn.commit()
        conn.close()


def save_checkpoint(
    acctid, app_no, conn_no, billing_period, meter_status, quality_code,
    curr_reading, curr_date_ms, status, reason
):
    with db_lock:
        conn = sqlite3.connect(METER_READING_DB)
        cur = conn.cursor()
        cur.execute("""
            INSERT OR REPLACE INTO meter_reading_status
                (acctid, application_no, connection_no, billing_period, meter_status,
                 reading_quality_code, current_reading, current_reading_date_ms,
                 status, reason_or_error)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            acctid, app_no, conn_no, billing_period, meter_status, quality_code,
            str(curr_reading), curr_date_ms, status, reason
        ))
        conn.commit()
        conn.close()


def get_handled_acctids():
    if not os.path.exists(METER_READING_DB):
        return set()
    conn = sqlite3.connect(METER_READING_DB)
    cur = conn.cursor()
    cur.execute(
        "SELECT acctid FROM meter_reading_status "
        "WHERE status IN ('SUCCESS', 'ALREADY_EXISTS', 'SKIPPED_UNSUPPORTED_CODE')"
    )
    rows = cur.fetchall()
    conn.close()
    return {format_10_digit_acctid(r[0]) for r in rows if format_10_digit_acctid(r[0])}


def get_employee_request_info():
    return {
        "apiId": "Rainmaker",
        "authToken": AUTH_TOKEN,
        "userInfo": {
            "id": EMPLOYEE_ID,
            "userName": "6201033951",
            "salutation": None,
            "name": "Umesh Kumar",
            "gender": "MALE",
            "mobileNumber": "6201033951",
            "emailId": "umesh@gmail.com",
            "altContactNumber": "",
            "type": "EMPLOYEE",
            "active": True,
            "locale": "en_IN",
            "tenantId": TENANT_ID,
            "roles": [
                {"code": "EMPLOYEE", "name": "Employee", "tenantId": TENANT_ID},
                {"code": "WS_BILLING_CLERK", "name": "Water Supply Billing Clerk", "tenantId": TENANT_ID},
                {"code": "WS_CEMP", "name": "WS Counter Employee", "tenantId": TENANT_ID},
                {"code": "WS_APPROVER", "name": "WS Approver", "tenantId": TENANT_ID},
                {"code": "WS_ZRO", "name": "WS ZRO", "tenantId": TENANT_ID},
            ],
            "uuid": EMPLOYEE_UUID,
        },
        "msgId": f"{int(time.time() * 1000)}|en_IN",
        "plainAccessRequest": {},
    }


def get_headers(app_no=""):
    referer = (
        f"https://dev-djberp.nitcon.in/digit-ui/employee/ws/consumption-details"
        f"?applicationNo={app_no}&tenantId={TENANT_ID}&service=WATER&from=WS_COMMON_CONNECTION_DETAIL"
        if app_no
        else "https://dev-djberp.nitcon.in/digit-ui/employee/ws/inbox"
    )
    return {
        "accept": "application/json, text/plain, */*",
        "accept-language": "en-US,en;q=0.9",
        "authorization": f"Bearer {AUTH_TOKEN}",
        "content-type": "application/json;charset=UTF-8",
        "origin": "https://dev-djberp.nitcon.in",
        "referer": referer,
        "user-agent": (
            "Mozilla/5.0 (X11; Ubuntu; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
        ),
    }


def load_master_prior_lookup():
    prior_map = {}
    if not os.path.exists(MASTER_EXCEL_FILE):
        return prior_map

    xls = pd.ExcelFile(MASTER_EXCEL_FILE)
    sheet = "data" if "data" in xls.sheet_names else xls.sheet_names[0]
    df_m = pd.read_excel(xls, sheet_name=sheet, dtype=str)
    for _, r in df_m.iterrows():
        acct_10 = format_10_digit_acctid(r.get("ACCTID"))
        if not acct_10:
            continue
        read_val = parse_reading_str(r.get("ACTLRGMTRRD") or r.get("RGMTRRD"))
        date_ms = parse_excel_date_to_ist_ms(r.get("ACTLMTRRDDT") or r.get("PREVMTRRDDT"))
        prior_map[acct_10] = {
            "last_reading": int(float(read_val)),
            "last_date_ms": date_ms,
        }
    return prior_map


def load_md_rows():
    if not os.path.exists(MD_EXCEL_FILE):
        raise FileNotFoundError(f"ERROR: '{MD_EXCEL_FILE}' not found in {os.getcwd()}")

    xls = pd.ExcelFile(MD_EXCEL_FILE)
    sheet = MD_SHEET_NAME if MD_SHEET_NAME in xls.sheet_names else xls.sheet_names[0]
    df_md = pd.read_excel(xls, sheet_name=sheet, dtype=str)
    log_console(f"Loaded {len(df_md)} rows from '{MD_EXCEL_FILE}' [sheet: '{sheet}']")
    return df_md


def search_wc_and_last_reading(session, acct_10, curr_date_ms, master_prior):
    app_no = ""
    conn_no = ""
    init_read = DEFAULT_LAST_READING

    try:
        resp = session.post(
            WC_SEARCH_URL,
            params={"tenantId": TENANT_ID, "oldConnectionNumber": acct_10},
            json={"RequestInfo": get_employee_request_info()},
            headers=get_headers(),
            timeout=25,
        )
        if resp.status_code in (200, 201):
            wc_list = resp.json().get("WaterConnection") or []
            if wc_list:
                wc0 = wc_list[0] or {}
                app_no = str(wc0.get("applicationNo") or "").strip()
                conn_no = str(wc0.get("connectionNo") or "").strip()
                raw_init = wc0.get("initialMeterReading")
                if raw_init is not None and str(raw_init).strip() != "":
                    init_read = int(float(raw_init))
    except Exception as exc:
        log_console(f"[WC SEARCH ERR] oldConnectionNumber={acct_10}: {exc}")

    target_conn_no = conn_no or app_no
    if not target_conn_no:
        return "", "", DEFAULT_LAST_READING, None

    try:
        mr_resp = session.post(
            SEARCH_METER_READING_URL,
            params={"tenantId": TENANT_ID, "connectionNos": target_conn_no},
            json={"RequestInfo": get_employee_request_info()},
            headers=get_headers(app_no or target_conn_no),
            timeout=25,
        )
        if mr_resp.status_code in (200, 201):
            readings = mr_resp.json().get("meterReadings") or []
            if readings:
                latest = max(
                    readings,
                    key=lambda x: int(x.get("currentReadingDate") or 0)
                )
                prev_read = int(float(latest.get("currentReading") or init_read))
                prev_date_ms = int(latest.get("currentReadingDate") or 0)
                if 0 < prev_date_ms < curr_date_ms:
                    return app_no, target_conn_no, prev_read, prev_date_ms
    except Exception as exc:
        log_console(f"[MR SEARCH ERR] connectionNo={target_conn_no}: {exc}")

    prior = master_prior.get(acct_10) or {}
    if prior.get("last_date_ms") and prior["last_date_ms"] < curr_date_ms:
        return app_no, target_conn_no, prior.get("last_reading", init_read), prior["last_date_ms"]

    fallback_prev_ms = int(curr_date_ms) - (60 * DAY_MS)
    return app_no, target_conn_no, prior.get("last_reading", init_read), fallback_prev_ms


def build_meter_reading_payload(
    connection_no, billing_period, curr_reading, curr_date_ms,
    last_reading, last_date_ms, meter_status, quality_code
):
    return {
        "meterReadings": {
            "billingPeriod": billing_period,
            "connectionNo": connection_no,
            "currentReading": str(curr_reading),
            "currentReadingDate": int(curr_date_ms),
            "lastReading": last_reading,
            "lastReadingDate": int(last_date_ms),
            "meterStatus": meter_status,
            "readingQualityCode": quality_code,
            "tenantId": TENANT_ID,
        },
        "RequestInfo": get_employee_request_info(),
    }


def is_missing_mdms_code_error(resp_text, quality_code):
    txt = (resp_text or "").lower()
    qc = (quality_code or "").lower()
    if "billing_period" in txt or "billing period" in txt or "billing cycle" in txt:
        return False
    return ("readingqualitycode" in txt or "reading quality" in txt) and (
        qc in txt or "mdms" in txt or "not found" in txt or "invalid" in txt
    )


def export_reports():
    conn = sqlite3.connect(METER_READING_DB)
    df_all = pd.read_sql_query("SELECT * FROM meter_reading_status", conn)
    conn.close()

    if df_all.empty:
        return

    df_all["acctid"] = df_all["acctid"].apply(format_10_digit_acctid)
    df_all.to_csv(MAIN_REPORT_CSV, index=False)

    df_skipped = df_all[df_all["status"] == "SKIPPED_UNSUPPORTED_CODE"].copy()
    df_skipped.to_csv(SKIPPED_CODES_CSV, index=False)


def process_row(session, row, master_prior, log_payload=False):
    acct_10 = format_10_digit_acctid(row.get("ACCT_ID"))
    curr_reading = parse_reading_str(row.get("CURRENTREADING"))
    curr_date_ms = parse_excel_date_to_ist_ms(
        row.get("CURRENTREADATE"), fallback_ms=int(time.time() * 1000)
    )
    meter_status, quality_code, raw_code = resolve_meter_status_and_quality(
        row.get("MTR_STATUS")
    )

    if not acct_10:
        save_checkpoint(
            "", "", "", "", meter_status, quality_code,
            curr_reading, curr_date_ms, "FAILED", "Missing ACCT_ID in Excel"
        )
        return "FAILED", "Missing ACCT_ID"

    if quality_code in UNSUPPORTED_QUALITY_CODES:
        save_checkpoint(
            acct_10, "", "", "", meter_status, quality_code,
            curr_reading, curr_date_ms, "SKIPPED_UNSUPPORTED_CODE",
            f"Quality code '{quality_code}' (raw MTR_STATUS='{raw_code}') not in MDMS; skipped for now."
        )
        return "SKIPPED", f"{acct_10} [{quality_code}]"

    app_no, target_conn_no, last_reading, last_date_ms = search_wc_and_last_reading(
        session, acct_10, curr_date_ms, master_prior
    )
    if not target_conn_no or last_date_ms is None:
        save_checkpoint(
            acct_10, app_no, target_conn_no, "", meter_status, quality_code,
            curr_reading, curr_date_ms, "FAILED",
            f"No WaterConnection found for oldConnectionNumber={acct_10}"
        )
        return "FAILED", f"{acct_10} (WC not found)"

    if int(float(curr_reading)) < int(last_reading):
        curr_reading = str(last_reading)

    billing_period = resolve_billing_period(last_date_ms, curr_date_ms)

    payload = build_meter_reading_payload(
        target_conn_no, billing_period, curr_reading, curr_date_ms,
        last_reading, last_date_ms, meter_status, quality_code
    )

    if log_payload:
        safe_payload = json.loads(json.dumps(payload))
        if "RequestInfo" in safe_payload:
            safe_payload["RequestInfo"]["authToken"] = "<REDACTED>"
        log_console(
            f"\n--- DEBUG METER READING PAYLOAD FOR {target_conn_no} (oldConnectionNumber={acct_10}) ---\n"
            f"{json.dumps(safe_payload, indent=2)}\n"
            f"---------------------------------------------------------------------------------------"
        )

    for attempt in range(3):
        try:
            resp = session.post(
                CREATE_METER_READING_URL,
                json=payload,
                headers=get_headers(app_no or target_conn_no),
                timeout=30,
            )
            if resp.status_code in (200, 201):
                save_checkpoint(
                    acct_10, app_no, target_conn_no, billing_period, meter_status, quality_code,
                    curr_reading, curr_date_ms, "SUCCESS",
                    f"billingPeriod={billing_period}, meterStatus={meter_status}, qualityCode={quality_code}"
                )
                return "SUCCESS", f"{acct_10} -> {target_conn_no} ({billing_period})"

            if "INVALID_METER_READING_BILLING_PERIOD" in resp.text or "overlaps an existing billing cycle" in resp.text:
                save_checkpoint(
                    acct_10, app_no, target_conn_no, billing_period, meter_status, quality_code,
                    curr_reading, curr_date_ms, "ALREADY_EXISTS",
                    f"Billing period '{billing_period}' overlaps/exists on {target_conn_no}: {resp.text[:180]}"
                )
                return "ALREADY_EXISTS", f"{acct_10} -> {target_conn_no} ({billing_period})"

            if is_missing_mdms_code_error(resp.text, quality_code):
                save_checkpoint(
                    acct_10, app_no, target_conn_no, billing_period, meter_status, quality_code,
                    curr_reading, curr_date_ms, "SKIPPED_UNSUPPORTED_CODE",
                    f"Skipped unsupported MDMS code '{quality_code}': HTTP {resp.status_code} {resp.text[:180]}"
                )
                return "SKIPPED", f"{acct_10} [{quality_code}]"

            err = f"HTTP {resp.status_code}: {resp.text[:220]}"
            if attempt == 2:
                save_checkpoint(
                    acct_10, app_no, target_conn_no, billing_period, meter_status, quality_code,
                    curr_reading, curr_date_ms, "FAILED", err
                )
                return "FAILED", f"{acct_10} -> {target_conn_no}: {err}"
            time.sleep(2)
        except Exception as exc:
            if attempt == 2:
                save_checkpoint(
                    acct_10, app_no, target_conn_no, billing_period, meter_status, quality_code,
                    curr_reading, curr_date_ms, "FAILED", str(exc)
                )
                return "FAILED", f"{acct_10} -> {target_conn_no}: {exc}"
            time.sleep(2)

    return "FAILED", f"{acct_10} -> {target_conn_no}: max retries reached"


def run_meter_reading_migration(limit=None, log_payload=False):
    init_db()
    df_md = load_md_rows()
    master_prior = load_master_prior_lookup()
    handled = get_handled_acctids()

    pending_rows = []
    for _, row in df_md.iterrows():
        acct_10 = format_10_digit_acctid(row.get("ACCT_ID"))
        if acct_10 and acct_10 not in handled:
            pending_rows.append(row)

    if limit is not None:
        pending_rows = pending_rows[:limit]

    log_console(f"Meter readings to process in this run: {len(pending_rows)}")
    if not pending_rows:
        log_console("All pending meter readings already processed!")
        export_reports()
        return

    counts = {"SUCCESS": 0, "ALREADY_EXISTS": 0, "SKIPPED": 0, "FAILED": 0}
    start = time.time()

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [
                executor.submit(process_row, session, r, master_prior, log_payload)
                for r in pending_rows
            ]
            for i, fut in enumerate(as_completed(futures), 1):
                res, detail = fut.result()
                counts[res] = counts.get(res, 0) + 1
                elapsed = time.time() - start
                rate = i / elapsed if elapsed > 0 else 0

                if res == "FAILED" or (limit is not None and limit <= 10):
                    log_console(f"[{i}/{len(pending_rows)}] {res}: {detail}")

                if i % PROGRESS_EVERY == 0 or i == len(pending_rows):
                    log_console(
                        f"Progress: {i}/{len(pending_rows)} | Success: {counts['SUCCESS']} | "
                        f"AlreadyExists: {counts['ALREADY_EXISTS']} | Skipped: {counts['SKIPPED']} | "
                        f"Failed: {counts['FAILED']} | Elapsed: {elapsed:.1f}s | Rate: {rate:.2f}/s"
                    )

    export_reports()
    log_console("\n--- METER READING MIGRATION COMPLETED ---")
    log_console(f"Summary: {counts}")
    log_console(f"Main report: {MAIN_REPORT_CSV}")
    log_console(f"Skipped unsupported codes report: {SKIPPED_CODES_CSV}")


if __name__ == "__main__":
    run_meter_reading_migration(limit=None, log_payload=False)