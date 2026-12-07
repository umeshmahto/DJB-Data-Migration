import os
import re
import time
import json
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
import requests

# --- CONFIGURATION ---
SEARCH_API_URL = "https://dev-djberp.nitcon.in/property-services/property/_search"
UPDATE_API_URL = "https://dev-djberp.nitcon.in/property-services/property/_update"

AUTH_TOKEN = os.getenv("DJB_AUTH_TOKEN", "").strip()
if not AUTH_TOKEN:
    raise RuntimeError(
        "ERROR: DJB_AUTH_TOKEN environment variable is not set! "
        "Run: export DJB_AUTH_TOKEN='your_token'"
    )

USER_UUID = os.getenv("DJB_USER_UUID", "780185e4-b5ba-42c0-a0e1-63a26c7a359f")
USER_ID = int(os.getenv("DJB_USER_ID", "866"))

SEARCH_TENANTS = ["dl", "dl.djb"]
EXCEL_FILE = "Sangam_Vihar_masterdata.xlsx"
SHEET_NAME = "data"
MIGRATION_REPORT_CSV = "sangam_vihar_final_migration_report.csv"

DB_FILE = "property_selective_update.db"
OUTPUT_CSV = "sangam_vihar_property_update_report.csv"
MAX_WORKERS = 4

# Expected mapping from Excel CAT to Property usageCategory & categoryType
CATEGORY_MAP = {
    "CAT I": ("Residential", "DOMESTIC"),
    "CAT IA": ("Residential", "DOMESTIC"),
    "CAT II": ("Commercial", "COMMERCIAL"),
    "CAT III": ("Industrial", "INDUSTRIAL"),
}

db_lock = threading.Lock()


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


def get_expected_category(cat_val):
    key = str(cat_val or "").strip().upper()
    key = re.sub(r"^(CAT)\s*(I+)$", r"\1 \2", key)
    return CATEGORY_MAP.get(key, ("Residential", "DOMESTIC"))


def get_request_info():
    return {
        "apiId": "Rainmaker",
        "authToken": AUTH_TOKEN,
        "userInfo": {
            "id": USER_ID,
            "userName": "6201033951",
            "name": "Umesh Kumar",
            "gender": "MALE",
            "mobileNumber": "6201033951",
            "emailId": "umesh@gmail.com",
            "type": "EMPLOYEE",
            "tenantId": "dl.djb",
            "roles": [
                {"code": "EMPLOYEE", "name": "Employee", "tenantId": "dl.djb"},
                {"code": "PT_CEMP", "name": "Property Service Employee", "tenantId": "dl.djb"},
                {"code": "CITIZEN", "name": "Citizen", "tenantId": "dl"},
            ],
            "uuid": USER_UUID,
        },
        "msgId": f"{int(time.time() * 1000)}|en_IN",
        "plainAccessRequest": {},
    }


def get_headers(prop_id=""):
    referer = (
        f"https://dev-djberp.nitcon.in/digit-ui/employee/commonpt/edit-property/{prop_id}"
        if prop_id
        else "https://dev-djberp.nitcon.in/digit-ui/employee/commonpt/search"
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


def init_db():
    with db_lock:
        conn = sqlite3.connect(DB_FILE)
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS selective_update_status (
                acctid TEXT PRIMARY KEY,
                property_id TEXT,
                cat_excel TEXT,
                expected_usage TEXT,
                expected_cat_type TEXT,
                action_taken TEXT,
                status TEXT,
                reason_or_error TEXT
            )
        """)
        conn.commit()
        conn.close()


def save_checkpoint(acctid, prop_id, cat_excel, exp_usage, exp_cat_type, action_taken, status, msg):
    with db_lock:
        conn = sqlite3.connect(DB_FILE)
        cur = conn.cursor()
        cur.execute("""
            INSERT OR REPLACE INTO selective_update_status
                (acctid, property_id, cat_excel, expected_usage, expected_cat_type, action_taken, status, reason_or_error)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (acctid, prop_id, cat_excel, exp_usage, exp_cat_type, action_taken, status, msg))
        conn.commit()
        conn.close()


def get_already_handled():
    if not os.path.exists(DB_FILE):
        return set()
    conn = sqlite3.connect(DB_FILE)
    cur = conn.cursor()
    cur.execute("SELECT acctid FROM selective_update_status WHERE status IN ('SUCCESS', 'SKIPPED')")
    rows = cur.fetchall()
    conn.close()
    return {format_10_digit_acctid(r[0]) for r in rows if format_10_digit_acctid(r[0])}


def load_known_property_ids():
    mapping = {}
    if os.path.exists(MIGRATION_REPORT_CSV):
        df_rep = pd.read_csv(MIGRATION_REPORT_CSV, dtype=str)
        for _, r in df_rep.iterrows():
            aid = format_10_digit_acctid(r.get("acctid"))
            pid = str(r.get("property_id") or "").strip()
            if aid and pid and pid.lower() != "nan":
                mapping[aid] = pid
    return mapping


def search_property(session, acct_10, known_prop_id=""):
    for tenant in SEARCH_TENANTS:
        param_candidates = [{"tenantId": tenant, "oldPropertyId": acct_10}]
        if known_prop_id:
            param_candidates.append({"tenantId": tenant, "propertyIds": known_prop_id})

        for params in param_candidates:
            try:
                resp = session.post(
                    SEARCH_API_URL,
                    params=params,
                    json={"RequestInfo": get_request_info()},
                    headers=get_headers(known_prop_id),
                    timeout=25,
                )
                if resp.status_code in (200, 201):
                    props = resp.json().get("Properties") or []
                    if props:
                        return props[0]
            except Exception as exc:
                print(f"[SEARCH ERR] {acct_10} ({tenant}): {exc}")
    return None


def needs_update(prop_obj, acct_10, exp_usage, exp_cat_type):
    mismatches = []

    curr_old_prop_id = str(prop_obj.get("oldPropertyId") or "").strip()
    if curr_old_prop_id != acct_10:
        mismatches.append(f"oldPropertyId: '{curr_old_prop_id}' -> '{acct_10}'")

    curr_usage = str(prop_obj.get("usageCategory") or "").strip()
    if curr_usage.upper() != exp_usage.upper():
        mismatches.append(f"usageCategory: '{curr_usage}' -> '{exp_usage}'")

    add_details = (
        prop_obj.get("additionalDetails")
        if isinstance(prop_obj.get("additionalDetails"), dict)
        else {}
    )
    curr_cat_type = str(add_details.get("categoryType") or "").strip()
    if curr_cat_type.upper() != exp_cat_type.upper():
        mismatches.append(f"additionalDetails.categoryType: '{curr_cat_type}' -> '{exp_cat_type}'")

    curr_prop_cat = str(add_details.get("propertyCategory") or "").strip()
    if curr_prop_cat and curr_prop_cat.upper() != exp_usage.upper():
        mismatches.append(f"additionalDetails.propertyCategory: '{curr_prop_cat}' -> '{exp_usage}'")

    curr_kno = format_10_digit_acctid(add_details.get("kno"))
    if curr_kno != acct_10:
        mismatches.append(f"additionalDetails.kno: '{curr_kno}' -> '{acct_10}'")

    return (len(mismatches) > 0), mismatches


def build_updated_property_payload(prop_obj, acct_10, exp_usage, exp_cat_type):
    updated_prop = dict(prop_obj)
    updated_prop["tenantId"] = updated_prop.get("tenantId") or "dl"
    updated_prop["oldPropertyId"] = acct_10
    updated_prop["usageCategory"] = exp_usage
    updated_prop["creationReason"] = "UPDATE"

    existing_wf = (
        dict(updated_prop["workflow"])
        if isinstance(updated_prop.get("workflow"), dict)
        else {}
    )
    updated_prop["workflow"] = {
        "action": existing_wf.get("action") or "OPEN",
        "businessService": existing_wf.get("businessService") or "PT.UPDATE",
        "moduleName": existing_wf.get("moduleName") or "PT",
        "tenantId": existing_wf.get("tenantId") or "dl",
    }

    add_details = (
        dict(updated_prop["additionalDetails"])
        if isinstance(updated_prop.get("additionalDetails"), dict)
        else {}
    )
    add_details["categoryType"] = exp_cat_type
    if "propertyCategory" in add_details:
        add_details["propertyCategory"] = exp_usage
    add_details["kno"] = acct_10
    updated_prop["additionalDetails"] = add_details

    return {
        "RequestInfo": get_request_info(),
        "Property": updated_prop,
    }


def process_one(session, row, known_map, log_payload=False):
    acct_10 = format_10_digit_acctid(row.get("ACCTID"))
    cat_excel = str(row.get("CAT") or "").strip()
    exp_usage, exp_cat_type = get_expected_category(cat_excel)
    known_pid = known_map.get(acct_10, "")

    if not acct_10:
        save_checkpoint("", known_pid, cat_excel, exp_usage, exp_cat_type, "NONE", "FAILED", "Missing ACCTID")
        return "FAILED"

    prop_obj = search_property(session, acct_10, known_pid)
    if not prop_obj:
        save_checkpoint(
            acct_10, known_pid, cat_excel, exp_usage, exp_cat_type,
            "NONE", "FAILED", "Property not found via _search"
        )
        return "FAILED"

    prop_id = str(prop_obj.get("propertyId") or known_pid or "").strip()
    should_update, mismatches = needs_update(prop_obj, acct_10, exp_usage, exp_cat_type)

    if not should_update:
        save_checkpoint(
            acct_10, prop_id, cat_excel, exp_usage, exp_cat_type,
            "SKIPPED", "SKIPPED", "Already matches expected category & oldPropertyId"
        )
        return "SKIPPED"

    payload = build_updated_property_payload(prop_obj, acct_10, exp_usage, exp_cat_type)
    if log_payload:
        print(f"\n--- UPDATE PAYLOAD FOR ACCTID {acct_10} (PropertyID: {prop_id}) ---")
        print("Mismatches:", mismatches)
        print(json.dumps(payload, indent=2))
        print("----------------------------------------------------------------\n")

    for attempt in range(3):
        try:
            resp = session.post(
                UPDATE_API_URL,
                json=payload,
                headers=get_headers(prop_id),
                timeout=30,
            )
            if resp.status_code in (200, 201):
                body = resp.json()
                if body.get("Properties"):
                    final_pid = str(body["Properties"][0].get("propertyId") or prop_id)
                    save_checkpoint(
                        acct_10, final_pid, cat_excel, exp_usage, exp_cat_type,
                        "UPDATED", "SUCCESS", "; ".join(mismatches)
                    )
                    return "UPDATED"
                err = f"No Properties in response: {str(body)[:200]}"
            else:
                err = f"HTTP {resp.status_code}: {resp.text[:200]}"

            if attempt == 2:
                save_checkpoint(
                    acct_10, prop_id, cat_excel, exp_usage, exp_cat_type,
                    "UPDATE_FAILED", "FAILED", err
                )
                return "FAILED"
            time.sleep(2)
        except Exception as exc:
            if attempt == 2:
                save_checkpoint(
                    acct_10, prop_id, cat_excel, exp_usage, exp_cat_type,
                    "UPDATE_FAILED", "FAILED", str(exc)
                )
                return "FAILED"
            time.sleep(2)

    return "FAILED"


def run_selective_update(limit=None, only_cat=None, log_payload=False):
    init_db()
    xls = pd.ExcelFile(EXCEL_FILE)
    sheet = SHEET_NAME if SHEET_NAME in xls.sheet_names else xls.sheet_names[0]
    df = pd.read_excel(xls, sheet_name=sheet, dtype=str)

    if only_cat:
        norm_target = re.sub(r"\s+", " ", only_cat.strip().upper())
        df = df[
            df["CAT"].fillna("").str.strip().str.upper().str.replace(r"\s+", " ", regex=True) == norm_target
        ].copy()

    known_map = load_known_property_ids()
    handled = get_already_handled()

    pending_rows = []
    for _, row in df.iterrows():
        acct_10 = format_10_digit_acctid(row.get("ACCTID"))
        if acct_10 and acct_10 not in handled:
            pending_rows.append(row)

    if limit is not None:
        pending_rows = pending_rows[:limit]

    print(f"Rows to inspect in this run: {len(pending_rows)}")
    if not pending_rows:
        print("Nothing left to inspect/update.")
        return

    counts = {"UPDATED": 0, "SKIPPED": 0, "FAILED": 0}
    start = time.time()

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [
                executor.submit(process_one, session, r, known_map, log_payload)
                for r in pending_rows
            ]
            for i, fut in enumerate(as_completed(futures), 1):
                res = fut.result()
                counts[res] = counts.get(res, 0) + 1
                if i % 25 == 0 or i == len(pending_rows):
                    elapsed = time.time() - start
                    rate = i / elapsed if elapsed > 0 else 0
                    print(
                        f"Progress: {i}/{len(pending_rows)} | Updated: {counts['UPDATED']} | "
                        f"Skipped: {counts['SKIPPED']} | Failed: {counts['FAILED']} | Rate: {rate:.2f}/s"
                    )

    conn = sqlite3.connect(DB_FILE)
    out_df = pd.read_sql_query("SELECT * FROM selective_update_status", conn)
    conn.close()
    out_df["acctid"] = out_df["acctid"].apply(format_10_digit_acctid)
    out_df.to_csv(OUTPUT_CSV, index=False)
    print(f"Done. Summary: {counts}. Report saved to {OUTPUT_CSV}")


if __name__ == "__main__":
    # Test with 1 record first: run_selective_update(limit=1, only_cat="CAT II", log_payload=True)
    # Then run full batch: run_selective_update(limit=None, only_cat=None, log_payload=False)
    run_selective_update(limit=None, only_cat=None, log_payload=False)