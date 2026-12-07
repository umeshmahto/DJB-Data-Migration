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
UPDATE_API_URL = "https://dev-djberp.nitcon.in/ws-services/wc/_update"
SEARCH_API_URL = "https://dev-djberp.nitcon.in/ws-services/wc/_search"

AUTH_TOKEN = os.getenv("DJB_AUTH_TOKEN", "").strip()
if not AUTH_TOKEN:
    raise RuntimeError(
        "ERROR: DJB_AUTH_TOKEN environment variable is not set! "
        "Run: export DJB_AUTH_TOKEN='your_token'"
    )

CITIZEN_UUID = os.getenv("DJB_USER_UUID", "d026732d-e098-4414-998d-8951ed2ae5d5")
CITIZEN_ID = int(os.getenv("DJB_USER_ID", "1163"))
EMPLOYEE_UUID = os.getenv("DJB_EMP_UUID", "780185e4-b5ba-42c0-a0e1-63a26c7a359f")
EMPLOYEE_ID = int(os.getenv("DJB_EMP_ID", "866"))

TENANT_ID = "dl.djb"
WORKFLOW_ACTION = "ENTER_METER_DETAILS"
WORKFLOW_COMMENT = "ok"

# Strict meter reading & date source file
MD_EXCEL_FILE = "2025-04_md.xlsx"
MD_SHEET_NAME = "2025-04"

# Dummy plumber & meter defaults when not available
DUMMY_PLUMBER_PROVIDED_BY = "DJB"
DUMMY_PLUMBER_NAME = "DJB Plumber"
DUMMY_PLUMBER_LICENSE = "DJB"
DUMMY_PLUMBER_MOBILE = "9999999999"

DEFAULT_METER_MAKE = "KONARK"
DEFAULT_METER_SIZE = "12"
DEFAULT_FERRULE_SIZE = "14"

APPROVE_REPORT_FILE = "sangam_vihar_wc_approve_connection_report.csv"
FORWARD_ZRO_REPORT_FILE = "sangam_vihar_wc_forward_zro_report.csv"
FORWARD_DA_REPORT_FILE = "sangam_vihar_wc_forward_da_report.csv"
FORWARD_REPORT_FILE = "sangam_vihar_wc_forward_report.csv"
PAYMENT_REPORT_FILE = "sangam_vihar_wc_payment_report.csv"
UPDATE_REPORT_FILE = "sangam_vihar_wc_update_report.csv"
MIGRATION_REPORT_FILE = "sangam_vihar_wc_migration_report.csv"

METER_MD_DB = "wc_meter_md_progress.db"
OUTPUT_REPORT = "sangam_vihar_wc_meter_md_report.csv"
MAX_WORKERS = 2

IST_TZ = timezone(timedelta(hours=5, minutes=30))
db_lock = threading.Lock()


def format_10_digit_acctid(raw_val):
    """Preserves/restores 10-digit zero-padded connection/account ID (e.g. '0023029635')."""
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


def parse_reading_value(raw_val):
    """Parses CURRENTREADING from 2025-04_md.xlsx; returns 0 if blank/NaN."""
    if raw_val is None or pd.isna(raw_val):
        return 0
    s = str(raw_val).strip()
    if not s or s.lower() in {"nan", "none", "null", "na", "n/a", "-"}:
        return 0
    if re.fullmatch(r"\d+\.0", s):
        s = s[:-2]
    try:
        num = float(s)
        if num < 0:
            return 0
        return int(num) if num.is_integer() else num
    except ValueError:
        return 0


def parse_excel_date_to_ist_ms(raw_val):
    """Converts CURRENTREADATE (e.g., '2025-11-20' or '2025-11-20 00:00:00') to IST midnight epoch ms."""
    if raw_val is None or pd.isna(raw_val):
        return None
    s = str(raw_val).strip()
    if not s or s.lower() in {"nan", "none", "null", "na", "n/a", "-"}:
        return None

    # Handle already-numeric epoch values if present
    if re.fullmatch(r"\d+(\.0)?", s):
        val_int = int(float(s))
        return val_int * 1000 if val_int < 10**11 else val_int

    ts = pd.to_datetime(s, errors="coerce")
    if pd.isna(ts):
        ts = pd.to_datetime(s, dayfirst=True, errors="coerce")
    if pd.isna(ts):
        return None

    dt_ist = datetime(ts.year, ts.month, ts.day, 0, 0, 0, tzinfo=IST_TZ)
    return int(dt_ist.timestamp() * 1000)


def init_meter_db():
    with db_lock:
        conn = sqlite3.connect(METER_MD_DB)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS wc_meter_md_status (
                acctid TEXT PRIMARY KEY,
                application_no TEXT,
                initial_reading TEXT,
                execution_date_ms INTEGER,
                status TEXT,
                error_message TEXT
            )
        """)
        conn.commit()
        conn.close()


def get_citizen_request_info():
    return {
        "apiId": "Rainmaker",
        "authToken": AUTH_TOKEN,
        "userInfo": {
            "id": CITIZEN_ID,
            "userName": "8877119913",
            "salutation": None,
            "name": "Mahendra Bahubali",
            "gender": "MALE",
            "mobileNumber": "8877119913",
            "emailId": "bahu@gmail.com",
            "altContactNumber": None,
            "pan": None,
            "aadhaarNumber": None,
            "permanentAddress": None,
            "permanentCity": None,
            "permanentPinCode": None,
            "correspondenceAddress": None,
            "correspondenceCity": None,
            "correspondencePinCode": None,
            "alternatemobilenumber": None,
            "addresses": [
                {
                    "pinCode": "110075",
                    "city": "State",
                    "address": "KHARKARI ROAD",
                    "type": "PERMANENT",
                    "id": 4102,
                    "tenantId": "dl",
                    "userId": CITIZEN_ID,
                    "addressType": "PERMANENT",
                    "address2": "Goa",
                    "houseNumber": "H-987",
                    "houseName": "State",
                    "streetName": "America",
                    "landmark": "Local",
                    "locality": "W122L067",
                    "lastModifiedBy": None,
                    "lastModifiedDate": None,
                },
                {
                    "pinCode": None,
                    "city": None,
                    "address": "266823|ihzTMM3AhVr8M54i5VU3FQ==",
                    "type": "CORRESPONDENCE",
                    "id": 4114,
                    "tenantId": "dl",
                    "userId": CITIZEN_ID,
                    "addressType": "CORRESPONDENCE",
                    "address2": None,
                    "houseNumber": None,
                    "houseName": None,
                    "streetName": None,
                    "landmark": None,
                    "locality": None,
                    "lastModifiedBy": None,
                    "lastModifiedDate": None,
                },
            ],
            "active": True,
            "locale": None,
            "type": "CITIZEN",
            "accountLocked": False,
            "accountLockedDate": 0,
            "fatherOrHusbandName": "NA",
            "relationship": "HUSBAND",
            "signature": None,
            "bloodGroup": None,
            "photo": None,
            "identificationMark": None,
            "createdBy": 866,
            "lastModifiedBy": 123,
            "tenantId": "dl",
            "roles": [{"code": "CITIZEN", "name": "Citizen", "tenantId": "dl"}],
            "uuid": CITIZEN_UUID,
            "digilockerid": None,
            "createdDate": "12-06-2026 16:43:46",
            "lastModifiedDate": "07-10-2026 11:48:42",
            "dob": "2001-01-01",
            "pwdExpiryDate": "27-12-2026 19:53:01",
        },
        "msgId": f"{int(time.time() * 1000)}|en_IN",
        "plainAccessRequest": {},
    }


def get_employee_request_info():
    return {
        "apiId": "Rainmaker",
        "authToken": AUTH_TOKEN,
        "userInfo": {
            "id": EMPLOYEE_ID,
            "userName": "6201033951",
            "name": "Umesh Kumar",
            "gender": "MALE",
            "mobileNumber": "6201033951",
            "emailId": "umesh@gmail.com",
            "type": "EMPLOYEE",
            "tenantId": TENANT_ID,
            "roles": [
                {"code": "EMPLOYEE", "name": "Employee", "tenantId": TENANT_ID},
                {"code": "WS_CEMP", "name": "WS Counter Employee", "tenantId": TENANT_ID},
                {"code": "WS_APPROVER", "name": "WS Approver", "tenantId": TENANT_ID},
            ],
            "uuid": EMPLOYEE_UUID,
        },
        "msgId": f"{int(time.time() * 1000)}|en_IN",
        "plainAccessRequest": {},
    }


def get_headers(app_no=""):
    referer = (
        f"https://dev-djberp.nitcon.in/digit-ui/citizen/ws/activate-connection"
        f"?applicationNumber={app_no}&service=WATER&action={WORKFLOW_ACTION}"
        if app_no
        else "https://dev-djberp.nitcon.in/digit-ui/citizen/ws/my-applications"
    )
    return {
        "accept": "application/json, text/plain, */*",
        "accept-language": "en-US,en;q=0.9",
        "authorization": f"Bearer {AUTH_TOKEN}",
        "content-type": "application/json;charset=UTF-8",
        "origin": "https://dev-djberp.nitcon.in",
        "priority": "u=1, i",
        "referer": referer,
        "sec-ch-ua": '"Not:A-Brand";v="8", "Chromium";v="156"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Linux"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (X11; Ubuntu; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
        ),
    }


def load_md_lookup():
    """Strictly reads 2025-04_md.xlsx as string to preserve 10-digit ACCT_IDs, CURRENTREADING, and CURRENTREADATE."""
    if not os.path.exists(MD_EXCEL_FILE):
        raise FileNotFoundError(
            f"ERROR: '{MD_EXCEL_FILE}' not found in current directory ({os.getcwd()})!"
        )

    xls = pd.ExcelFile(MD_EXCEL_FILE)
    sheet = MD_SHEET_NAME if MD_SHEET_NAME in xls.sheet_names else xls.sheet_names[0]
    df_md = pd.read_excel(xls, sheet_name=sheet, dtype=str)

    md_map = {}
    for _, row in df_md.iterrows():
        acct_10 = format_10_digit_acctid(row.get("ACCT_ID"))
        if not acct_10:
            continue
        md_map[acct_10] = {
            "initial_reading": parse_reading_value(row.get("CURRENTREADING")),
            "read_date_ms": parse_excel_date_to_ist_ms(row.get("CURRENTREADATE")),
            "read_date_str": str(row.get("CURRENTREADATE") or "").strip(),
        }

    print(f"Loaded {len(md_map)} 10-digit accounts from '{MD_EXCEL_FILE}' [sheet: '{sheet}']")
    return md_map


def fetch_water_connection(session, application_no):
    """Fetches existing WaterConnection object from ws-services/wc/_search."""
    params = {
        "tenantId": TENANT_ID,
        "applicationNumber": application_no,
    }
    for req_info in (get_citizen_request_info(), get_employee_request_info()):
        try:
            resp = session.post(
                SEARCH_API_URL,
                params=params,
                json={"RequestInfo": req_info},
                headers=get_headers(application_no),
                timeout=25,
            )
            if resp.status_code in (200, 201):
                wc_list = resp.json().get("WaterConnection") or []
                if wc_list:
                    return wc_list[0]
        except Exception as e:
            print(f"Error fetching application {application_no}: {e}")
    return None


def build_meter_md_payload(wc_data, acct_10, initial_reading, target_date_ms):
    """Builds ENTER_METER_DETAILS payload with 10-digit oldConnectionNo, CURRENTREADING, and CURRENTREADATE."""
    wc = dict(wc_data) if isinstance(wc_data, dict) else {}
    existing_add = dict(wc.get("additionalDetails") or {})

    holders = wc.get("connectionHolders") or []
    default_owner_name = ""
    default_mobile = DUMMY_PLUMBER_MOBILE
    if holders and isinstance(holders, list):
        h0 = holders[0] or {}
        default_owner_name = " ".join(
            p
            for p in [
                str(h0.get("name") or "").strip(),
                str(h0.get("middleName") or "").strip(),
                str(h0.get("lastName") or "").strip(),
            ]
            if p
        ).strip()
        if h0.get("mobileNumber"):
            default_mobile = str(h0.get("mobileNumber")).strip()

    fetched_meter_id = str(wc.get("meterId") or existing_add.get("meterId") or "NA").strip() or "NA"

    plumber_info = [
        {
            "name": DUMMY_PLUMBER_NAME,
            "licenseNo": DUMMY_PLUMBER_LICENSE,
            "mobileNumber": DUMMY_PLUMBER_MOBILE,
        }
    ]

    additional_details = dict(existing_add)
    additional_details.update({
        "channel": existing_add.get("channel") or wc.get("channel") or "CITIZEN",
        "water": existing_add.get("water") if existing_add.get("water") is not None else True,
        "sewerage": existing_add.get("sewerage") if existing_add.get("sewerage") is not None else False,
        "service": existing_add.get("service") or "Water",
        "ownerName": existing_add.get("ownerName") or default_owner_name,
        "ownerContactNumber": existing_add.get("ownerContactNumber") or default_mobile,
        "plumberProvidedBy": existing_add.get("plumberProvidedBy") or DUMMY_PLUMBER_PROVIDED_BY,
        "plumberName": existing_add.get("plumberName") or DUMMY_PLUMBER_NAME,
        "plumberLicenseNo": existing_add.get("plumberLicenseNo") or DUMMY_PLUMBER_LICENSE,
        "plumberMobileNo": existing_add.get("plumberMobileNo") or DUMMY_PLUMBER_MOBILE,
        "plumberInfo": plumber_info,
        "meterMake": existing_add.get("meterMake") or DEFAULT_METER_MAKE,
        "meterNo": fetched_meter_id,
        "meterId": fetched_meter_id,
        "meterSize": existing_add.get("meterSize") or DEFAULT_METER_SIZE,
        "ferruleSize": existing_add.get("ferruleSize") or DEFAULT_FERRULE_SIZE,
        "initialMeterReading": initial_reading,
        "meterInstallationDate": target_date_ms,
        "connectionExecutionDate": target_date_ms,
        "comments": WORKFLOW_COMMENT,
    })
    additional_details.setdefault("zone", existing_add.get("zone") or "SANGAMVIHAR")
    additional_details.setdefault("locality", existing_add.get("locality") or "W175L023")
    additional_details.setdefault("propertyType", {"code": "", "name": ""})
    additional_details.setdefault("propertyCategory", {"code": "Residential", "name": "Residential"})

    existing_pi = dict(wc.get("processInstance") or {})
    pi_docs = (
        existing_pi.get("documents")
        if isinstance(existing_pi.get("documents"), list)
        else []
    )
    process_instance = {
        "action": WORKFLOW_ACTION,
        "comment": WORKFLOW_COMMENT,
        "documents": pi_docs,
    }
    if existing_pi.get("id"):
        process_instance["id"] = existing_pi["id"]
    if existing_pi.get("tenantId"):
        process_instance["tenantId"] = existing_pi["tenantId"]
    if existing_pi.get("businessService"):
        process_instance["businessService"] = existing_pi["businessService"]
    if existing_pi.get("moduleName"):
        process_instance["moduleName"] = existing_pi["moduleName"]

    formatted_holders = []
    for h in holders:
        h_copy = dict(h or {})
        if h_copy.get("ownerType") is None:
            h_copy["ownerType"] = ""
        formatted_holders.append(h_copy)

    existing_docs = wc.get("documents") if isinstance(wc.get("documents"), list) else []
    existing_wf_docs = wc.get("wfDocuments") if isinstance(wc.get("wfDocuments"), list) else []

    water_connection = {
        "id": wc.get("id"),
        "tenantId": wc.get("tenantId") or TENANT_ID,
        "propertyId": wc.get("propertyId"),
        "applicationNo": wc.get("applicationNo"),
        "applicationStatus": wc.get("applicationStatus"),
        "status": wc.get("status") or "Active",
        "connectionNo": wc.get("connectionNo"),
        # Full 10-digit connection/account number with leading zeros preserved
        "oldConnectionNo": acct_10,
        "documents": existing_docs,
        "plumberInfo": plumber_info,
        "roadType": wc.get("roadType"),
        "roadCuttingArea": wc.get("roadCuttingArea") if wc.get("roadCuttingArea") is not None else 0,
        "roadCuttingInfo": wc.get("roadCuttingInfo"),
        # Both dates set from Excel CURRENTREADATE
        "connectionExecutionDate": target_date_ms,
        "connectionCategory": wc.get("connectionCategory"),
        "connectionType": wc.get("connectionType") or "Metered",
        "additionalDetails": additional_details,
        "auditDetails": wc.get("auditDetails"),
        "processInstance": process_instance,
        "applicationType": wc.get("applicationType") or "NEW_WATER_CONNECTION",
        "dateEffectiveFrom": wc.get("dateEffectiveFrom") if wc.get("dateEffectiveFrom") is not None else 0,
        "connectionHolders": formatted_holders,
        "oldApplication": wc.get("oldApplication") if wc.get("oldApplication") is not None else False,
        "channel": wc.get("channel") or "CITIZEN",
        "disconnectionExecutionDate": wc.get("disconnectionExecutionDate") if wc.get("disconnectionExecutionDate") is not None else 0,
        "dueVerification": wc.get("dueVerification"),
        "inspectionInformation": wc.get("inspectionInformation"),
        "waterSource": wc.get("waterSource") or "GROUND.WELL",
        "meterId": fetched_meter_id,
        "meterInstallationDate": target_date_ms,
        "proposedPipeSize": wc.get("proposedPipeSize") if wc.get("proposedPipeSize") is not None else 0,
        "proposedTaps": wc.get("proposedTaps") if wc.get("proposedTaps") is not None else 0,
        "pipeSize": wc.get("pipeSize") if wc.get("pipeSize") is not None else 0,
        "noOfTaps": wc.get("noOfTaps") if wc.get("noOfTaps") is not None else 0,
        "isDisconnectionTemporary": wc.get("isDisconnectionTemporary") if wc.get("isDisconnectionTemporary") is not None else False,
        "disconnectionReason": wc.get("disconnectionReason"),
        "serviceType": "WATER",
        "meterNo": fetched_meter_id,
        "meterMake": existing_add.get("meterMake") or DEFAULT_METER_MAKE,
        "meterSize": existing_add.get("meterSize") or DEFAULT_METER_SIZE,
        "ferruleSize": existing_add.get("ferruleSize") or DEFAULT_FERRULE_SIZE,
        "initialMeterReading": initial_reading,
        "comment": WORKFLOW_COMMENT,
        "action": WORKFLOW_ACTION,
        "wfDocuments": existing_wf_docs,
    }

    return {
        "WaterConnection": water_connection,
        "reconnectRequest": False,
        "disconnectRequest": False,
        "RequestInfo": get_citizen_request_info(),
    }


def save_meter_checkpoint(acctid_10, app_no, initial_reading, exec_date_ms, status, error_message):
    with db_lock:
        conn = sqlite3.connect(METER_MD_DB)
        cursor = conn.cursor()
        cursor.execute("""
            INSERT OR REPLACE INTO wc_meter_md_status
                (acctid, application_no, initial_reading, execution_date_ms, status, error_message)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (acctid_10, app_no, str(initial_reading), exec_date_ms, status, error_message))
        conn.commit()
        conn.close()


def get_processed_meter_acctids():
    if not os.path.exists(METER_MD_DB):
        return set()
    conn = sqlite3.connect(METER_MD_DB)
    cursor = conn.cursor()
    cursor.execute("SELECT acctid FROM wc_meter_md_status WHERE status = 'SUCCESS'")
    rows = cursor.fetchall()
    conn.close()
    return {format_10_digit_acctid(row[0]) for row in rows if format_10_digit_acctid(row[0])}


def process_meter_row(session, row, md_map, log_payload=False):
    acct_10 = format_10_digit_acctid(row.get("acctid"))
    app_no = str(row.get("application_no") or row.get("connection_no") or "").strip()

    md_entry = md_map.get(acct_10, {})
    initial_reading = md_entry.get("initial_reading", 0)
    target_date_ms = md_entry.get("read_date_ms") or int(time.time() * 1000)

    if not app_no or app_no == "nan" or not app_no.startswith("WS_AP"):
        save_meter_checkpoint(
            acct_10, app_no, initial_reading, target_date_ms,
            "FAILED", "Invalid or missing application number."
        )
        return False

    wc_data = fetch_water_connection(session, app_no)
    if not wc_data:
        save_meter_checkpoint(
            acct_10, app_no, initial_reading, target_date_ms,
            "FAILED", "Could not fetch WaterConnection from server."
        )
        return False

    payload = build_meter_md_payload(wc_data, acct_10, initial_reading, target_date_ms)

    if log_payload:
        readable_dt = datetime.fromtimestamp(target_date_ms / 1000, tz=IST_TZ).strftime("%d/%m/%Y %H:%M:%S IST")
        print(f"\n--- DEBUG METER MD PAYLOAD FOR {app_no} (ACCTID {acct_10} | DATE {readable_dt}) ---")
        print(json.dumps(payload, indent=2))
        print("---------------------------------------------------------------------------------\n")

    for attempt in range(3):
        try:
            resp = session.post(
                UPDATE_API_URL,
                json=payload,
                headers=get_headers(app_no),
                timeout=30,
            )
            if resp.status_code in (200, 201):
                body = resp.json()
                updated_list = body.get("WaterConnection") or []
                if updated_list:
                    new_status = str(updated_list[0].get("applicationStatus") or "")
                    save_meter_checkpoint(
                        acct_10, app_no, initial_reading, target_date_ms,
                        "SUCCESS", f"Status: {new_status}" if new_status else ""
                    )
                    return True
                err_msg = f"No WaterConnection array in response: {str(body)[:200]}"
            else:
                err_msg = f"HTTP {resp.status_code}: {resp.text[:200]}"

            if attempt == 2:
                save_meter_checkpoint(
                    acct_10, app_no, initial_reading, target_date_ms,
                    "FAILED", err_msg
                )
                return False
            time.sleep(2)
        except Exception as exc:
            if attempt == 2:
                save_meter_checkpoint(
                    acct_10, app_no, initial_reading, target_date_ms,
                    "FAILED", str(exc)
                )
                return False
            time.sleep(2)
    return False


def get_source_dataframe():
    for path in (
        APPROVE_REPORT_FILE,
        FORWARD_ZRO_REPORT_FILE,
        FORWARD_DA_REPORT_FILE,
        FORWARD_REPORT_FILE,
        PAYMENT_REPORT_FILE,
        UPDATE_REPORT_FILE,
        MIGRATION_REPORT_FILE,
    ):
        if os.path.exists(path):
            df = pd.read_csv(path, dtype=str)
            df_ok = df[df["status"] == "SUCCESS"].copy()
            if not df_ok.empty:
                print(f"Using '{path}' ({len(df_ok)} successful records)")
                return df_ok
    return pd.DataFrame()


def run_meter_md(limit=1, log_payload=True):
    init_meter_db()
    df_success = get_source_dataframe()
    if df_success.empty:
        print("Error: No successful source records found in report CSV files!")
        return

    md_map = load_md_lookup()
    completed = get_processed_meter_acctids()
    print(f"Already submitted meter details: {len(completed)}")

    pending_rows = []
    for _, row in df_success.iterrows():
        acct_10 = format_10_digit_acctid(row.get("acctid"))
        if acct_10 and acct_10 not in completed:
            pending_rows.append(row)

    if limit is not None:
        pending_rows = pending_rows[:limit]

    print(f"Applications to process in this run: {len(pending_rows)}")
    if not pending_rows:
        print("All pending meter installation details already submitted!")
        return

    success_count = 0
    fail_count = 0
    start_time = time.time()

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {
                executor.submit(process_meter_row, session, row, md_map, log_payload): row
                for row in pending_rows
            }

            for i, future in enumerate(as_completed(futures), 1):
                if future.result():
                    success_count += 1
                else:
                    fail_count += 1

                elapsed = time.time() - start_time
                rate = i / elapsed if elapsed > 0 else 0
                print(
                    f"Progress: {i}/{len(pending_rows)} | Success: {success_count} | "
                    f"Failed: {fail_count} | Rate: {rate:.2f} req/s"
                )

    print("\n--- METER INSTALLATION (2025-04_md.xlsx) BATCH COMPLETED ---")
    print(f"Successful: {success_count}")
    print(f"Failed/Errors: {fail_count}")

    conn = sqlite3.connect(METER_MD_DB)
    export_df = pd.read_sql_query("SELECT * FROM wc_meter_md_status", conn)
    conn.close()
    export_df["acctid"] = export_df["acctid"].apply(format_10_digit_acctid)
    export_df.to_csv(OUTPUT_REPORT, index=False)
    print(f"Exported report to: {OUTPUT_REPORT}")


if __name__ == "__main__":
    # Test with 1 record first; then change to limit=None, log_payload=False for full batch
    run_meter_md(limit=None, log_payload=False)