import os
import re
import time
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
import requests

# --- CONFIGURATION ---
WC_API_URL = "https://dev-djberp.nitcon.in/ws-services/wc/_create"
AUTH_TOKEN = os.getenv("DJB_AUTH_TOKEN", "").strip()
if not AUTH_TOKEN:
    raise RuntimeError("ERROR: DJB_AUTH_TOKEN environment variable is not set! Run: export DJB_AUTH_TOKEN='your_token'")

USER_UUID = os.getenv("DJB_USER_UUID", "d026732d-e098-4414-998d-8951ed2ae5d5")
USER_ID = int(os.getenv("DJB_USER_ID", "1163"))

EXCEL_FILE = "Sangam vihar data with dues.xlsx"
DB_CHECKPOINT = "migration_progress.db"  # Property migration database
WC_CHECKPOINT_DB = "wc_migration_progress.db"
MAX_WORKERS = 4  # Safe concurrency level

# Map DJB Water Category to MDMS Property/Usage codes
CATEGORY_MAP = {
    "CAT I":  ("Residential", "DOMESTIC"),
    "CAT IA": ("Residential", "DOMESTIC"),
    "CAT II": ("Commercial", "COMMERCIAL"),
    "CAT III": ("Industrial", "INDUSTRIAL"),
}

db_lock = threading.Lock()

def init_wc_db():
    with db_lock:
        conn = sqlite3.connect(WC_CHECKPOINT_DB)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS wc_migration_status (
                acctid TEXT PRIMARY KEY,
                status TEXT,
                connection_no TEXT,
                error_message TEXT
            )
        """)
        conn.commit()
        conn.close()

def get_property_id_from_db(acctid):
    """Retrieve generated propertyId from SQLite DB or query server search API using oldPropertyId"""
    acct_str = str(acctid).strip()
    
    # 1. Check local property checkpoint DB first
    if os.path.exists(DB_CHECKPOINT):
        try:
            conn = sqlite3.connect(DB_CHECKPOINT)
            cursor = conn.cursor()
            cursor.execute("SELECT property_id FROM migration_status WHERE acctid = ? AND status = 'SUCCESS'", (acct_str,))
            row = cursor.fetchone()
            conn.close()
            if row and row[0]:
                return row[0]
        except Exception:
            pass

    # 2. Fallback: Query Property Search API using oldPropertyId in query params and body criteria
    search_url = f"https://dev-djberp.nitcon.in/property-services/property/_search?tenantId=dl.djb&oldPropertyId={acct_str}"
    
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Authorization": f"Bearer {AUTH_TOKEN}",
        "Content-Type": "application/json;charset=UTF-8",
        "Origin": "https://dev-djberp.nitcon.in"
    }
    
    payload = {
        "RequestInfo": {
            "apiId": "Rainmaker",
            "authToken": AUTH_TOKEN,
            "userInfo": {
                "id": USER_ID,
                "userName": "8877119913",
                "name": "Mahendra Bahubali",
                "gender": "MALE",
                "mobileNumber": "8877119913",
                "emailId": "bahu@gmail.com",
                "type": "CITIZEN",
                "tenantId": "dl",
                "roles": [{"code": "CITIZEN", "name": "Citizen", "tenantId": "dl"}],
                "uuid": USER_UUID
            }
        },
        "PropertyCriteria": {
            "tenantId": "dl.djb",
            "oldPropertyId": acct_str
        }
    }

    try:
        resp = requests.post(search_url, json=payload, headers=headers, timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            properties = data.get("Properties", [])
            if properties:
                pid = properties[0].get("propertyId")
                if pid:
                    return pid
    except Exception as e:
        print(f"API search error for ACCTID {acct_str}: {e}")

    return None

def parse_name_parts(raw_name):
    if pd.isna(raw_name) or not str(raw_name).strip():
        return "UNKNOWN", "", "", "FATHER", "NA"
    
    name_str = str(raw_name).strip()
    match = re.search(r"\b(W/O|S/O|D/O)\b\.?\s*(.*)", name_str, flags=re.IGNORECASE)
    if match:
        main_name = name_str[:match.start()]
        rel = "HUSBAND" if match.group(1).upper() == "W/O" else "FATHER"
        guardian_raw = match.group(2)
    else:
        main_name = name_str
        rel = "FATHER"
        guardian_raw = "NA"

    clean_pattern = r'[\$\"<>?\.~`!@#\$%\^\(\)\+=\{\}\[\]\*,\:;“”‘’]'
    cleaned_main = re.sub(clean_pattern, '', main_name).strip()
    guardian = re.sub(clean_pattern, '', guardian_raw).strip() or "NA"
    
    parts = cleaned_main.split()
    first_name = parts[0] if parts else "UNKNOWN"
    middle_name = " ".join(parts[1:-1]) if len(parts) > 2 else ""
    last_name = parts[-1] if len(parts) > 1 else ""

    return first_name, middle_name, last_name, rel, guardian

def clean_mobile(raw_phone):
    if pd.isna(raw_phone):
        return "9999999999"
    digits = re.sub(r"\D", "", str(raw_phone).split(".")[0])
    return digits[-10:] if len(digits) >= 10 else "9999999999"

def build_wc_payload(row, property_id):
    acct_id = str(row["ACCTID"]).strip()
    first_name, middle_name, last_name, rel, guardian = parse_name_parts(row["CONNAME"])
    mobile = clean_mobile(row["PHONE"])
    addr_str = str(row["CONSUMER_ADDRESS"]).strip() if pd.notna(row["CONSUMER_ADDRESS"]) else "Delhi"
    zone_loc = str(row["ZONE_LOCATION"]).strip() if pd.notna(row["ZONE_LOCATION"]) else "SANGAM VIHAR"
    
    cat_raw = str(row.get("CAT", "CAT I")).strip().upper()
    prop_cat, _ = CATEGORY_MAP.get(cat_raw, ("Residential", "DOMESTIC"))

    full_name = f"{first_name} {last_name}".strip()
    owner_obj = {
        "name": full_name,
        "mobileNumber": mobile,
        "gender": "MALE",
        "fatherOrHusbandName": guardian,
        "relationship": rel,
        "status": "ACTIVE",
        "ownerType": "",
        "documents": [],
        "additionalDetails": {
            "ownerName": full_name,
            "ownerSequence": 0
        }
    }

    return acct_id, {
        "WaterConnection": {
            "water": True,
            "sewerage": False,
            "propertyId": property_id,  # Required at root level of WaterConnection
            "connectionHolders": [
                {
                    "correspondenceAddress": "",
                    "fatherOrHusbandName": guardian,
                    "gender": "",
                    "mobileNumber": mobile,
                    "name": first_name,
                    "middleName": middle_name,
                    "lastName": last_name,
                    "emailId": "",
                    "watsAppMobileNumber": mobile,
                    "isWatsappSameAsMobile": True,
                    "ownerType": "",
                    "relationship": rel,
                    "sameAsPropertyAddress": False
                }
            ],
            "service": "Water",
            "property": {
                "id": "",
                "propertyId": property_id,
                "tenantId": "dl.djb",
                "status": "ACTIVE",
                "address": {
                    "tenantId": "dl.djb",
                    "houseNo": addr_str.split(",")[0][:120],
                    "city": "Delhi",
                    "pincode": "110062",
                    "street": zone_loc,
                    "locality": {
                        "code": "W010L005",
                        "name": zone_loc
                    },
                    "zone": zone_loc,
                    "zroLocation": zone_loc,
                    "addressLine1": addr_str[:200],
                    "addressLine2": ""
                },
                "owners": [owner_obj],
                "creationReason": "CREATE",
                "usageCategory": prop_cat,
                "noOfFloors": 1,
                "landArea": 50,
                "superBuiltUpArea": 50,
                "source": "MUNICIPAL_RECORDS",
                "channel": "SYSTEM",
                "additionalDetails": {
                    "zone": zone_loc,
                    "block": zone_loc,
                    "owners": [owner_obj],
                    "plotArea": "50",
                    "builtUpArea": "50",
                    "applicationStatus": "APPROVED"
                }
            },
            "documents": [],
            "tenantId": "dl.djb",
            "processInstance": {
                "action": "INITIATE"
            },
            "channel": "CITIZEN"
        },
        "disconnectRequest": False,
        "reconnectRequest": False,
        "RequestInfo": {
            "apiId": "Rainmaker",
            "authToken": AUTH_TOKEN,
            "userInfo": {
                "id": USER_ID,
                "userName": "8877119913",
                "name": "Mahendra Bahubali",
                "gender": "MALE",
                "mobileNumber": "8877119913",
                "emailId": "bahu@gmail.com",
                "type": "CITIZEN",
                "tenantId": "dl",
                "roles": [{"code": "CITIZEN", "name": "Citizen", "tenantId": "dl"}],
                "uuid": USER_UUID
            },
            "msgId": f"{int(time.time() * 1000)}|en_IN",
            "plainAccessRequest": {}
        }
    }

def process_wc_row(session: requests.Session, row):
    acct_id = str(row["ACCTID"]).strip()
    property_id = get_property_id_from_db(acct_id)
    
    if not property_id:
        save_wc_checkpoint(acct_id, "FAILED", "", "Property ID not found in property migration DB or server search.")
        return False

    _, payload = build_wc_payload(row, property_id)
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Authorization": f"Bearer {AUTH_TOKEN}",
        "Content-Type": "application/json;charset=UTF-8",
        "Origin": "https://dev-djberp.nitcon.in"
    }

    for attempt in range(3):
        try:
            resp = session.post(WC_API_URL, json=payload, headers=headers, timeout=30)
            if resp.status_code in (200, 201):
                body = resp.json()
                wc_list = body.get("WaterConnection", [])
                if wc_list:
                    app_no = wc_list[0].get("applicationNo", "SUCCESS")
                    save_wc_checkpoint(acctid=acct_id, status="SUCCESS", connection_no=str(app_no), error_message="")
                    return True
                else:
                    err_msg = f"No WaterConnection array in response: {str(body)[:200]}"
            else:
                err_msg = f"HTTP {resp.status_code}: {resp.text[:200]}"
            
            if attempt == 2:
                save_wc_checkpoint(acct_id, "FAILED", "", err_msg)
                return False
            time.sleep(2)
        except Exception as exc:
            if attempt == 2:
                save_wc_checkpoint(acct_id, "FAILED", "", str(exc))
                return False
            time.sleep(2)
    return False

def save_wc_checkpoint(acctid, status, connection_no, error_message):
    with db_lock:
        conn = sqlite3.connect(WC_CHECKPOINT_DB)
        cursor = conn.cursor()
        cursor.execute("""
            INSERT OR REPLACE INTO wc_migration_status (acctid, status, connection_no, error_message)
            VALUES (?, ?, ?, ?)
        """, (acctid, status, connection_no, error_message))
        conn.commit()
        conn.close()

def get_processed_wc_acctids():
    if not os.path.exists(WC_CHECKPOINT_DB):
        return set()
    conn = sqlite3.connect(WC_CHECKPOINT_DB)
    cursor = conn.cursor()
    cursor.execute("SELECT acctid FROM wc_migration_status WHERE status = 'SUCCESS'")
    rows = cursor.fetchall()
    conn.close()
    return {row[0] for row in rows}

def run_wc_migration(limit=10):
    init_wc_db()
    df = pd.read_excel(EXCEL_FILE, sheet_name="data")
    
    completed = get_processed_wc_acctids()
    print(f"Total rows in Excel: {len(df)}")
    print(f"Already successfully migrated water connections: {len(completed)}")

    pending_rows = []
    for _, row in df.iterrows():
        acct_id = str(row["ACCTID"]).strip()
        if acct_id not in completed:
            pending_rows.append(row)

    if limit is not None:
        pending_rows = pending_rows[:limit]

    print(f"Water connections to process in this run: {len(pending_rows)}")
    if not pending_rows:
        print("All water connections already migrated!")
        return

    success_count = 0
    fail_count = 0
    start_time = time.time()

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(process_wc_row, session, row): row for row in pending_rows}
            
            for i, future in enumerate(as_completed(futures), 1):
                res = future.result()
                if res:
                    success_count += 1
                else:
                    fail_count += 1

                elapsed = time.time() - start_time
                rate = i / elapsed if elapsed > 0 else 0
                print(f"Progress: {i}/{len(pending_rows)} | Success: {success_count} | Failed: {fail_count} | Rate: {rate:.2f} req/s")

    print("\n--- WATER CONNECTION MIGRATION BATCH COMPLETED ---")
    print(f"Successful: {success_count}")
    print(f"Failed/Errors: {fail_count}")

    conn = sqlite3.connect(WC_CHECKPOINT_DB)
    export_df = pd.read_sql_query("SELECT * FROM wc_migration_status", conn)
    conn.close()
    export_df.to_csv("sangam_vihar_wc_migration_report.csv", index=False)
    print("Exported water connection report to: sangam_vihar_wc_migration_report.csv")

if __name__ == "__main__":
    # Test with 10 records first; change to limit=None when ready for full migration
    run_wc_migration(limit=10)