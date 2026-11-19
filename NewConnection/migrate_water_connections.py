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
WC_API_URL = "https://dev-djberp.nitcon.in/ws-services/wc/_create"
PROPERTY_SEARCH_URL = "https://dev-djberp.nitcon.in/property-services/property/_search"

AUTH_TOKEN = os.getenv("DJB_AUTH_TOKEN", "").strip()
if not AUTH_TOKEN:
    raise RuntimeError("ERROR: DJB_AUTH_TOKEN environment variable is not set! Run: export DJB_AUTH_TOKEN='your_token'")

USER_UUID = os.getenv("DJB_USER_UUID", "d026732d-e098-4414-998d-8951ed2ae5d5")
USER_ID = int(os.getenv("DJB_USER_ID", "1163"))

EXCEL_FILE = "Sangam vihar data with dues.xlsx"
DB_CHECKPOINT = "migration_progress.db"         # Property migration database
WC_CHECKPOINT_DB = "wc_create_progress.db"     # Water Connection creation checkpoint
OUTPUT_REPORT = "sangam_vihar_wc_migration_report.csv"
MAX_WORKERS = 2  # Controlled concurrency for safe backend execution

# Category Mapping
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
            CREATE TABLE IF NOT EXISTS wc_create_status (
                acctid TEXT PRIMARY KEY,
                connection_no TEXT,
                status TEXT,
                error_message TEXT
            )
        """)
        conn.commit()
        conn.close()

def get_property_id(session, acctid):
    """Retrieve generated propertyId from local property DB or search API using oldPropertyId"""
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

    # 2. Fallback: Query Property Search API
    search_url = f"{PROPERTY_SEARCH_URL}?tenantId=dl.djb&oldPropertyId={acct_str}"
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
        resp = session.post(search_url, json=payload, headers=headers, timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            props = data.get("Properties", [])
            if props:
                pid = props[0].get("propertyId")
                if pid:
                    return pid
    except Exception as e:
        print(f"Property search error for {acct_str}: {e}")

    return "PG-PT-DJB-000641"  # Default fallback property ID if not found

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

def process_create_row(session, row, log_payload=False):
    acct_id = str(row["ACCTID"]).strip()
    property_id = get_property_id(session, acct_id)
    
    first_name, middle_name, last_name, rel, guardian = parse_name_parts(row["CONNAME"])
    mobile = clean_mobile(row["PHONE"])
    addr_str = str(row["CONSUMER_ADDRESS"]).strip() if pd.notna(row["CONSUMER_ADDRESS"]) else "Delhi"
    zone_loc = str(row["ZONE_LOCATION"]).strip() if pd.notna(row["ZONE_LOCATION"]) else "SANGAM VIHAR"
    locality_code = "W175L023"

    cat_raw = str(row.get("CAT", "CAT I")).strip().upper()
    prop_cat, _ = CATEGORY_MAP.get(cat_raw, ("Residential", "DOMESTIC"))

    full_name = f"{first_name} {last_name}".strip()

    payload = {
        "WaterConnection": {
            "water": True,
            "sewerage": False,
            "service": "Water",
            "propertyId": property_id,
            "tenantId": "dl.djb",
            "channel": "CITIZEN",
            "processInstance": {
                "action": "INITIATE"
            },
            "additionalDetails": {
                "water": True,
                "sewerage": False,
                "locality": locality_code,  # Persister PathNotFoundException fix
                "channel": "CITIZEN",
                "propertyType": {"code": "", "name": ""},
                "propertyCategory": {"code": prop_cat, "name": prop_cat}
            },
            "connectionHolders": [
                {
                    "name": first_name,
                    "middleName": middle_name,
                    "lastName": last_name,
                    "fatherOrHusbandName": guardian,
                    "relationship": rel,
                    "mobileNumber": mobile,
                    "watsAppMobileNumber": mobile,
                    "isWatsappSameAsMobile": True,
                    "gender": "",
                    "ownerType": "NONE",       # Explicit non-null master code
                    "type": "CITIZEN"
                }
            ],
            "property": {
                "propertyId": property_id,
                "tenantId": "dl.djb",
                "accountId": USER_UUID,
                "status": "ACTIVE",
                "address": {
                    "tenantId": "dl.djb",
                    "houseNo": addr_str.split(",")[0][:120],
                    "city": "Delhi",
                    "pincode": "110062",
                    "street": zone_loc,
                    "locality": {
                        "code": locality_code,
                        "name": zone_loc
                    },
                    "zone": zone_loc,
                    "zroLocation": zone_loc,
                    "addressLine1": addr_str[:200]
                },
                "owners": [
                    {
                        "name": full_name,
                        "mobileNumber": mobile,
                        "fatherOrHusbandName": guardian,
                        "relationship": rel,
                        "ownerType": "NONE",   # Explicit non-null master code
                        "type": "CITIZEN",
                        "tenantId": "dl",
                        "additionalDetails": {
                            "ownerName": full_name,
                            "ownerSequence": 0
                        }
                    }
                ],
                "creationReason": "CREATE",
                "usageCategory": prop_cat,
                "source": "MUNICIPAL_RECORDS",
                "channel": "CITIZEN",
                "additionalDetails": {
                    "zone": zone_loc,
                    "block": zone_loc,
                    "owners": [
                        {
                            "name": full_name,
                            "gender": "",
                            "status": "ACTIVE",
                            "documents": [],
                            "ownerType": "NONE",
                            "mobileNumber": mobile,
                            "relationship": rel,
                            "permanentAddress": "",
                            "additionalDetails": {
                                "ownerName": full_name,
                                "ownerSequence": 0
                            },
                            "fatherOrHusbandName": guardian,
                            "sameAsPropertyAddress": False
                        }
                    ],
                    "applicationStatus": "APPROVED"
                }
            },
            "documents": []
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

    if log_payload:
        print(f"\n--- DEBUG PAYLOAD FOR ACCTID {acct_id} ---")
        print(json.dumps(payload, indent=2))
        print("----------------------------------------\n")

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
                    save_checkpoint(acct_id, str(app_no), "SUCCESS", "")
                    return True
                err_msg = f"No WaterConnection array: {str(body)[:200]}"
            else:
                err_msg = f"HTTP {resp.status_code}: {resp.text[:200]}"

            if attempt == 2:
                save_checkpoint(acct_id, "", "FAILED", err_msg)
                return False
            time.sleep(2)
        except Exception as exc:
            if attempt == 2:
                save_checkpoint(acct_id, "", "FAILED", str(exc))
                return False
            time.sleep(2)
    return False

def save_checkpoint(acctid, connection_no, status, error_message):
    with db_lock:
        conn = sqlite3.connect(WC_CHECKPOINT_DB)
        cursor = conn.cursor()
        cursor.execute("""
            INSERT OR REPLACE INTO wc_create_status (acctid, connection_no, status, error_message)
            VALUES (?, ?, ?, ?)
        """, (acctid, connection_no, status, error_message))
        conn.commit()
        conn.close()

def get_completed_acctids():
    if not os.path.exists(WC_CHECKPOINT_DB):
        return set()
    conn = sqlite3.connect(WC_CHECKPOINT_DB)
    cursor = conn.cursor()
    cursor.execute("SELECT acctid FROM wc_create_status WHERE status = 'SUCCESS'")
    rows = cursor.fetchall()
    conn.close()
    return {row[0] for row in rows}

def run_migration(limit=1, log_payload=True):
    init_wc_db()
    df = pd.read_excel(EXCEL_FILE, sheet_name=0, engine='openpyxl')
    
    completed = get_completed_acctids()
    print(f"Total rows in Excel: {len(df)}")
    print(f"Already successfully created: {len(completed)}")

    pending_rows = []
    for _, row in df.iterrows():
        acct_id = str(row["ACCTID"]).strip()
        if acct_id not in completed:
            pending_rows.append(row)

    if limit is not None:
        pending_rows = pending_rows[:limit]

    print(f"Records to process in this run: {len(pending_rows)}")
    if not pending_rows:
        print("All records already created!")
        return

    success_count, fail_count = 0, 0
    start_time = time.time()

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(process_create_row, session, row, log_payload): row for row in pending_rows}
            
            for i, future in enumerate(as_completed(futures), 1):
                if future.result():
                    success_count += 1
                else:
                    fail_count += 1

                elapsed = time.time() - start_time
                rate = i / elapsed if elapsed > 0 else 0
                print(f"Progress: {i}/{len(pending_rows)} | Success: {success_count} | Failed: {fail_count} | Rate: {rate:.2f} req/s")

    print("\n--- BATCH COMPLETED ---")
    conn = sqlite3.connect(WC_CHECKPOINT_DB)
    export_df = pd.read_sql_query("SELECT * FROM wc_create_status", conn)
    conn.close()
    export_df.to_csv(OUTPUT_REPORT, index=False)
    print(f"Exported report to: {OUTPUT_REPORT}")

if __name__ == "__main__":
    run_migration(limit=100, log_payload=True)