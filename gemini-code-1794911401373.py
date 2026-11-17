import os
import re
import time
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
import requests

# --- CONFIGURATION ---
API_URL = "https://dev-djberp.nitcon.in/property-services/property/_create"
AUTH_TOKEN = os.getenv("DJB_AUTH_TOKEN", "").strip()
if not AUTH_TOKEN:
    raise RuntimeError("ERROR: DJB_AUTH_TOKEN environment variable is not set! Run: export DJB_AUTH_TOKEN='your_token'")  # Export your bearer token in terminal first
USER_UUID = os.getenv("DJB_USER_UUID", "d026732d-e098-4414-998d-8951ed2ae5d5")
USER_ID = int(os.getenv("DJB_USER_ID", "1163"))

EXCEL_FILE = "Sangam vihar data with dues.xlsx"
DB_CHECKPOINT = "migration_progress.db"
MAX_WORKERS = 8  # Safe concurrency level for stability

# Map DJB Water Category to MDMS Property/Usage codes
CATEGORY_MAP = {
    "CAT I":  ("Residential", "DOMESTIC"),
    "CAT IA": ("Residential", "DOMESTIC"),
    "CAT II": ("Commercial", "COMMERCIAL"),
    "CAT III": ("Industrial", "INDUSTRIAL"),
}

# Thread locks for database & mobile safety
db_lock = threading.Lock()
mobile_locks = {}
mobile_lock_guard = threading.Lock()

def get_mobile_lock(mobile: str) -> threading.Lock:
    with mobile_lock_guard:
        if mobile not in mobile_locks:
            mobile_locks[mobile] = threading.Lock()
        return mobile_locks[mobile]

def init_db():
    with db_lock:
        conn = sqlite3.connect(DB_CHECKPOINT)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS migration_status (
                acctid TEXT PRIMARY KEY,
                status TEXT,
                property_id TEXT,
                error_message TEXT
            )
        """)
        conn.commit()
        conn.close()

def parse_owner(raw_name):
    if pd.isna(raw_name) or not str(raw_name).strip():
        return "UNKNOWN OWNER", "FATHER", "NA", "MALE"
    
    name_str = str(raw_name).strip()
    gender = "FEMALE" if re.match(r"^(SMT|MS|MRS|KM)\b", name_str, re.I) else "MALE"
    
    # Extract relationship and guardian before stripping special characters
    match = re.search(r"\b(W/O|S/O|D/O)\b\.?\s*(.*)", name_str, flags=re.IGNORECASE)
    if match:
        owner_raw = name_str[:match.start()]
        rel = "HUSBAND" if match.group(1).upper() == "W/O" else "FATHER"
        guardian_raw = match.group(2)
    else:
        owner_raw = name_str
        rel = "FATHER"
        guardian_raw = "NA"

    # Sanitize owner name and guardian name to remove characters banned by egov-user pattern:
    # Banned: $ " < > ? . ~ ` ! @ # $ % ^ ( ) + = { } [ ] * , : ; “ ” ‘ ’
    clean_pattern = r'[\$\"<>?\.~`!@#\$%\^\(\)\+=\{\}\[\]\*,\:;“”‘’]'
    
    owner_name = re.sub(clean_pattern, '', owner_raw).strip()
    guardian = re.sub(clean_pattern, '', guardian_raw).strip() or "NA"
    
    if not owner_name:
        owner_name = "UNKNOWN OWNER"

    return owner_name, rel, guardian, gender

def parse_address(raw_addr):
    addr_str = str(raw_addr).strip() if pd.notna(raw_addr) else "SANGAM VIHAR, Delhi"
    pin_match = re.search(r"\b(110\d{3})\b", addr_str)
    pincode = pin_match.group(1) if pin_match else "110062"
    parts = [p.strip() for p in addr_str.split(",") if p.strip()]
    house_no = parts[0][:120] if parts else "NA"
    street = parts[1][:200] if len(parts) > 1 else "SANGAM VIHAR"
    return house_no, street, addr_str[:200], pincode

def clean_mobile(raw_phone):
    if pd.isna(raw_phone):
        return "9999999999"
    digits = re.sub(r"\D", "", str(raw_phone).split(".")[0])
    return digits[-10:] if len(digits) >= 10 else "9999999999"

def build_payload(row):
    acct_id = str(row["ACCTID"]).strip()
    owner_name, relationship, guardian, gender = parse_owner(row["CONNAME"])
    house_no, street, addr_line_1, pincode = parse_address(row["CONSUMER_ADDRESS"])
    mobile = clean_mobile(row["PHONE"])
    prop_cat, cat_type = CATEGORY_MAP.get(str(row["CAT"]).strip().upper(), ("Residential", "DOMESTIC"))

    owner_obj = {
        "fatherOrHusbandName": guardian,
        "gender": gender,
        "mobileNumber": mobile,
        "name": owner_name,
        "ownerType": "NONE",
        "relationship": relationship,
        "documents": [],
        "additionalDetails": {
            "ownerSequence": 0,
            "ownerName": owner_name
        },
        "status": "ACTIVE"
    }

    try:
        total_due = float(row["TOTALDUE"]) if pd.notna(row["TOTALDUE"]) else 0.0
    except ValueError:
        total_due = 0.0

    meter_num = str(row["MTR_NUMBER"]).strip() if pd.notna(row["MTR_NUMBER"]) and str(row["MTR_NUMBER"]).strip() != "nan" else None
    zone_loc = str(row["ZONE_LOCATION"]).strip() if pd.notna(row["ZONE_LOCATION"]) else "SANGAM VIHAR"

    return acct_id, mobile, {
        "RequestInfo": {
            "apiId": "Rainmaker",
            "authToken": AUTH_TOKEN,
            "userInfo": {
                "id": USER_ID,
                "uuid": USER_UUID,
                "tenantId": "dl",
                "type": "CITIZEN",
                "roles": [{"code": "CITIZEN", "name": "Citizen", "tenantId": "dl"}]
            },
            "msgId": f"{int(time.time() * 1000)}|en_IN",
            "plainAccessRequest": {}
        },
        "Property": {
            "tenantId": "dl",
            "oldPropertyId": acct_id,
            "propertyType": "ApartmentComplex",
            "usageCategory": prop_cat,
            "ownershipCategory": "INDIVIDUAL.SINGLEOWNER",
            "landArea": 50,
            "superBuiltUpArea": 50,
            "noOfFloors": 1,
            "heightOfTheBuilding": "10",
            "creationReason": "DATA_UPLOAD",  # Bypasses approval workflow and sets status ACTIVE
            "source": "MUNICIPAL_RECORDS",
            "channel": "MIGRATION",
            "address": {
                "city": "dl.djb",
                "houseNo": house_no,
                "street": street,
                "landmark": "SANGAM VIHAR",
                "pincode": pincode,
                "latitude": 28.5022,
                "longitude": 77.2415,
                "geoLocation": {"latitude": 28.5022, "longitude": 77.2415},
                "locality": {
                    "code": "W010L005",  # Update to exact Sangam Vihar locality code if needed
                    "name": "SANGAM VIHAR"
                },
                "addressLine1": addr_line_1,
                "addressLine2": "",
                "subLocality": "SANGAM VIHAR",
                "zone": zone_loc,
                "zroLocation": zone_loc,
                "addressType": "PERMANENT",
                "colonyMcdCategory": "F",
                "noOfFloors": "GROUND_FLOOR",
                "totalNoOfFloors": "1",
                "totalFloors": "1"
            },
            "owners": [owner_obj],
            "additionalDetails": {
                "isRainwaterHarvesting": False,
                "propertyType": "ApartmentComplex",
                "propertyCategory": prop_cat,
                "categoryType": cat_type,
                "waterConnectionUsageType": "Normal",
                "yearOfConstruction": "2015",
                "numberOfDwellingUnits": "1",
                "numberOfFloors": "GROUND_FLOOR",
                "noOfFloors": 1,
                "totalNoOfFloors": "1",
                "totalFloors": "1",
                "plotArea": "50",
                "builtUpArea": "50",
                "heightOfTheBuilding": "10",
                "kno": acct_id,
                "mrkey": str(row["MRKEY"]),
                "meterNumber": meter_num,
                "totalDue": total_due,
                "questions": [],
                "owners": [owner_obj]
            }
        }
    }

def process_row(session: requests.Session, row):
    acct_id, mobile, payload = build_payload(row)
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Authorization": f"Bearer {AUTH_TOKEN}",
        "Content-Type": "application/json;charset=UTF-8",
        "Origin": "https://dev-djberp.nitcon.in"
    }

    with get_mobile_lock(mobile):
        for attempt in range(3):
            try:
                resp = session.post(API_URL, json=payload, headers=headers, timeout=30)
                if resp.status_code in (200, 201):
                    body = resp.json()
                    if body.get("Properties"):
                        pt_id = body["Properties"][0]["propertyId"]
                        save_checkpoint(acct_id, "SUCCESS", pt_id, "")
                        return True
                    else:
                        err_msg = f"No Properties in response: {str(body)[:200]}"
                else:
                    err_msg = f"HTTP {resp.status_code}: {resp.text[:200]}"
                
                if attempt == 2:
                    save_checkpoint(acct_id, "FAILED", "", err_msg)
                    return False
                time.sleep(2)
            except Exception as exc:
                if attempt == 2:
                    save_checkpoint(acct_id, "ERROR", "", str(exc))
                    return False
                time.sleep(2)
    return False

def save_checkpoint(acctid, status, property_id, error_message):
    with db_lock:
        conn = sqlite3.connect(DB_CHECKPOINT)
        cursor = conn.cursor()
        cursor.execute("""
            INSERT OR REPLACE INTO migration_status (acctid, status, property_id, error_message)
            VALUES (?, ?, ?, ?)
        """, (acctid, status, property_id, error_message))
        conn.commit()
        conn.close()

def get_processed_acctids():
    if not os.path.exists(DB_CHECKPOINT):
        return set()
    conn = sqlite3.connect(DB_CHECKPOINT)
    cursor = conn.cursor()
    cursor.execute("SELECT acctid FROM migration_status WHERE status = 'SUCCESS'")
    rows = cursor.fetchall()
    conn.close()
    return {row[0] for row in rows}

def run_migration(limit=100):
    if not AUTH_TOKEN:
        raise RuntimeError("Environment variable DJB_AUTH_TOKEN is missing. Export it before running.")

    init_db()
    df = pd.read_excel(EXCEL_FILE, sheet_name="data")
    
    completed = get_processed_acctids()
    print(f"Total rows in Excel: {len(df)}")
    print(f"Already successfully migrated (Resuming): {len(completed)}")

    pending_rows = []
    for _, row in df.iterrows():
        acct_id = str(row["ACCTID"]).strip()
        if acct_id not in completed:
            pending_rows.append(row)

    if limit is not None:
        pending_rows = pending_rows[:limit]

    print(f"Rows to process in this run: {len(pending_rows)}")
    if not pending_rows:
        print("All records already migrated!")
        return

    success_count = 0
    fail_count = 0
    start_time = time.time()

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(process_row, session, row): row for row in pending_rows}
            
            for i, future in enumerate(as_completed(futures), 1):
                res = future.result()
                if res:
                    success_count += 1
                else:
                    fail_count += 1

                if i % 20 == 0 or i == len(pending_rows):
                    elapsed = time.time() - start_time
                    rate = i / elapsed if elapsed > 0 else 0
                    print(f"Progress: {i}/{len(pending_rows)} | Success: {success_count} | Failed: {fail_count} | Rate: {rate:.2f} req/s")

    print("\n--- BATCH MIGRATION COMPLETED ---")
    print(f"Successful: {success_count}")
    print(f"Failed/Errors: {fail_count}")

    conn = sqlite3.connect(DB_CHECKPOINT)
    export_df = pd.read_sql_query("SELECT * FROM migration_status", conn)
    conn.close()
    export_df.to_csv("sangam_vihar_final_migration_report.csv", index=False)
    print("Exported mapping report to: sangam_vihar_final_migration_report.csv")

if __name__ == "__main__":
    # Change limit=100 to limit=None when you are ready to migrate all 24,050 rows
    run_migration(limit=100)