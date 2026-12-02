import os
import time
import json
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
import requests

# --- CONFIGURATION ---
UPDATE_API_URL = "https://dev-djberp.nitcon.in/ws-services/wc/_update"
SEARCH_API_URL = "https://dev-djberp.nitcon.in/ws-services/wc/_search"

AUTH_TOKEN = os.getenv("DJB_AUTH_TOKEN", "").strip()
if not AUTH_TOKEN:
    raise RuntimeError("ERROR: DJB_AUTH_TOKEN environment variable is not set! Run: export DJB_AUTH_TOKEN='your_token'")

USER_UUID = os.getenv("DJB_USER_UUID", "d026732d-e098-4414-998d-8951ed2ae5d5")
USER_ID = int(os.getenv("DJB_USER_ID", "1163"))

REPORT_FILE = "sangam_vihar_wc_migration_report.csv"  # Contains generated application numbers
UPDATE_CHECKPOINT_DB = "wc_update_progress.db"
OUTPUT_REPORT = "sangam_vihar_wc_update_report.csv"
MAX_WORKERS = 4

db_lock = threading.Lock()

def init_update_db():
    with db_lock:
        conn = sqlite3.connect(UPDATE_CHECKPOINT_DB)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS wc_update_status (
                acctid TEXT PRIMARY KEY,
                application_no TEXT,
                status TEXT,
                error_message TEXT
            )
        """)
        conn.commit()
        conn.close()

def get_citizen_request_info():
    """Returns the exact Citizen RequestInfo block used during creation"""
    return {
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

def fetch_water_connection_details(session, application_no):
    """Fetch the full WaterConnection object from the server using Citizen RequestInfo"""
    search_url = f"{SEARCH_API_URL}?tenantId=dl.djb&applicationNumber={application_no}"
    
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Authorization": f"Bearer {AUTH_TOKEN}",
        "Content-Type": "application/json;charset=UTF-8",
        "Origin": "https://dev-djberp.nitcon.in"
    }
    
    payload = {
        "RequestInfo": get_citizen_request_info()
    }

    try:
        resp = session.post(search_url, json=payload, headers=headers, timeout=20)
        if resp.status_code == 200:
            data = resp.json()
            wc_list = data.get("WaterConnection", [])
            if wc_list:
                return wc_list[0]
    except Exception as e:
        print(f"Error fetching application {application_no}: {e}")
    return None

def process_update_row(session, row, log_payload=False):
    acct_id = str(row["acctid"]).strip()
    app_no = str(row["connection_no"]).strip()  # Holds applicationNo

    if not app_no or app_no == "nan" or not app_no.startswith("WS_AP"):
        save_update_checkpoint(acct_id, app_no, "FAILED", "Invalid or missing application number.")
        return False

    # 1. Fetch current application state from server
    wc_data = fetch_water_connection_details(session, app_no)
    if not wc_data:
        save_update_checkpoint(acct_id, app_no, "FAILED", "Could not fetch existing WaterConnection from server.")
        return False

    # 2. Modify processInstance action to submit/advance workflow
    wc_data["processInstance"]["action"] = "SUBMIT_APPLICATION"

    # 3. Construct update payload using Citizen RequestInfo
    payload = {
        "WaterConnection": wc_data,
        "disconnectRequest": False,
        "reconnectRequest": False,
        "RequestInfo": get_citizen_request_info()
    }

    if log_payload:
        print(f"\n--- DEBUG UPDATE PAYLOAD FOR APP {app_no} (ACCTID {acct_id}) ---")
        print(json.dumps(payload, indent=2))
        print("------------------------------------------------------------\n")

    headers = {
        "Accept": "application/json, text/plain, */*",
        "Authorization": f"Bearer {AUTH_TOKEN}",
        "Content-Type": "application/json;charset=UTF-8",
        "Origin": "https://dev-djberp.nitcon.in"
    }

    for attempt in range(3):
        try:
            resp = session.post(UPDATE_API_URL, json=payload, headers=headers, timeout=30)
            if resp.status_code in (200, 201):
                body = resp.json()
                updated_list = body.get("WaterConnection", [])
                if updated_list:
                    save_update_checkpoint(acct_id, app_no, "SUCCESS", "")
                    return True
                else:
                    err_msg = f"No WaterConnection array in update response: {str(body)[:200]}"
            else:
                err_msg = f"HTTP {resp.status_code}: {resp.text[:200]}"
            
            if attempt == 2:
                save_update_checkpoint(acct_id, app_no, "FAILED", err_msg)
                return False
            time.sleep(2)
        except Exception as exc:
            if attempt == 2:
                save_update_checkpoint(acct_id, app_no, "FAILED", str(exc))
                return False
            time.sleep(2)
    return False

def save_update_checkpoint(acctid, app_no, status, error_message):
    with db_lock:
        conn = sqlite3.connect(UPDATE_CHECKPOINT_DB)
        cursor = conn.cursor()
        cursor.execute("""
            INSERT OR REPLACE INTO wc_update_status (acctid, application_no, status, error_message)
            VALUES (?, ?, ?, ?)
        """, (acctid, app_no, status, error_message))
        conn.commit()
        conn.close()

def get_processed_update_acctids():
    if not os.path.exists(UPDATE_CHECKPOINT_DB):
        return set()
    conn = sqlite3.connect(UPDATE_CHECKPOINT_DB)
    cursor = conn.cursor()
    cursor.execute("SELECT acctid FROM wc_update_status WHERE status = 'SUCCESS'")
    rows = cursor.fetchall()
    conn.close()
    return {row[0] for row in rows}

def run_wc_updates(limit=1, log_payload=True):
    init_update_db()
    if not os.path.exists(REPORT_FILE):
        print(f"Error: Migration report file '{REPORT_FILE}' not found!")
        return

    df = pd.read_csv(REPORT_FILE)
    df_success = df[df['status'] == 'SUCCESS']
    
    completed = get_processed_update_acctids()
    print(f"Total successful applications in report: {len(df_success)}")
    print(f"Already updated water connections: {len(completed)}")

    pending_rows = []
    for _, row in df_success.iterrows():
        acct_id = str(row["acctid"]).strip()
        if acct_id not in completed:
            pending_rows.append(row)

    if limit is not None:
        pending_rows = pending_rows[:limit]

    print(f"Water connections to update in this run: {len(pending_rows)}")
    if not pending_rows:
        print("All water connections already updated!")
        return

    success_count = 0
    fail_count = 0
    start_time = time.time()

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(process_update_row, session, row, log_payload): row for row in pending_rows}
            
            for i, future in enumerate(as_completed(futures), 1):
                res = future.result()
                if res:
                    success_count += 1
                else:
                    fail_count += 1

                elapsed = time.time() - start_time
                rate = i / elapsed if elapsed > 0 else 0
                print(f"Progress: {i}/{len(pending_rows)} | Success: {success_count} | Failed: {fail_count} | Rate: {rate:.2f} req/s")

    print("\n--- WATER CONNECTION UPDATE BATCH COMPLETED ---")
    print(f"Successful: {success_count}")
    print(f"Failed/Errors: {fail_count}")

    conn = sqlite3.connect(UPDATE_CHECKPOINT_DB)
    export_df = pd.read_sql_query("SELECT * FROM wc_update_status", conn)
    conn.close()
    export_df.to_csv(OUTPUT_REPORT, index=False)
    print(f"Exported update report to: {OUTPUT_REPORT}")

if __name__ == "__main__":
    # Pehle limit=1 aur log_payload=True ke saath test karein
    run_wc_updates(limit=None, log_payload=False)