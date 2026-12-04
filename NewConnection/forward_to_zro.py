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
    raise RuntimeError(
        "ERROR: DJB_AUTH_TOKEN is not set! "
        "Run: export DJB_AUTH_TOKEN='your_token'"
    )

EMPLOYEE_UUID = os.getenv("DJB_EMP_UUID", "780185e4-b5ba-42c0-a0e1-63a26c7a359f")
EMPLOYEE_ID = int(os.getenv("DJB_EMP_ID", "866"))
CITIZEN_UUID = os.getenv("DJB_USER_UUID", "d026732d-e098-4414-998d-8951ed2ae5d5")
CITIZEN_ID = int(os.getenv("DJB_USER_ID", "1163"))

TENANT_ID = "dl.djb"
WORKFLOW_ACTION = "FORWARD_TO_ZRO"
WORKFLOW_COMMENT = "ok"

# Prefer latest completed stage reports in pipeline order
DA_FORWARD_REPORT_FILE = "sangam_vihar_wc_forward_da_report.csv"
EE_FORWARD_REPORT_FILE = "sangam_vihar_wc_forward_report.csv"
PAYMENT_REPORT_FILE = "sangam_vihar_wc_payment_report.csv"
UPDATE_REPORT_FILE = "sangam_vihar_wc_update_report.csv"
MIGRATION_REPORT_FILE = "sangam_vihar_wc_migration_report.csv"

FORWARD_ZRO_DB = "wc_forward_zro_progress.db"
OUTPUT_REPORT = "sangam_vihar_wc_forward_zro_report.csv"
MAX_WORKERS = 2

db_lock = threading.Lock()


def init_forward_db():
    with db_lock:
        conn = sqlite3.connect(FORWARD_ZRO_DB)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS wc_forward_zro_status (
                acctid TEXT PRIMARY KEY,
                application_no TEXT,
                status TEXT,
                error_message TEXT
            )
        """)
        conn.commit()
        conn.close()


def get_employee_request_info():
    """Constructs Employee RequestInfo for searching and forwarding applications."""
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
            "pan": None,
            "aadhaarNumber": None,
            "permanentAddress": None,
            "permanentCity": None,
            "permanentPinCode": None,
            "correspondenceAddress": None,
            "correspondenceCity": None,
            "correspondencePinCode": None,
            "alternatemobilenumber": None,
            "active": True,
            "locale": "en_IN",
            "type": "EMPLOYEE",
            "accountLocked": False,
            "accountLockedDate": 0,
            "fatherOrHusbandName": None,
            "relationship": None,
            "signature": None,
            "bloodGroup": None,
            "photo": None,
            "identificationMark": None,
            "tenantId": TENANT_ID,
            "roles": [
                {"code": "EMPLOYEE", "name": "Employee", "tenantId": TENANT_ID},
                {"code": "WS_CEMP", "name": "WS Counter Employee", "tenantId": TENANT_ID},
                {"code": "WS_DEALING_CLERK", "name": "Water Supply Dealing Clerk", "tenantId": TENANT_ID},
                {"code": "WS_APPROVER", "name": "WS Approver", "tenantId": TENANT_ID},
                {"code": "WS_AE", "name": "Water Supply AE", "tenantId": TENANT_ID},
                {"code": "EE", "name": "EE", "tenantId": TENANT_ID},
            ],
            "uuid": EMPLOYEE_UUID,
            "digilockerid": None,
        },
        "msgId": f"{int(time.time() * 1000)}|en_IN",
        "plainAccessRequest": {},
    }


def get_citizen_request_info():
    """Fallback RequestInfo using Citizen context if needed for _search."""
    return {
        "apiId": "Rainmaker",
        "authToken": AUTH_TOKEN,
        "userInfo": {
            "id": CITIZEN_ID,
            "userName": "8877119913",
            "name": "Mahendra Bahubali",
            "gender": "MALE",
            "mobileNumber": "8877119913",
            "emailId": "bahu@gmail.com",
            "type": "CITIZEN",
            "tenantId": "dl",
            "roles": [{"code": "CITIZEN", "name": "Citizen", "tenantId": "dl"}],
            "uuid": CITIZEN_UUID,
        },
        "msgId": f"{int(time.time() * 1000)}|en_IN",
        "plainAccessRequest": {},
    }


def get_headers():
    return {
        "accept": "application/json, text/plain, */*",
        "accept-language": "en-US,en;q=0.9",
        "authorization": f"Bearer {AUTH_TOKEN}",
        "content-type": "application/json;charset=UTF-8",
        "origin": "https://dev-djberp.nitcon.in",
        "referer": "https://dev-djberp.nitcon.in/digit-ui/employee/ws/inbox",
        "user-agent": (
            "Mozilla/5.0 (X11; Ubuntu; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
        ),
    }


def fetch_water_connection(session, application_no):
    """Fetches latest WaterConnection object from server."""
    params = {
        "tenantId": TENANT_ID,
        "applicationNumber": application_no,
    }
    for req_info in (get_employee_request_info(), get_citizen_request_info()):
        try:
            resp = session.post(
                SEARCH_API_URL,
                params=params,
                json={"RequestInfo": req_info},
                headers=get_headers(),
                timeout=25,
            )
            if resp.status_code in (200, 201):
                wc_list = resp.json().get("WaterConnection") or []
                if wc_list:
                    return wc_list[0]
        except Exception as e:
            print(f"Error fetching application {application_no}: {e}")
    return None


def build_forward_payload(wc_data):
    """Structures fetched WaterConnection object into the FORWARD_TO_ZRO payload."""
    wc = dict(wc_data) if isinstance(wc_data, dict) else {}

    existing_add = dict(wc.get("additionalDetails") or {})
    holders = wc.get("connectionHolders") or []
    default_owner_name = ""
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

    additional_details = {
        "adhocPenaltyComment": existing_add.get("adhocPenaltyComment"),
        "isDivyangjan": existing_add.get("isDivyangjan"),
        "adhocPenaltyReason": existing_add.get("adhocPenaltyReason"),
        "consentFileStoreId": existing_add.get("consentFileStoreId"),
        "adhocRebateReason": existing_add.get("adhocRebateReason"),
        "estimationLetterDate": existing_add.get("estimationLetterDate"),
        "adhocRebate": existing_add.get("adhocRebate"),
        "channel": existing_add.get("channel") or wc.get("channel") or "CITIZEN",
        "locality": existing_add.get("locality") or "W175L023",
        "detailsProvidedBy": existing_add.get("detailsProvidedBy"),
        "estimationFileStoreId": existing_add.get("estimationFileStoreId"),
        "water": existing_add.get("water") if existing_add.get("water") is not None else True,
        "sanctionFileStoreId": existing_add.get("sanctionFileStoreId"),
        "adhocRebateComment": existing_add.get("adhocRebateComment"),
        "adhocPenalty": existing_add.get("adhocPenalty"),
        "ownerName": existing_add.get("ownerName") or default_owner_name,
        "zone": existing_add.get("zone") or "SANGAMVIHAR",
        "appCreatedDate": existing_add.get("appCreatedDate"),
        "propertyType": (
            existing_add.get("propertyType")
            if isinstance(existing_add.get("propertyType"), dict)
            else {"code": "", "name": ""}
        ),
        "sewerage": existing_add.get("sewerage") if existing_add.get("sewerage") is not None else False,
        "propertyCategory": (
            existing_add.get("propertyCategory")
            if isinstance(existing_add.get("propertyCategory"), dict)
            else {"code": "Residential", "name": "Residential"}
        ),
        "initialMeterReading": existing_add.get("initialMeterReading"),
        "waterPipelineFacility": (
            existing_add.get("waterPipelineFacility")
            if existing_add.get("waterPipelineFacility") is not None
            else True
        ),
        "waterPipelineFacilityRemarks": (
            existing_add.get("waterPipelineFacilityRemarks")
            if existing_add.get("waterPipelineFacilityRemarks") is not None
            else ""
        ),
        "infrastructureChargesApplicable": (
            existing_add.get("infrastructureChargesApplicable")
            if existing_add.get("infrastructureChargesApplicable") is not None
            else True
        ),
        "infrastructureChargesApplicableRemarks": (
            existing_add.get("infrastructureChargesApplicableRemarks")
            if existing_add.get("infrastructureChargesApplicableRemarks") is not None
            else ""
        ),
        "rainWaterHarvesting": (
            existing_add.get("rainWaterHarvesting")
            if existing_add.get("rainWaterHarvesting") is not None
            else True
        ),
        "rainWaterHarvestingRemarks": (
            existing_add.get("rainWaterHarvestingRemarks")
            if existing_add.get("rainWaterHarvestingRemarks") is not None
            else ""
        ),
        "bulkConnectionVerification": (
            existing_add.get("bulkConnectionVerification")
            if existing_add.get("bulkConnectionVerification") is not None
            else True
        ),
        "bulkConnectionVerificationRemarks": (
            existing_add.get("bulkConnectionVerificationRemarks")
            if existing_add.get("bulkConnectionVerificationRemarks") is not None
            else ""
        ),
        "CompletelySatisfied": (
            existing_add.get("CompletelySatisfied")
            if existing_add.get("CompletelySatisfied") is not None
            else True
        ),
    }

    existing_pi = dict(wc.get("processInstance") or {})
    process_instance = {
        "id": existing_pi.get("id"),
        "tenantId": existing_pi.get("tenantId"),
        "businessService": existing_pi.get("businessService") or "NewWS1",
        "businessId": existing_pi.get("businessId"),
        "action": WORKFLOW_ACTION,
        "moduleName": existing_pi.get("moduleName") or "ws-services",
        "state": existing_pi.get("state"),
        "comment": WORKFLOW_COMMENT,
        "documents": (
            existing_pi.get("documents")
            if isinstance(existing_pi.get("documents"), list)
            else []
        ),
        "assignes": (
            existing_pi.get("assignes")
            if isinstance(existing_pi.get("assignes"), list)
            else []
        ),
    }

    formatted_holders = []
    for h in holders:
        h_copy = dict(h or {})
        if not h_copy.get("ownerType"):
            h_copy["ownerType"] = "NONE"
        formatted_holders.append(h_copy)

    water_connection = {
        "id": wc.get("id"),
        "tenantId": wc.get("tenantId") or TENANT_ID,
        "propertyId": wc.get("propertyId"),
        "applicationNo": wc.get("applicationNo"),
        "applicationStatus": wc.get("applicationStatus"),
        "status": wc.get("status") or "Active",
        "connectionNo": wc.get("connectionNo"),
        "oldConnectionNo": wc.get("oldConnectionNo"),
        "documents": wc.get("documents"),
        "plumberInfo": wc.get("plumberInfo"),
        "roadType": wc.get("roadType"),
        "roadCuttingArea": wc.get("roadCuttingArea") if wc.get("roadCuttingArea") is not None else 0,
        "roadCuttingInfo": wc.get("roadCuttingInfo"),
        "connectionExecutionDate": (
            wc.get("connectionExecutionDate")
            if wc.get("connectionExecutionDate") is not None
            else 0
        ),
        "connectionCategory": wc.get("connectionCategory"),
        "connectionType": wc.get("connectionType"),
        "additionalDetails": additional_details,
        "auditDetails": wc.get("auditDetails"),
        "processInstance": process_instance,
        "applicationType": wc.get("applicationType") or "NEW_WATER_CONNECTION",
        "dateEffectiveFrom": (
            wc.get("dateEffectiveFrom")
            if wc.get("dateEffectiveFrom") is not None
            else 0
        ),
        "connectionHolders": formatted_holders,
        "oldApplication": wc.get("oldApplication") if wc.get("oldApplication") is not None else False,
        "channel": wc.get("channel") or "CITIZEN",
        "disconnectionExecutionDate": (
            wc.get("disconnectionExecutionDate")
            if wc.get("disconnectionExecutionDate") is not None
            else 0
        ),
        "dueVerification": wc.get("dueVerification"),
        "inspectionInformation": wc.get("inspectionInformation"),
        "waterSource": wc.get("waterSource"),
        "meterId": wc.get("meterId"),
        "meterInstallationDate": (
            wc.get("meterInstallationDate")
            if wc.get("meterInstallationDate") is not None
            else 0
        ),
        "proposedPipeSize": wc.get("proposedPipeSize") if wc.get("proposedPipeSize") is not None else 0,
        "proposedTaps": wc.get("proposedTaps") if wc.get("proposedTaps") is not None else 0,
        "pipeSize": wc.get("pipeSize") if wc.get("pipeSize") is not None else 0,
        "noOfTaps": wc.get("noOfTaps") if wc.get("noOfTaps") is not None else 0,
        "isDisconnectionTemporary": (
            wc.get("isDisconnectionTemporary")
            if wc.get("isDisconnectionTemporary") is not None
            else False
        ),
        "disconnectionReason": wc.get("disconnectionReason"),
        "serviceType": "WATER",
        "action": WORKFLOW_ACTION,
        "comment": WORKFLOW_COMMENT,
        "assignee": [],
        "assignes": [],
        "wfDocuments": None,
    }

    return {
        "WaterConnection": water_connection,
        "disconnectRequest": False,
        "reconnectRequest": False,
        "RequestInfo": get_employee_request_info(),
    }


def save_forward_checkpoint(acctid, app_no, status, error_message):
    with db_lock:
        conn = sqlite3.connect(FORWARD_ZRO_DB)
        cursor = conn.cursor()
        cursor.execute("""
            INSERT OR REPLACE INTO wc_forward_zro_status
                (acctid, application_no, status, error_message)
            VALUES (?, ?, ?, ?)
        """, (acctid, app_no, status, error_message))
        conn.commit()
        conn.close()


def get_processed_forward_acctids():
    if not os.path.exists(FORWARD_ZRO_DB):
        return set()
    conn = sqlite3.connect(FORWARD_ZRO_DB)
    cursor = conn.cursor()
    cursor.execute("SELECT acctid FROM wc_forward_zro_status WHERE status = 'SUCCESS'")
    rows = cursor.fetchall()
    conn.close()
    return {str(row[0]).strip() for row in rows}


def process_forward_row(session, row, log_payload=False):
    acct_id = str(row["acctid"]).strip()
    app_no = str(row.get("application_no") or row.get("connection_no") or "").strip()

    if not app_no or app_no == "nan" or not app_no.startswith("WS_AP"):
        save_forward_checkpoint(acct_id, app_no, "FAILED", "Invalid or missing application number.")
        return False

    wc_data = fetch_water_connection(session, app_no)
    if not wc_data:
        save_forward_checkpoint(
            acct_id, app_no, "FAILED", "Could not fetch existing WaterConnection from server."
        )
        return False

    payload = build_forward_payload(wc_data)

    if log_payload:
        print(f"\n--- DEBUG {WORKFLOW_ACTION} PAYLOAD FOR {app_no} (ACCTID {acct_id}) ---")
        print(json.dumps(payload, indent=2))
        print("----------------------------------------------------------------------\n")

    for attempt in range(3):
        try:
            resp = session.post(UPDATE_API_URL, json=payload, headers=get_headers(), timeout=30)
            if resp.status_code in (200, 201):
                body = resp.json()
                updated_list = body.get("WaterConnection") or []
                if updated_list:
                    new_status = str(updated_list[0].get("applicationStatus") or "")
                    save_forward_checkpoint(
                        acct_id,
                        app_no,
                        "SUCCESS",
                        f"New status: {new_status}" if new_status else "",
                    )
                    return True
                err_msg = f"No WaterConnection array in response: {str(body)[:200]}"
            else:
                err_msg = f"HTTP {resp.status_code}: {resp.text[:200]}"

            if attempt == 2:
                save_forward_checkpoint(acct_id, app_no, "FAILED", err_msg)
                return False
            time.sleep(2)
        except Exception as exc:
            if attempt == 2:
                save_forward_checkpoint(acct_id, app_no, "FAILED", str(exc))
                return False
            time.sleep(2)
    return False


def get_source_dataframe():
    for path in (
        DA_FORWARD_REPORT_FILE,
        EE_FORWARD_REPORT_FILE,
        PAYMENT_REPORT_FILE,
        UPDATE_REPORT_FILE,
        MIGRATION_REPORT_FILE,
    ):
        if os.path.exists(path):
            df = pd.read_csv(path)
            df_ok = df[df["status"] == "SUCCESS"].copy()
            if not df_ok.empty:
                print(f"Using '{path}' ({len(df_ok)} successful records)")
                return df_ok
    return pd.DataFrame()


def run_wc_forward_zro(limit=1, log_payload=True):
    init_forward_db()
    df_success = get_source_dataframe()
    if df_success.empty:
        print("Error: No successful source records found in report CSV files!")
        return

    completed = get_processed_forward_acctids()
    print(f"Already forwarded ({WORKFLOW_ACTION}): {len(completed)}")

    pending_rows = []
    for _, row in df_success.iterrows():
        acct_id = str(row["acctid"]).strip()
        if acct_id not in completed:
            pending_rows.append(row)

    if limit is not None:
        pending_rows = pending_rows[:limit]

    print(f"Water connections to forward in this run: {len(pending_rows)}")
    if not pending_rows:
        print("All water connections already forwarded!")
        return

    success_count = 0
    fail_count = 0
    start_time = time.time()

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {
                executor.submit(process_forward_row, session, row, log_payload): row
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

    print(f"\n--- {WORKFLOW_ACTION} BATCH COMPLETED ---")
    print(f"Successful: {success_count}")
    print(f"Failed/Errors: {fail_count}")

    conn = sqlite3.connect(FORWARD_ZRO_DB)
    export_df = pd.read_sql_query("SELECT * FROM wc_forward_zro_status", conn)
    conn.close()
    export_df.to_csv(OUTPUT_REPORT, index=False)
    print(f"Exported report to: {OUTPUT_REPORT}")


if __name__ == "__main__":
    # Test with 1 record first; set limit=None, log_payload=False for full batch
    run_wc_forward_zro(limit=None, log_payload=False)