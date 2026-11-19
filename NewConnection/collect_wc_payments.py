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
FETCH_BILL_URL = "https://dev-djberp.nitcon.in/billing-service/bill/v2/_fetchbill"
PAYMENT_CREATE_URL = "https://dev-djberp.nitcon.in/collection-services/payments/_create"

AUTH_TOKEN = os.getenv("DJB_AUTH_TOKEN", "").strip()
if not AUTH_TOKEN:
    raise RuntimeError("ERROR: DJB_AUTH_TOKEN is not set! Run: export DJB_AUTH_TOKEN='your_token'")

EMPLOYEE_UUID = os.getenv("DJB_EMP_UUID", "780185e4-b5ba-42c0-a0e1-63a26c7a359f")
EMPLOYEE_ID = int(os.getenv("DJB_EMP_ID", "866"))
TENANT_ID = "dl.djb"
BUSINESS_SERVICE = "WS.ONE_TIME_FEE"

# Optional manual skips (comma-separated acctids or application numbers)
SKIP_ACCTIDS = {
    x.strip() for x in os.getenv("SKIP_ACCTIDS", "").split(",") if x.strip()
}
SKIP_APPLICATIONS = {
    x.strip() for x in os.getenv("SKIP_APPLICATIONS", "").split(",") if x.strip()
}

# Prefer update report if present, else fallback to migration report
UPDATE_REPORT_FILE = "sangam_vihar_wc_update_report.csv"
MIGRATION_REPORT_FILE = "sangam_vihar_wc_migration_report.csv"
EXCEL_FILE = "Sangam vihar data with dues.xlsx"

PAYMENT_DB = "wc_payment_progress.db"
OUTPUT_REPORT = "sangam_vihar_wc_payment_report.csv"
BILL_NOT_FOUND_REPORT = "sangam_vihar_wc_bill_not_found.csv"
MAX_WORKERS = 2

db_lock = threading.Lock()


def init_payment_db():
    with db_lock:
        conn = sqlite3.connect(PAYMENT_DB)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS wc_payment_status (
                acctid TEXT PRIMARY KEY,
                application_no TEXT,
                bill_id TEXT,
                amount_paid REAL,
                status TEXT,
                error_message TEXT
            )
        """)
        conn.commit()
        conn.close()


def get_employee_request_info():
    """Constructs Employee RequestInfo used for billing fetch and payment collection."""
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
                {"code": "COLL_RECEIPT_CREATOR", "name": "Collections Receipt Creator", "tenantId": TENANT_ID},
            ],
            "uuid": EMPLOYEE_UUID,
            "digilockerid": None,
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
        "user-agent": "Mozilla/5.0 (X11; Ubuntu; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36",
    }


def clean_mobile(raw_phone):
    if pd.isna(raw_phone) or not str(raw_phone).strip():
        return "9999999999"
    digits = re.sub(r"\D", "", str(raw_phone).split(".")[0])
    return digits[-10:] if len(digits) >= 10 else "9999999999"


def extract_payer_name(raw_name):
    if pd.isna(raw_name) or not str(raw_name).strip():
        return "OWNER"
    name_str = str(raw_name).strip()
    match = re.search(r"\b(W/O|S/O|D/O)\b", name_str, flags=re.IGNORECASE)
    main_part = name_str[:match.start()] if match else name_str
    cleaned = re.sub(r'[^A-Za-z\s]', ' ', main_part).strip()
    parts = [p for p in cleaned.split() if p.upper() not in {"SMT", "SH", "SHRI", "MS", "MR", "MRS"}]
    if not parts:
        return "OWNER"
    return " ".join(parts[:3])[:100]


def load_excel_lookup():
    """Loads optional Excel metadata (PHONE, CONNAME) keyed by ACCTID."""
    lookup = {}
    if os.path.exists(EXCEL_FILE):
        try:
            xls = pd.ExcelFile(EXCEL_FILE, engine="openpyxl")
            df_xl = pd.read_excel(xls, sheet_name=0)
            for _, r in df_xl.iterrows():
                aid = str(r.get("ACCTID", "")).strip()
                if aid:
                    lookup[aid] = {
                        "mobile": clean_mobile(r.get("PHONE")),
                        "payer_name": extract_payer_name(r.get("CONNAME")),
                    }
        except Exception as e:
            print(f"Warning: Could not load '{EXCEL_FILE}' for payer metadata: {e}")
    return lookup


def fetch_bill_details(session, consumer_code):
    """Fetches Bill object from billing-service v2/_fetchbill to extract billId and amount."""
    params = {
        "tenantId": TENANT_ID,
        "consumerCode": consumer_code,
        "businessService": BUSINESS_SERVICE,
        "_": int(time.time() * 1000),
    }
    payload = {"RequestInfo": get_employee_request_info()}

    for attempt in range(2):
        try:
            resp = session.post(FETCH_BILL_URL, params=params, json=payload, headers=get_headers(), timeout=25)
            if resp.status_code in (200, 201):
                data = resp.json()
                bills = data.get("Bill") or []
                if bills:
                    bill = bills[0]
                    bill_id = bill.get("id")
                    amount = bill.get("totalAmount")
                    if amount is None and bill.get("billDetails"):
                        amount = bill["billDetails"][0].get("amountPaid") or bill["billDetails"][0].get("amount")
                    if bill_id and amount is not None:
                        return {
                            "billId": str(bill_id),
                            "amount": float(amount),
                            "mobileNumber": bill.get("mobileNumber"),
                            "payerName": bill.get("payerName"),
                        }
                # Bill list is empty or billId missing -> skip payment creation
                return None
            if attempt == 1:
                print(f"FetchBill HTTP {resp.status_code} for {consumer_code}: {resp.text[:180]}")
            time.sleep(1.5)
        except Exception as e:
            if attempt == 1:
                print(f"FetchBill error for {consumer_code}: {e}")
            time.sleep(1.5)
    return None


def save_payment_checkpoint(acctid, app_no, bill_id, amount_paid, status, error_message):
    with db_lock:
        conn = sqlite3.connect(PAYMENT_DB)
        cursor = conn.cursor()
        cursor.execute("""
            INSERT OR REPLACE INTO wc_payment_status
                (acctid, application_no, bill_id, amount_paid, status, error_message)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (acctid, app_no, bill_id, amount_paid, status, error_message))
        conn.commit()
        conn.close()


def get_already_handled_acctids():
    """Returns acctids already marked SUCCESS or SKIPPED_BILL_NOT_FOUND so they aren't re-processed."""
    if not os.path.exists(PAYMENT_DB):
        return set()
    conn = sqlite3.connect(PAYMENT_DB)
    cursor = conn.cursor()
    cursor.execute("""
        SELECT acctid FROM wc_payment_status
        WHERE status IN ('SUCCESS', 'SKIPPED_BILL_NOT_FOUND')
    """)
    rows = cursor.fetchall()
    conn.close()
    return {str(row[0]).strip() for row in rows}


def process_payment_row(session, row, excel_lookup, log_payload=False):
    acct_id = str(row["acctid"]).strip()
    app_no = str(row.get("application_no") or row.get("connection_no") or "").strip()

    if acct_id in SKIP_ACCTIDS or app_no in SKIP_APPLICATIONS:
        save_payment_checkpoint(acct_id, app_no, "", 0.0, "SKIPPED_MANUAL", "Manually skipped.")
        return "SKIPPED"

    if not app_no or app_no == "nan" or not app_no.startswith("WS_AP"):
        save_payment_checkpoint(acct_id, app_no, "", 0.0, "FAILED", "Invalid or missing application number.")
        return "FAILED"

    bill_info = fetch_bill_details(session, app_no)
    if not bill_info:
        # Bill not found -> skip payment creation and log in bill-not-found report
        save_payment_checkpoint(
            acct_id,
            app_no,
            "",
            0.0,
            "SKIPPED_BILL_NOT_FOUND",
            "Bill not found in _fetchbill; skipped payment.",
        )
        return "SKIPPED_BILL_NOT_FOUND"

    bill_id = bill_info["billId"]
    amount = bill_info["amount"]

    xl_meta = excel_lookup.get(acct_id, {})
    mobile_no = clean_mobile(bill_info.get("mobileNumber") or xl_meta.get("mobile") or "9999999999")
    payer_name = (
        str(bill_info.get("payerName")).strip()
        if bill_info.get("payerName")
        else xl_meta.get("payer_name", "OWNER")
    )

    payload = {
        "Payment": {
            "mobileNumber": mobile_no,
            "paymentDetails": [
                {
                    "businessService": BUSINESS_SERVICE,
                    "billId": bill_id,
                    "totalDue": amount,
                    "totalAmountPaid": amount,
                }
            ],
            "tenantId": TENANT_ID,
            "totalDue": amount,
            "totalAmountPaid": amount,
            "paymentMode": "CASH",
            "payerName": payer_name,
            "paidBy": "OWNER",
        },
        "RequestInfo": get_employee_request_info(),
    }

    if log_payload:
        print(f"\n--- DEBUG PAYMENT PAYLOAD FOR {app_no} (ACCTID {acct_id}) ---")
        print(json.dumps(payload, indent=2))
        print("--------------------------------------------------------------\n")

    params = {
        "tenantId": TENANT_ID,
        "_": int(time.time() * 1000),
    }

    for attempt in range(3):
        try:
            resp = session.post(PAYMENT_CREATE_URL, params=params, json=payload, headers=get_headers(), timeout=30)
            if resp.status_code in (200, 201):
                body = resp.json()
                payments = body.get("Payments") or body.get("Payment") or []
                if payments:
                    save_payment_checkpoint(acct_id, app_no, bill_id, amount, "SUCCESS", "")
                    return "SUCCESS"
                err_msg = f"No Payments array in response: {str(body)[:200]}"
            else:
                err_msg = f"HTTP {resp.status_code}: {resp.text[:200]}"

            if attempt == 2:
                save_payment_checkpoint(acct_id, app_no, bill_id, amount, "FAILED", err_msg)
                return "FAILED"
            time.sleep(2)
        except Exception as exc:
            if attempt == 2:
                save_payment_checkpoint(acct_id, app_no, bill_id, amount, "FAILED", str(exc))
                return "FAILED"
            time.sleep(2)
    return "FAILED"


def get_source_dataframe():
    if os.path.exists(UPDATE_REPORT_FILE):
        df = pd.read_csv(UPDATE_REPORT_FILE)
        df_ok = df[df["status"] == "SUCCESS"].copy()
        if not df_ok.empty:
            print(f"Using '{UPDATE_REPORT_FILE}' ({len(df_ok)} successful records)")
            return df_ok

    if os.path.exists(MIGRATION_REPORT_FILE):
        df = pd.read_csv(MIGRATION_REPORT_FILE)
        df_ok = df[df["status"] == "SUCCESS"].copy()
        print(f"Using '{MIGRATION_REPORT_FILE}' ({len(df_ok)} successful records)")
        return df_ok

    return pd.DataFrame()


def export_reports():
    conn = sqlite3.connect(PAYMENT_DB)
    all_df = pd.read_sql_query("SELECT * FROM wc_payment_status", conn)
    bnf_df = pd.read_sql_query(
        "SELECT * FROM wc_payment_status WHERE status = 'SKIPPED_BILL_NOT_FOUND'",
        conn,
    )
    conn.close()

    all_df.to_csv(OUTPUT_REPORT, index=False)
    bnf_df.to_csv(BILL_NOT_FOUND_REPORT, index=False)
    print(f"Exported payment report to: {OUTPUT_REPORT}")
    print(f"Exported bill-not-found report to: {BILL_NOT_FOUND_REPORT} ({len(bnf_df)} records)")


def run_wc_payments(limit=1, log_payload=True):
    init_payment_db()
    df_success = get_source_dataframe()
    if df_success.empty:
        print("Error: No successful source records found in report CSV files!")
        return

    excel_lookup = load_excel_lookup()
    handled = get_already_handled_acctids()
    print(f"Already handled (SUCCESS / SKIPPED_BILL_NOT_FOUND): {len(handled)}")

    pending_rows = []
    for _, row in df_success.iterrows():
        acct_id = str(row["acctid"]).strip()
        if acct_id not in handled:
            pending_rows.append(row)

    if limit is not None:
        pending_rows = pending_rows[:limit]

    print(f"Records to process in this run: {len(pending_rows)}")
    if not pending_rows:
        export_reports()
        print("All pending records already processed!")
        return

    success_count = 0
    skipped_bnf_count = 0
    fail_count = 0
    start_time = time.time()

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {
                executor.submit(process_payment_row, session, row, excel_lookup, log_payload): row
                for row in pending_rows
            }

            for i, future in enumerate(as_completed(futures), 1):
                outcome = future.result()
                if outcome == "SUCCESS":
                    success_count += 1
                elif outcome == "SKIPPED_BILL_NOT_FOUND":
                    skipped_bnf_count += 1
                elif outcome == "FAILED":
                    fail_count += 1

                elapsed = time.time() - start_time
                rate = i / elapsed if elapsed > 0 else 0
                print(
                    f"Progress: {i}/{len(pending_rows)} | Success: {success_count} | "
                    f"BillNotFound(Skipped): {skipped_bnf_count} | Failed: {fail_count} | Rate: {rate:.2f} req/s"
                )

    print("\n--- PAYMENT COLLECTION BATCH COMPLETED ---")
    print(f"Successful: {success_count}")
    print(f"Skipped (Bill Not Found): {skipped_bnf_count}")
    print(f"Failed/Errors: {fail_count}")

    export_reports()


if __name__ == "__main__":
    # Start with 1 record to verify behavior; set limit=None and log_payload=False for full batch
    run_wc_payments(limit=10, log_payload=True)