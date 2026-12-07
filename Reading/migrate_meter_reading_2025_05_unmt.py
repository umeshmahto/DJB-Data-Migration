#!/usr/bin/env python3
"""Safe DJB meter-reading migration for BILL_ROUND_ID 2025-05 (UNMT backfill only).

Default mode is DRY RUN. No meter reading is created unless --execute is passed.

Dependencies:
    pip install pandas openpyxl requests

Environment:
    export DJB_AUTH_TOKEN='fresh access token'

Examples:
    # Excel-only validation; no API/token required
    python migrate_meter_reading_2025_05_unmt.py --validate-only

    # Resolve connection + previous reading and generate payload preview, no create API
    python migrate_meter_reading_2025_05_unmt.py --limit 3

    # Create only the first 3 validated records
    python migrate_meter_reading_2025_05_unmt.py --execute --limit 3

    # Full migration after validating test records
    python migrate_meter_reading_2025_05_unmt.py --execute --limit all

This script processes ONLY May-round UNMT rows. UNMT (Running Unmetered) is
configured as AVERAGE in DJB MDMS. For blank UNMT rows, currentReading is set
to the previous valid numeric baseline (latest earlier OK, master, or initial
meter reading), never zero. The May row is inserted as its own average-billing
cycle so consecutive average-cycle history is complete before June is migrated.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import sys
import threading
import time
from collections import Counter
from datetime import date, datetime, time as dt_time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pandas as pd
import requests


# ---------------------------------------------------------------------------
# API / tenant configuration
# ---------------------------------------------------------------------------
BASE_URL = os.getenv("DJB_BASE_URL", "https://dev-djberp.nitcon.in").rstrip("/")
CREATE_METER_READING_URL = f"{BASE_URL}/ws-calculator/meterConnection/_create"
SEARCH_METER_READING_URL = f"{BASE_URL}/ws-calculator/meterConnection/_search"
WC_SEARCH_URL = f"{BASE_URL}/ws-services/wc/_search"
TENANT_ID = os.getenv("DJB_TENANT_ID", "dl.djb")

IST_TZ = timezone(timedelta(hours=5, minutes=30))
EXCEL_EPOCH = datetime(1899, 12, 30)

# Use the employee identity associated with the token. Override with env vars.
EMPLOYEE_ID = int(os.getenv("DJB_EMP_ID", "866"))
EMPLOYEE_UUID = os.getenv("DJB_EMP_UUID", "780185e4-b5ba-42c0-a0e1-63a26c7a359f")
EMPLOYEE_USERNAME = os.getenv("DJB_EMP_USERNAME", "6201033951")
EMPLOYEE_NAME = os.getenv("DJB_EMP_NAME", "Umesh Kumar")
EMPLOYEE_MOBILE = os.getenv("DJB_EMP_MOBILE", "6201033951")
EMPLOYEE_EMAIL = os.getenv("DJB_EMP_EMAIL", "umesh@gmail.com")

DEFAULT_ROLES = [
    {"code": "EMPLOYEE", "name": "Employee", "tenantId": TENANT_ID},
    {"code": "WS_BILLING_CLERK", "name": "Water Supply Billing Clerk", "tenantId": TENANT_ID},
    {"code": "WS_CEMP", "name": "WS Counter Employee", "tenantId": TENANT_ID},
    {"code": "WS_APPROVER", "name": "WS Approver", "tenantId": TENANT_ID},
    {"code": "WS_ZRO", "name": "WS ZRO", "tenantId": TENANT_ID},
]

REQUIRED_COLUMNS = {
    "ACCT_ID",
    "MTR_STATUS",
    "CURRENTREADATE",
    "CURRENTREADING",
}

# These statuses are submitted as meterStatus=Locked and the raw normalized
# status is sent as readingQualityCode. This preserves the mapping in the
# original migration script; confirm these codes exist in DJB MDMS.
WORKING_STATUS_CODES = {"WORKING", "OK"}

# Preserve the original script's default NUW skip, but make it configurable.
# Pass --skip-quality-codes "" to stop skipping codes based on this setting.
DEFAULT_SKIP_QUALITY_CODES = os.getenv("SKIP_QUALITY_CODES", "NUW")

DEFAULT_INPUT = Path(__file__).resolve().with_name("2025-05_md.xlsx")
DEFAULT_MASTER = Path(__file__).resolve().with_name("Sangam_Vihar_masterdata.xlsx")
DEFAULT_SHEET = "2025-05"
EXPECTED_BILL_ROUND = "2025-05"
DEFAULT_DB = Path("meter_reading_2025_05_unmt.db")
DEFAULT_REPORT = Path("meter_reading_2025_05_unmt_report.csv")


# ---------------------------------------------------------------------------
# General normalization / parsing
# ---------------------------------------------------------------------------
def is_blank(value: Any) -> bool:
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    return str(value).strip().lower() in {"", "nan", "none", "null", "na", "n/a", "-"}


def first_non_blank(*values: Any) -> Any:
    for value in values:
        if not is_blank(value):
            return value
    return None


def format_acct_id(raw_value: Any) -> str:
    if is_blank(raw_value):
        return ""
    value = str(raw_value).strip()
    if re.fullmatch(r"\d+\.0", value):
        value = value[:-2]
    if value.isdigit() and len(value) < 10:
        value = value.zfill(10)
    return value


def normalize_code(raw_value: Any) -> str:
    if is_blank(raw_value):
        return ""
    # Converts values such as '/ OK' to 'OK'.
    return re.sub(r"[^A-Za-z0-9_]+", " ", str(raw_value)).strip().upper()


def parse_numeric(raw_value: Any) -> Optional[Decimal]:
    if is_blank(raw_value):
        return None
    value = str(raw_value).strip().replace(",", "")
    try:
        number = Decimal(value)
    except InvalidOperation:
        return None
    if not number.is_finite() or number < 0:
        return None
    return number


def decimal_to_string(value: Decimal) -> str:
    normalized = value.normalize()
    text = format(normalized, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def decimal_to_json_number(value: Decimal) -> int | float:
    return int(value) if value == value.to_integral_value() else float(value)


def parse_date_to_ist_ms(raw_value: Any) -> Optional[int]:
    """Convert Excel dates, datetime values, date strings, or Unix timestamps to ms.

    Excel serials are treated as dates relative to 1899-12-30 (not Unix seconds).
    Naive dates are interpreted in Asia/Kolkata, matching the migration data.
    """
    if is_blank(raw_value):
        return None

    if isinstance(raw_value, pd.Timestamp):
        raw_value = raw_value.to_pydatetime()

    if isinstance(raw_value, datetime):
        dt = raw_value
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=IST_TZ)
        else:
            dt = dt.astimezone(IST_TZ)
        return int(dt.timestamp() * 1000)

    if isinstance(raw_value, date) and not isinstance(raw_value, datetime):
        dt = datetime.combine(raw_value, dt_time.min).replace(tzinfo=IST_TZ)
        return int(dt.timestamp() * 1000)

    # Excel serials or Unix timestamps can arrive as numeric cells/strings.
    if isinstance(raw_value, (int, float, Decimal)) and not isinstance(raw_value, bool):
        number = float(raw_value)
        return _numeric_date_to_ms(number)

    text = str(raw_value).strip()
    if re.fullmatch(r"\d+(?:\.\d+)?", text):
        try:
            return _numeric_date_to_ms(float(text))
        except ValueError:
            return None

    parsed = pd.to_datetime(text, dayfirst=True, errors="coerce")
    if pd.isna(parsed):
        return None
    dt = parsed.to_pydatetime()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=IST_TZ)
    else:
        dt = dt.astimezone(IST_TZ)
    return int(dt.timestamp() * 1000)


def _numeric_date_to_ms(number: float) -> Optional[int]:
    if 20000 <= number <= 80000:
        dt = EXCEL_EPOCH + timedelta(days=number)
        dt = dt.replace(tzinfo=IST_TZ)
        return int(dt.timestamp() * 1000)
    if number >= 100_000_000_000:  # Unix milliseconds
        return int(number)
    if 1_000_000_000 <= number < 100_000_000_000:  # Unix seconds
        return int(number * 1000)
    return None


def format_date_for_api(epoch_ms: int) -> str:
    dt = datetime.fromtimestamp(epoch_ms / 1000, tz=IST_TZ)
    return f"{dt.day}/{dt.month}/{dt.year}"


def make_billing_period(last_date_ms: int, current_date_ms: int, override: str = "") -> str:
    if override:
        return override
    return f"{format_date_for_api(last_date_ms)} - {format_date_for_api(current_date_ms)}"


def classify_meter_status(raw_status: Any) -> Tuple[str, str, str]:
    code = normalize_code(raw_status)
    if code in WORKING_STATUS_CODES:
        return "Working", "OK", code
    if not code:
        return "", "", ""
    return "Locked", code, code


# ---------------------------------------------------------------------------
# Excel / master workbook handling
# ---------------------------------------------------------------------------
def load_meter_excel(path: Path, sheet_name: str = "", expected_round: str = EXPECTED_BILL_ROUND) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"Meter-reading Excel not found: {path}")
    excel = pd.ExcelFile(path)
    selected_sheet = sheet_name if sheet_name and sheet_name in excel.sheet_names else excel.sheet_names[0]
    df = pd.read_excel(excel, sheet_name=selected_sheet, dtype=object)
    df.columns = [str(c).strip().upper() for c in df.columns]

    missing = sorted(REQUIRED_COLUMNS - set(df.columns))
    if missing:
        raise ValueError(f"Excel is missing required columns: {', '.join(missing)}")

    # Round guard: prevent accidentally running this script against the prior/another round.
    if "BILL_ROUND_ID" not in df.columns:
        raise ValueError("Excel is missing BILL_ROUND_ID; cannot verify the requested migration round.")
    actual_rounds = {
        str(value).strip()
        for value in df["BILL_ROUND_ID"].tolist()
        if not is_blank(value)
    }
    if expected_round and actual_rounds != {expected_round}:
        raise ValueError(
            f"Wrong billing round in input. Expected only {expected_round}, found: {sorted(actual_rounds)}"
        )

    print(f"Loaded {len(df)} rows | file={path.name} | sheet={selected_sheet} | BILL_ROUND_ID={expected_round}")
    return df


def load_master_prior_lookup(path: Optional[Path]) -> Dict[str, Dict[str, Any]]:
    result: Dict[str, Dict[str, Any]] = {}
    if not path or not path.exists():
        print("Master data workbook not found; will rely on existing meter readings / initial meter data.")
        return result

    excel = pd.ExcelFile(path)
    sheet = "data" if "data" in excel.sheet_names else excel.sheet_names[0]
    df = pd.read_excel(excel, sheet_name=sheet, dtype=object)
    df.columns = [str(c).strip().upper() for c in df.columns]

    for _, row in df.iterrows():
        acct = format_acct_id(row.get("ACCTID"))
        if not acct:
            continue
        reading_raw = first_non_blank(row.get("ACTLRGMTRRD"), row.get("RGMTRRD"))
        date_raw = first_non_blank(row.get("ACTLMTRRDDT"), row.get("PREVMTRRDDT"))
        reading = parse_numeric(reading_raw)
        date_ms = parse_date_to_ist_ms(date_raw)
        if reading is not None or date_ms is not None:
            result[acct] = {"last_reading": reading, "last_date_ms": date_ms}

    print(f"Loaded previous-reading lookup for {len(result)} accounts from {path.name}")
    return result


def inspect_excel_data(df: pd.DataFrame) -> Tuple[set[str], Counter]:
    acct_values = [format_acct_id(v) for v in df["ACCT_ID"].tolist()]
    counts = Counter(a for a in acct_values if a)
    duplicates = {acct for acct, count in counts.items() if count > 1}
    status_counts = Counter(normalize_code(v) or "BLANK" for v in df["MTR_STATUS"].tolist())
    blank_reading = sum(parse_numeric(v) is None for v in df["CURRENTREADING"].tolist())
    invalid_dates = sum(parse_date_to_ist_ms(v) is None for v in df["CURRENTREADATE"].tolist())

    print("\nExcel pre-check:")
    print(f"  Rows: {len(df)}")
    print(f"  Unique ACCT_ID: {len(counts)}")
    print(f"  Duplicate ACCT_IDs: {len(duplicates)}")
    print(f"  Blank/invalid CURRENTREADING: {blank_reading}")
    print(f"  Missing/invalid CURRENTREADATE: {invalid_dates}")
    print("  MTR_STATUS counts:")
    for code, count in sorted(status_counts.items()):
        print(f"    {code}: {count}")
    return duplicates, status_counts


# ---------------------------------------------------------------------------
# SQLite checkpointing and reports
# ---------------------------------------------------------------------------
class Checkpoint:
    def __init__(self, path: Path):
        self.path = path
        self.lock = threading.Lock()
        self._init_db()

    def _connect(self):
        return sqlite3.connect(str(self.path), timeout=30)

    def _init_db(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS meter_reading_migration (
                    source_key TEXT PRIMARY KEY,
                    source_row INTEGER,
                    acctid TEXT,
                    application_no TEXT,
                    connection_no TEXT,
                    billing_period TEXT,
                    meter_status TEXT,
                    reading_quality_code TEXT,
                    current_reading TEXT,
                    current_reading_date_ms INTEGER,
                    status TEXT,
                    reason TEXT,
                    payload_json TEXT,
                    input_signature TEXT,
                    updated_at TEXT
                )
            """)
            conn.commit()

    def save(self, record: Dict[str, Any]):
        with self.lock, self._connect() as conn:
            conn.execute("""
                INSERT INTO meter_reading_migration (
                    source_key, source_row, acctid, application_no, connection_no,
                    billing_period, meter_status, reading_quality_code,
                    current_reading, current_reading_date_ms, status, reason,
                    payload_json, input_signature, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_key) DO UPDATE SET
                    source_row=excluded.source_row,
                    acctid=excluded.acctid,
                    application_no=excluded.application_no,
                    connection_no=excluded.connection_no,
                    billing_period=excluded.billing_period,
                    meter_status=excluded.meter_status,
                    reading_quality_code=excluded.reading_quality_code,
                    current_reading=excluded.current_reading,
                    current_reading_date_ms=excluded.current_reading_date_ms,
                    status=excluded.status,
                    reason=excluded.reason,
                    payload_json=excluded.payload_json,
                    input_signature=excluded.input_signature,
                    updated_at=excluded.updated_at
            """, (
                record.get("source_key"), record.get("source_row"), record.get("acctid"),
                record.get("application_no", ""), record.get("connection_no", ""),
                record.get("billing_period", ""), record.get("meter_status", ""),
                record.get("reading_quality_code", ""), record.get("current_reading", ""),
                record.get("current_reading_date_ms"), record.get("status", ""),
                record.get("reason", ""), record.get("payload_json", ""),
                record.get("input_signature", ""), datetime.now(IST_TZ).isoformat(),
            ))
            conn.commit()

    def get_successful_signatures(self) -> Dict[str, str]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT source_key, input_signature FROM meter_reading_migration "
                "WHERE status IN ('SUCCESS', 'ALREADY_EXISTS', 'SKIPPED_NO_CONNECTION')"
            ).fetchall()
        return {str(k): str(sig or "") for k, sig in rows}

    def export(self, csv_path: Path):
        with self._connect() as conn:
            df = pd.read_sql_query(
                "SELECT * FROM meter_reading_migration ORDER BY source_row", conn
            )
        df.to_csv(csv_path, index=False)
        if not df.empty:
            df[df["status"].isin(["SKIPPED_UNSUPPORTED_CODE", "REVIEW_REQUIRED", "FAILED", "UNKNOWN"])].to_csv(
                csv_path.with_name(csv_path.stem + "_exceptions.csv"), index=False
            )


# A successful WC search with an empty result is a definitive no-match for this round.
class WaterConnectionNotFound(Exception):
    pass


# ---------------------------------------------------------------------------
# DIGIT API helpers
# ---------------------------------------------------------------------------
def get_request_info(token: str) -> Dict[str, Any]:
    return {
        "apiId": "Rainmaker",
        "authToken": token,
        "userInfo": {
            "id": EMPLOYEE_ID,
            "userName": EMPLOYEE_USERNAME,
            "salutation": None,
            "name": EMPLOYEE_NAME,
            "gender": "MALE",
            "mobileNumber": EMPLOYEE_MOBILE,
            "emailId": EMPLOYEE_EMAIL,
            "altContactNumber": "",
            "type": "EMPLOYEE",
            "active": True,
            "locale": "en_IN",
            "tenantId": TENANT_ID,
            "roles": DEFAULT_ROLES,
            "uuid": EMPLOYEE_UUID,
        },
        "msgId": f"{int(time.time() * 1000)}|en_IN",
        "plainAccessRequest": {},
    }


def get_headers(token: str, application_no: str = "") -> Dict[str, str]:
    referer = (
        f"{BASE_URL}/digit-ui/employee/ws/consumption-details"
        f"?applicationNo={application_no}&tenantId={TENANT_ID}&service=WATER&from=WS_COMMON_CONNECTION_DETAIL"
        if application_no else f"{BASE_URL}/digit-ui/employee/ws/inbox"
    )
    return {
        "accept": "application/json, text/plain, */*",
        "content-type": "application/json;charset=UTF-8",
        "authorization": f"Bearer {token}",
        "origin": BASE_URL,
        "referer": referer,
        "user-agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/156.0.0.0 Safari/537.36",
    }


def post_search(
    session: requests.Session,
    url: str,
    token: str,
    params: Dict[str, str],
    application_no: str = "",
    timeout: int = 30,
) -> Dict[str, Any]:
    response = session.post(
        url,
        params=params,
        json={"RequestInfo": get_request_info(token)},
        headers=get_headers(token, application_no),
        timeout=timeout,
    )
    if not response.ok:
        raise RuntimeError(f"Search API HTTP {response.status_code}: {response.text[:400]}")
    try:
        body = response.json()
    except ValueError as exc:
        raise RuntimeError(f"Search API returned non-JSON response: {response.text[:300]}") from exc
    errors = body.get("Errors") or body.get("errors")
    if errors:
        raise RuntimeError(f"Search API business error: {str(errors)[:400]}")
    return body


def find_water_connection(
    session: requests.Session,
    token: str,
    acctid: str,
) -> Tuple[Dict[str, Any], str]:
    body = post_search(
        session, WC_SEARCH_URL, token,
        {"tenantId": TENANT_ID, "oldConnectionNumber": acctid},
    )
    connections = body.get("WaterConnection") or body.get("waterConnection") or []
    if not connections:
        raise WaterConnectionNotFound(f"No WaterConnection found for oldConnectionNumber={acctid}")

    exact = []
    for item in connections:
        old_no = format_acct_id(first_non_blank(
            item.get("oldConnectionNumber"), item.get("oldConnectionNo")
        ))
        if old_no and old_no == acctid:
            exact.append(item)
    if len(exact) == 1:
        selected = exact[0]
    elif len(exact) > 1:
        raise RuntimeError(f"Multiple WaterConnection records matched ACCT_ID={acctid}")
    elif len(connections) == 1:
        returned_old_no = format_acct_id(first_non_blank(
            connections[0].get("oldConnectionNumber"), connections[0].get("oldConnectionNo")
        ))
        if returned_old_no and returned_old_no != acctid:
            raise RuntimeError(
                f"WaterConnection search returned oldConnectionNumber={returned_old_no} "
                f"for requested ACCT_ID={acctid}; record rejected."
            )
        selected = connections[0]
    else:
        raise RuntimeError(f"Ambiguous WaterConnection response for ACCT_ID={acctid}: {len(connections)} records")

    application_no = str(selected.get("applicationNo") or "").strip()
    connection_no = str(selected.get("connectionNo") or "").strip()
    if not connection_no:
        raise RuntimeError(
            f"WaterConnection found for ACCT_ID={acctid}, but connectionNo is blank. "
            "ApplicationNo will not be substituted for connectionNo."
        )
    return selected, application_no


def search_meter_readings(
    session: requests.Session,
    token: str,
    connection_no: str,
    application_no: str = "",
) -> List[Dict[str, Any]]:
    body = post_search(
        session, SEARCH_METER_READING_URL, token,
        {"tenantId": TENANT_ID, "connectionNos": connection_no},
        application_no=application_no,
    )
    return body.get("meterReadings") or body.get("MeterReadings") or []


def reading_date(item: Dict[str, Any]) -> Optional[int]:
    return parse_date_to_ist_ms(item.get("currentReadingDate"))


def reading_number(item: Dict[str, Any]) -> Optional[Decimal]:
    return parse_numeric(item.get("currentReading"))


def inspect_existing_reading(
    existing: List[Dict[str, Any]],
    current_date_ms: int,
    current_reading: Optional[Decimal],
    meter_status: str,
    quality_code: str,
) -> Tuple[str, Optional[Dict[str, Any]], str]:
    """Return NONE, EXACT, CONFLICT, or FUTURE for matching-date records."""
    same_date = [item for item in existing if reading_date(item) == current_date_ms]
    if same_date:
        for item in same_date:
            old_reading = reading_number(item)
            old_status = str(item.get("meterStatus") or "").strip().lower()
            old_quality = normalize_code(item.get("readingQualityCode"))
            same_value = current_reading is not None and old_reading == current_reading
            same_meta = old_status == meter_status.lower() and old_quality == quality_code
            if same_value and same_meta:
                return "EXACT", item, "An identical meter reading already exists for this timestamp."
        return "CONFLICT", same_date[0], "A meter reading exists for this timestamp but its value/status/RQC differs."

    later = [item for item in existing if (reading_date(item) or 0) > current_date_ms]
    if later:
        return "FUTURE", max(later, key=lambda x: reading_date(x) or 0), \
            "A later meter reading already exists; inserting this historical reading needs manual review."
    return "NONE", None, ""


def get_initial_reading_and_date(connection: Dict[str, Any], fallback_date_ms: Optional[int]) -> Tuple[Optional[Decimal], Optional[int]]:
    initial_reading = parse_numeric(connection.get("initialMeterReading"))
    initial_date = None
    for key in (
        "initialMeterReadingDate", "initialReadingDate",
        "meterInstallationDate", "meterInstalledDate",
    ):
        initial_date = parse_date_to_ist_ms(connection.get(key))
        if initial_date:
            break
    if initial_date is None:
        initial_date = fallback_date_ms
    return initial_reading, initial_date


def resolve_previous_reading(
    existing: List[Dict[str, Any]],
    connection: Dict[str, Any],
    master_prior: Dict[str, Any],
    current_date_ms: int,
    fallback_date_ms: Optional[int],
) -> Tuple[Optional[Decimal], Optional[int], str]:
    # Match the DJB backend's authoritative baseline rule:
    # resolveAndApplyLastValidReading() looks up the latest earlier OK billing cycle,
    # not the latest average/provisional observation. This matters for UNMT/AVERAGE.
    earlier_ok = [
        item for item in existing
        if reading_date(item) is not None
        and reading_date(item) < current_date_ms
        and normalize_code(item.get("readingQualityCode")) == "OK"
    ]
    if earlier_ok:
        latest = max(earlier_ok, key=lambda item: reading_date(item) or 0)
        value = reading_number(latest)
        date_ms = reading_date(latest)
        if value is None or date_ms is None:
            return None, None, "Latest earlier OK meter reading has invalid reading/date."
        return value, date_ms, "Previous valid OK reading found from meterConnection/_search."

    master_reading = master_prior.get("last_reading")
    master_date = master_prior.get("last_date_ms")
    if master_reading is not None and master_date is not None and master_date < current_date_ms:
        return master_reading, master_date, "Previous reading found in master workbook."

    initial_reading, initial_date = get_initial_reading_and_date(connection, fallback_date_ms)
    if initial_reading is None:
        # Do not silently assume zero if initialMeterReading is absent.
        return None, None, "No prior reading found and WaterConnection.initialMeterReading is blank."
    if initial_date is None:
        return initial_reading, None, "Initial meter reading found, but its effective date is missing."
    if initial_date >= current_date_ms:
        return initial_reading, initial_date, "Initial meter-reading date is not earlier than current reading date."
    return initial_reading, initial_date, "Previous reading taken from WaterConnection initial meter details."


# ---------------------------------------------------------------------------
# Payload / API response validation
# ---------------------------------------------------------------------------
def build_payload(
    token: str,
    connection_no: str,
    billing_period: str,
    current_reading: Decimal,
    current_date_ms: int,
    last_reading: Decimal,
    last_date_ms: int,
    meter_status: str,
    quality_code: str,
) -> Dict[str, Any]:
    return {
        "meterReadings": {
            "billingPeriod": billing_period,
            "connectionNo": connection_no,
            "currentReading": decimal_to_string(current_reading),
            "currentReadingDate": int(current_date_ms),
            "lastReading": decimal_to_json_number(last_reading),
            "lastReadingDate": int(last_date_ms),
            "meterStatus": meter_status,
            "readingQualityCode": quality_code,
            "tenantId": TENANT_ID,
        },
        "RequestInfo": get_request_info(token),
    }


def sanitized_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    copy = json.loads(json.dumps(payload))
    request_info = copy.get("RequestInfo") or {}
    if request_info.get("authToken"):
        request_info["authToken"] = "***MASKED***"
    return copy


def response_is_success(response: requests.Response) -> Tuple[bool, str]:
    if response.status_code not in (200, 201):
        return False, f"HTTP {response.status_code}: {response.text[:500]}"
    try:
        body = response.json()
    except ValueError:
        return False, f"HTTP {response.status_code}, but response is not valid JSON: {response.text[:300]}"

    errors = body.get("Errors") or body.get("errors")
    if errors:
        return False, f"API returned business errors: {str(errors)[:500]}"

    response_info = body.get("ResponseInfo") or body.get("responseInfo") or {}
    status = str(response_info.get("status") or "").strip().lower()
    if status and status not in {"success", "successful"}:
        return False, f"ResponseInfo.status={status}: {str(body)[:500]}"

    return True, f"HTTP {response.status_code}; API response accepted."


def classify_create_error(response: requests.Response) -> Tuple[str, str]:
    text = response.text or ""
    lower = text.lower()
    if "readingqualitycode" in lower or "reading quality code" in lower:
        return "SKIPPED_UNSUPPORTED_CODE", f"Possible unsupported MDMS readingQualityCode: {text[:500]}"
    if "invalid_meter_reading_billing_period" in lower or "overlaps an existing billing cycle" in lower:
        return "REVIEW_REQUIRED", f"Billing-period overlap; existing record must be checked: {text[:500]}"
    return "FAILED", f"HTTP {response.status_code}: {text[:500]}"


# ---------------------------------------------------------------------------
# Per-row orchestration
# ---------------------------------------------------------------------------
def input_signature(
    acctid: str, current_reading: Optional[Decimal], date_ms: Optional[int],
    quality: str, status: str, blank_policy: str, billing_period_override: str,
    fallback_last_reading_date: str,
) -> str:
    raw = "|".join([
        acctid,
        decimal_to_string(current_reading) if current_reading is not None else "<BLANK>",
        str(date_ms or ""), quality, status, blank_policy,
        billing_period_override, fallback_last_reading_date,
    ])
    # Stable standard-library hash for checkpoint change detection.
    import hashlib
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def save_result(
    checkpoint: Checkpoint,
    source_key: str,
    source_row: int,
    acctid: str,
    status: str,
    reason: str,
    signature: str,
    application_no: str = "",
    connection_no: str = "",
    billing_period: str = "",
    meter_status: str = "",
    quality_code: str = "",
    current_reading: Optional[Decimal] = None,
    current_date_ms: Optional[int] = None,
    payload: Optional[Dict[str, Any]] = None,
):
    checkpoint.save({
        "source_key": source_key,
        "source_row": source_row,
        "acctid": acctid,
        "application_no": application_no,
        "connection_no": connection_no,
        "billing_period": billing_period,
        "meter_status": meter_status,
        "reading_quality_code": quality_code,
        "current_reading": decimal_to_string(current_reading) if current_reading is not None else "",
        "current_reading_date_ms": current_date_ms,
        "status": status,
        "reason": reason,
        "payload_json": json.dumps(sanitized_payload(payload), ensure_ascii=False) if payload else "",
        "input_signature": signature,
    })


def process_row(
    source_row: int,
    row: pd.Series,
    args: argparse.Namespace,
    token: str,
    master_prior_lookup: Dict[str, Dict[str, Any]],
    duplicate_accts: set[str],
    checkpoint: Checkpoint,
    successful_signatures: Dict[str, str],
) -> str:
    acctid = format_acct_id(row.get("ACCT_ID"))
    current_date_ms = parse_date_to_ist_ms(row.get("CURRENTREADATE"))
    current_reading = parse_numeric(row.get("CURRENTREADING"))
    meter_status, quality_code, raw_status = classify_meter_status(row.get("MTR_STATUS"))
    signature = input_signature(
        acctid, current_reading, current_date_ms, quality_code, meter_status,
        args.blank_reading_policy, args.billing_period, args.fallback_last_reading_date,
    )
    source_key = f"{acctid or 'NO_ACCT'}|{current_date_ms or 'NO_DATE'}"

    if not acctid:
        save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED", "ACCT_ID is blank/invalid.", signature)
        return "REVIEW_REQUIRED"
    if acctid in duplicate_accts:
        save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED", "Duplicate ACCT_ID occurs in input Excel; row was not submitted.", signature)
        return "REVIEW_REQUIRED"
    if current_date_ms is None:
        save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED", "CURRENTREADATE is blank or invalid; current date was not fabricated.", signature)
        return "REVIEW_REQUIRED"
    if not quality_code or not meter_status:
        save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED", "MTR_STATUS is blank; meterStatus/RQC cannot be derived.", signature, current_date_ms=current_date_ms)
        return "REVIEW_REQUIRED"
    if quality_code in args.skip_quality_codes:
        save_result(checkpoint, source_key, source_row, acctid, "SKIPPED_UNSUPPORTED_CODE", f"Quality code {quality_code} is in --skip-quality-codes. Raw MTR_STATUS={raw_status}.", signature, meter_status=meter_status, quality_code=quality_code, current_reading=current_reading, current_date_ms=current_date_ms)
        return "SKIPPED_UNSUPPORTED_CODE"

    # UNMT (Running Unmetered) is an AVERAGE billing-treatment code in DJB MDMS.
    # A blank source reading is expected for this status and is handled after the
    # previous valid OK/initial reading has been resolved. Do not skip it here.
    is_unmt_without_source_reading = (quality_code == "UNMT" and current_reading is None)
    if current_reading is None and args.blank_reading_policy == "skip" and not is_unmt_without_source_reading:
        save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED", "CURRENTREADING is blank/invalid. No zero/previous value has been invented. Use a confirmed --blank-reading-policy if applicable.", signature, meter_status=meter_status, quality_code=quality_code, current_date_ms=current_date_ms)
        return "REVIEW_REQUIRED"

    # Resume only when this exact input signature was previously completed.
    if not args.force_recheck and successful_signatures.get(source_key) == signature:
        return "CHECKPOINT_SKIPPED"

    application_no = ""
    connection_no = ""
    billing_period = ""
    payload = None

    try:
        with requests.Session() as session:
            connection, application_no = find_water_connection(session, token, acctid)
            connection_no = str(connection.get("connectionNo") or "").strip()
            existing = search_meter_readings(session, token, connection_no, application_no)

            fallback_date_ms = parse_date_to_ist_ms(args.fallback_last_reading_date) if args.fallback_last_reading_date else None
            prior_info = master_prior_lookup.get(acctid, {})
            last_reading, last_date_ms, prior_source = resolve_previous_reading(
                existing, connection, prior_info, current_date_ms, fallback_date_ms
            )
            if last_reading is None or last_date_ms is None:
                save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED", prior_source,
                            signature, application_no, connection_no, meter_status=meter_status,
                            quality_code=quality_code, current_reading=current_reading,
                            current_date_ms=current_date_ms)
                return "REVIEW_REQUIRED"
            if last_date_ms >= current_date_ms:
                save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED",
                            "Previous reading date must be earlier than CURRENTREADATE. " + prior_source,
                            signature, application_no, connection_no, meter_status=meter_status,
                            quality_code=quality_code, current_reading=current_reading,
                            current_date_ms=current_date_ms)
                return "REVIEW_REQUIRED"

            if current_reading is None:
                if quality_code == "UNMT":
                    # UNMT = Running Unmetered, billingTreatment=AVERAGE.
                    # Match backend normalizeAverageReadingForPersistence():
                    # persist currentReading equal to lastReading, NOT zero.
                    current_reading = last_reading
                    prior_source += " UNMT blank reading normalized to lastReading for AVERAGE treatment; no zero was invented."
                elif args.blank_reading_policy == "last":
                    current_reading = last_reading
                elif args.blank_reading_policy == "zero":
                    current_reading = Decimal("0")

            if current_reading is None:
                save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED",
                            "Current reading is unavailable after applying blank-reading policy.", signature,
                            application_no, connection_no, meter_status=meter_status,
                            quality_code=quality_code, current_date_ms=current_date_ms)
                return "REVIEW_REQUIRED"

            existing_state, existing_item, existing_reason = inspect_existing_reading(
                existing, current_date_ms, current_reading, meter_status, quality_code
            )
            if existing_state == "EXACT":
                save_result(checkpoint, source_key, source_row, acctid, "ALREADY_EXISTS", existing_reason, signature,
                            application_no, connection_no, meter_status=meter_status, quality_code=quality_code,
                            current_reading=current_reading, current_date_ms=current_date_ms)
                return "ALREADY_EXISTS"
            if existing_state in {"CONFLICT", "FUTURE"}:
                save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED", existing_reason, signature,
                            application_no, connection_no, meter_status=meter_status, quality_code=quality_code,
                            current_reading=current_reading, current_date_ms=current_date_ms)
                return "REVIEW_REQUIRED"

            if current_reading < last_reading:
                save_result(checkpoint, source_key, source_row, acctid, "REVIEW_REQUIRED",
                            f"Current reading ({current_reading}) is lower than previous reading ({last_reading}); no automatic clamping was applied.",
                            signature, application_no, connection_no, meter_status=meter_status,
                            quality_code=quality_code, current_reading=current_reading,
                            current_date_ms=current_date_ms)
                return "REVIEW_REQUIRED"

            billing_period = make_billing_period(last_date_ms, current_date_ms, args.billing_period)
            payload = build_payload(token, connection_no, billing_period, current_reading,
                                    current_date_ms, last_reading, last_date_ms,
                                    meter_status, quality_code)

            if args.log_payload:
                print(f"\n--- PAYLOAD PREVIEW | Excel row {source_row} | ACCT_ID {acctid} ---")
                print(json.dumps(sanitized_payload(payload), indent=2, ensure_ascii=False))

            if not args.execute:
                save_result(checkpoint, source_key, source_row, acctid, "DRY_RUN_READY",
                            f"Payload prepared; not submitted. {prior_source}", signature,
                            application_no, connection_no, billing_period, meter_status,
                            quality_code, current_reading, current_date_ms, payload)
                return "DRY_RUN_READY"

            # Do not blindly retry a create POST after timeout/connection errors:
            # the server may have committed the record even if the response was lost.
            try:
                response = session.post(
                    CREATE_METER_READING_URL,
                    json=payload,
                    headers=get_headers(token, application_no or connection_no),
                    timeout=args.timeout,
                )
            except requests.RequestException as exc:
                save_result(checkpoint, source_key, source_row, acctid, "UNKNOWN",
                            f"Create request outcome is unknown; no automatic retry was performed. Re-run to check _search before creating again. Error: {exc}",
                            signature, application_no, connection_no, billing_period,
                            meter_status, quality_code, current_reading, current_date_ms, payload)
                return "UNKNOWN"

            success, detail = response_is_success(response)
            if success:
                save_result(checkpoint, source_key, source_row, acctid, "SUCCESS", detail,
                            signature, application_no, connection_no, billing_period,
                            meter_status, quality_code, current_reading, current_date_ms, payload)
                return "SUCCESS"

            error_status, error_detail = classify_create_error(response)
            save_result(checkpoint, source_key, source_row, acctid, error_status, error_detail,
                        signature, application_no, connection_no, billing_period,
                        meter_status, quality_code, current_reading, current_date_ms, payload)
            return error_status

    except WaterConnectionNotFound as exc:
        # Empty successful WC search: skip this account for this migration round.
        # This is checkpointed so a full rerun does not repeatedly search it.
        save_result(checkpoint, source_key, source_row, acctid, "SKIPPED_NO_CONNECTION", str(exc), signature,
                    application_no, connection_no, billing_period, meter_status,
                    quality_code, current_reading, current_date_ms, payload)
        return "SKIPPED_NO_CONNECTION"
    except Exception as exc:
        # HTTP errors, auth errors, timeouts, malformed responses, and other unexpected
        # failures remain FAILED and will be retried on the next run.
        save_result(checkpoint, source_key, source_row, acctid, "FAILED", str(exc), signature,
                    application_no, connection_no, billing_period, meter_status,
                    quality_code, current_reading, current_date_ms, payload)
        return "FAILED"


# ---------------------------------------------------------------------------
# CLI / main
# ---------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Safe DJB May-round UNMT-only meter-reading backfill")
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT, help="Meter-reading Excel path")
    parser.add_argument("--sheet", default=DEFAULT_SHEET, help="Excel sheet name")
    parser.add_argument("--expected-round", default=EXPECTED_BILL_ROUND, help="Required BILL_ROUND_ID value; prevents mixing rounds")
    parser.add_argument("--master-file", type=Path, default=DEFAULT_MASTER, help="Optional master Excel containing prior readings")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB, help="SQLite checkpoint database for May UNMT backfill only")
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT, help="CSV report path for May UNMT backfill only")
    parser.add_argument("--limit", default="3", help="UNMT rows to process; use 'all' for every pending row (default: 3)")
    parser.add_argument("--offset", type=int, default=0, help="Skip this many Excel rows before applying --limit")
    parser.add_argument("--execute", action="store_true", help="Actually call meterConnection/_create. Without this, run is DRY RUN.")
    parser.add_argument("--validate-only", action="store_true", help="Validate Excel only; no API calls and no token required")
    parser.add_argument("--force-recheck", action="store_true", help="Do not skip rows already successful in this checkpoint")
    parser.add_argument("--workers", type=int, default=1, help="Parallel workers (default 1; keep low for migration)")
    parser.add_argument("--timeout", type=int, default=30, help="API timeout in seconds")
    parser.add_argument("--blank-reading-policy", choices=["skip", "last", "zero"], default="skip",
                        help="How to handle blank CURRENTREADING (default: skip for manual review)")
    parser.add_argument("--skip-quality-codes", default=DEFAULT_SKIP_QUALITY_CODES,
                        help="Comma-separated RQCs not to submit; pass empty string to disable")
    parser.add_argument("--billing-period", default=os.getenv("METER_BILLING_PERIOD", "").strip(),
                        help="Optional fixed billing-period override; otherwise derived from reading dates")
    parser.add_argument("--fallback-last-reading-date", default=os.getenv("MIGRATION_LAST_READING_DATE", "").strip(),
                        help="Explicit date for initial/previous reading when source has no date (e.g. 01/12/2025)")
    parser.add_argument("--log-payload", action="store_true", help="Print payload preview with token masked")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    args.skip_quality_codes = {
        normalize_code(value)
        for value in (args.skip_quality_codes or "").split(",")
        if normalize_code(value)
    }
    if args.workers < 1:
        print("ERROR: --workers must be at least 1", file=sys.stderr)
        return 2
    if args.offset < 0:
        print("ERROR: --offset cannot be negative", file=sys.stderr)
        return 2

    try:
        df = load_meter_excel(args.input, args.sheet, args.expected_round)
        duplicate_accts, _ = inspect_excel_data(df)
        before_count = len(df)
        df = df[df["MTR_STATUS"].map(normalize_code) == "UNMT"].copy()
        print(f"UNMT-only backfill filter: {len(df)} of {before_count} Excel rows selected.")
    except Exception as exc:
        print(f"ERROR loading/validating Excel: {exc}", file=sys.stderr)
        return 2

    if args.validate_only:
        print("\nValidation-only completed. No API was called and no records were created.")
        return 0

    token = os.getenv("DJB_AUTH_TOKEN", "").strip()
    if not token:
        print("ERROR: DJB_AUTH_TOKEN is not set. Export a fresh access token first.", file=sys.stderr)
        return 2

    master_path = args.master_file if args.master_file and args.master_file.exists() else None
    master_prior_lookup = load_master_prior_lookup(master_path)
    checkpoint = Checkpoint(args.db)
    successful_signatures = checkpoint.get_successful_signatures()

    rows = list(df.iterrows())
    rows = rows[args.offset:]
    if str(args.limit).lower() != "all":
        try:
            limit = int(args.limit)
            if limit < 1:
                raise ValueError
        except ValueError:
            print("ERROR: --limit must be a positive integer or 'all'", file=sys.stderr)
            return 2
        rows = rows[:limit]

    mode = "LIVE EXECUTION" if args.execute else "DRY RUN (NO CREATE API)"
    print(f"\nMode: {mode}")
    print(f"Billing round: {args.expected_round} | input: {args.input.name} | sheet: {args.sheet}")
    print("Previous reading preference: latest earlier record from meterConnection/_search; master/initial reading used only as fallback.")
    print(f"Rows selected: {len(rows)} | workers={args.workers} | blank-reading-policy={args.blank_reading_policy}")
    print(f"Skipped RQCs: {sorted(args.skip_quality_codes) if args.skip_quality_codes else 'None'}")
    if args.execute:
        print("WARNING: --execute is enabled. Validated rows will be submitted to the DJB API.")

    counts: Counter = Counter()
    started = time.time()

    # Default is serial. If workers > 1, each row still gets its own Session.
    from concurrent.futures import ThreadPoolExecutor, as_completed
    with ThreadPoolExecutor(max_workers=args.workers) as executor:
        futures = {
            executor.submit(
                process_row,
                int(index) + 2,
                row,
                args,
                token,
                master_prior_lookup,
                duplicate_accts,
                checkpoint,
                successful_signatures,
            ): int(index) + 2
            for index, row in rows
        }
        total = len(futures)
        for completed, future in enumerate(as_completed(futures), 1):
            try:
                result = future.result()
            except Exception as exc:
                result = "FAILED"
                print(f"Unexpected worker exception for Excel row {futures[future]}: {exc}")
            counts[result] += 1
            if completed % 10 == 0 or completed == total:
                elapsed = max(time.time() - started, 0.001)
                print(f"Progress {completed}/{total} | {dict(counts)} | {completed / elapsed:.2f} rows/sec")

    checkpoint.export(args.report)
    print("\n--- MIGRATION RUN FINISHED ---")
    print(f"Mode: {mode}")
    print(f"Summary: {dict(counts)}")
    print(f"Checkpoint DB: {args.db.resolve()}")
    print(f"Report: {args.report.resolve()}")
    print(f"Exceptions: {args.report.with_name(args.report.stem + '_exceptions.csv').resolve()}")
    print("Note: DRY_RUN_READY records were prepared only; no _create request was sent." if not args.execute else "Check SUCCESS/ALREADY_EXISTS/REVIEW_REQUIRED/UNKNOWN in the report before proceeding.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
