#!/usr/bin/env python3
"""DJB 2026-02 meter-reading migration (sequential, no SQLite DB).

Key behaviour:
- Reuses the user's 2026-02 one-by-one API migration flow.
- Searches WaterConnection and meter readings before every create.
- Skips an exact reading already persisted by an earlier run.
- Never creates a second record for a timestamp that already has a conflicting reading.
- Requires the immediately previous 2026-01 round reading to be confirmed in the API
  (exact date + value) before allowing any 2026-02 create.
- Uses previous valid OK reading for AVERAGE/UNMT baseline; blank AVERAGE reading
  is persisted as currentReading == lastReading (never silently converted to zero).
- Does not use the master file or WaterConnection initial reading to bypass a missing
  previous-round record. If 2026-01 is missing, 2026-02 is deferred.
- Dry-run by default. Pass --execute for live API creates.
- No SQLite checkpoint: API search is the source of truth when rerunning this script.
"""

import argparse
import csv
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests

CREATE_METER_READING_URL = "https://dev-djberp.nitcon.in/ws-calculator/meterConnection/_create"
SEARCH_METER_READING_URL = "https://dev-djberp.nitcon.in/ws-calculator/meterConnection/_search"
WC_SEARCH_URL = "https://dev-djberp.nitcon.in/ws-services/wc/_search"

TENANT_ID = "dl.djb"
DEFAULT_INPUT = "2026_02_md.xlsx"
DEFAULT_SHEET = "2026-02"
DEFAULT_MASTER = "Sangam_Vihar_masterdata.xlsx"
DEFAULT_REPORT = "meter_reading_2026_02_resume_report.csv"
DEFAULT_SKIPPED_REPORT = "meter_reading_2026_02_resume_skipped_codes.csv"
DEFAULT_LOG = "meter_reading_2026_02_resume.log"
DEFAULT_DEFER_REPORT = "sangam_vihar_meter_reading_report_2026_01.csv"

EMPLOYEE_UUID = os.getenv("DJB_EMP_UUID", "780185e4-b5ba-42c0-a0e1-63a26c7a359f")
EMPLOYEE_ID = int(os.getenv("DJB_EMP_ID", "866"))
IST_TZ = timezone(timedelta(hours=5, minutes=30))
EXCEL_EPOCH = datetime(1899, 12, 30, tzinfo=IST_TZ)

# Only codes present in the DJBReadingQualityCode MDMS configuration are submitted.
# The following are configured for AVERAGE billing in the supplied MDMS master.
AVERAGE_QUALITY_CODES = {
    "UNMT", "TEST", "MREV", "STP", "MTTM", "BYPS", "MLOC", "PLOC",
    "RDDT", "ADF", "DUST", "VMMT", "MBUR", "NRES",
}
SUPPORTED_QUALITY_CODES = AVERAGE_QUALITY_CODES | {"OK"}
WORKING_STATUS_CODES = {"WORKING", "OK"}
DEFAULT_SKIP_CODES = {"NUW", "NS"}  # NUW and NS are not in the supplied active MDMS master.

REPORT_FIELDS = [
    "source_row", "acctid", "application_no", "connection_no", "billing_period",
    "meter_status", "reading_quality_code", "last_reading", "last_reading_date_ms",
    "current_reading", "current_reading_date_ms", "status", "reason", "payload_json",
]


def setup_logger(log_path: str) -> logging.Logger:
    logger = logging.getLogger("djb_mr_2026_02_resume")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s", "%Y-%m-%d %H:%M:%S")
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    fh = logging.FileHandler(log_path, mode="w", encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(sh)
    logger.addHandler(fh)
    return logger


def is_blank(value: Any) -> bool:
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    return str(value).strip().lower() in {"", "nan", "none", "null", "na", "n/a", "-"}


def normalize_acctid(value: Any) -> str:
    if is_blank(value):
        return ""
    s = str(value).strip()
    if re.fullmatch(r"\d+\.0", s):
        s = s[:-2]
    if s.isdigit() and len(s) < 10:
        s = s.zfill(10)
    return s


def normalize_code(value: Any) -> str:
    if is_blank(value):
        return ""
    return re.sub(r"[^A-Za-z0-9_]+", "", str(value)).upper()


def parse_decimal(value: Any) -> Optional[Decimal]:
    if is_blank(value):
        return None
    s = str(value).strip().replace(",", "")
    try:
        n = Decimal(s)
    except InvalidOperation:
        return None
    if not n.is_finite() or n < 0:
        return None
    return n


def decimal_text(value: Decimal) -> str:
    s = format(value.normalize(), "f")
    return "0" if s in {"-0", ""} else s


def decimal_json_number(value: Decimal) -> int | float:
    return int(value) if value == value.to_integral_value() else float(value)


def parse_date_ms(value: Any) -> Optional[int]:
    """Parse Excel serials, Unix seconds/ms and date strings into IST epoch ms."""
    if is_blank(value):
        return None
    if isinstance(value, (int, float, Decimal)) or re.fullmatch(r"\d+(?:\.\d+)?", str(value).strip()):
        try:
            n = float(value)
        except (TypeError, ValueError):
            n = None
        if n is not None:
            # Excel date serials are ~20,000-80,000 for modern dates.
            if 20000 <= n <= 80000:
                dt = EXCEL_EPOCH + timedelta(days=n)
                return int(dt.timestamp() * 1000)
            # Unix timestamp in seconds.
            if 1_000_000_000 <= n < 100_000_000_000:
                return int(n * 1000)
            # Unix timestamp in milliseconds.
            if n >= 100_000_000_000:
                return int(n)
    ts = pd.to_datetime(str(value).strip(), errors="coerce", dayfirst=False)
    if pd.isna(ts):
        ts = pd.to_datetime(str(value).strip(), errors="coerce", dayfirst=True)
    if pd.isna(ts):
        return None
    dt = datetime(ts.year, ts.month, ts.day, ts.hour, ts.minute, ts.second, tzinfo=IST_TZ)
    return int(dt.timestamp() * 1000)


def date_label(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=IST_TZ).strftime("%-d/%-m/%Y")


def resolve_status_and_rqc(raw_value: Any) -> Tuple[str, str, str]:
    raw = normalize_code(raw_value)
    if raw in WORKING_STATUS_CODES:
        return "Working", "OK", raw
    if raw in SUPPORTED_QUALITY_CODES:
        return "Locked", raw, raw
    return "", raw, raw


def get_request_info(token: str) -> Dict[str, Any]:
    return {
        "apiId": "Rainmaker",
        "authToken": token,
        "userInfo": {
            "id": EMPLOYEE_ID,
            "userName": os.getenv("DJB_EMP_USERNAME", "6201033951"),
            "name": os.getenv("DJB_EMP_NAME", "DJB Migration Employee"),
            "mobileNumber": os.getenv("DJB_EMP_MOBILE", "6201033951"),
            "emailId": os.getenv("DJB_EMP_EMAIL", ""),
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


def get_headers(token: str, app_no: str = "") -> Dict[str, str]:
    referer = (
        "https://dev-djberp.nitcon.in/digit-ui/employee/ws/consumption-details"
        f"?applicationNo={app_no}&tenantId={TENANT_ID}&service=WATER&from=WS_COMMON_CONNECTION_DETAIL"
        if app_no else "https://dev-djberp.nitcon.in/digit-ui/employee/ws/inbox"
    )
    return {
        "accept": "application/json, text/plain, */*",
        "content-type": "application/json;charset=UTF-8",
        "authorization": f"Bearer {token}",
        "origin": "https://dev-djberp.nitcon.in",
        "referer": referer,
        "user-agent": "Mozilla/5.0 (X11; Ubuntu; Linux x86_64) AppleWebKit/537.36 Chrome/156.0.0.0 Safari/537.36",
    }


def post_json(session: requests.Session, url: str, token: str, params: Dict[str, Any], app_no: str = "") -> Dict[str, Any]:
    response = session.post(
        url,
        params=params,
        json={"RequestInfo": get_request_info(token)},
        headers=get_headers(token, app_no),
        timeout=30,
    )
    if response.status_code not in (200, 201):
        raise RuntimeError(f"HTTP {response.status_code}: {response.text[:400]}")
    try:
        body = response.json()
    except ValueError as exc:
        raise RuntimeError(f"API returned non-JSON response: {response.text[:300]}") from exc
    errors = body.get("Errors") or body.get("errors")
    if errors:
        raise RuntimeError(f"API business errors: {str(errors)[:400]}")
    return body


def find_water_connection(session: requests.Session, token: str, acctid: str) -> Tuple[Dict[str, Any], str]:
    candidates = [acctid]
    stripped = acctid.lstrip("0")
    if stripped and stripped != acctid:
        candidates.append(stripped)
    for candidate in candidates:
        body = post_json(
            session, WC_SEARCH_URL, token,
            {"tenantId": TENANT_ID, "oldConnectionNumber": candidate},
        )
        connections = body.get("WaterConnection") or []
        if not connections:
            continue
        # Require an exact oldConnectionNo match if API returned that field.
        exact = [c for c in connections if not c.get("oldConnectionNo") or str(c.get("oldConnectionNo")).strip() == candidate]
        if len(exact) == 1:
            connection = exact[0]
            connection_no = str(connection.get("connectionNo") or "").strip()
            if not connection_no:
                raise RuntimeError("WaterConnection exists but connectionNo is blank; applicationNo will not be used as connectionNo.")
            return connection, str(connection.get("applicationNo") or "").strip()
        if len(exact) > 1 or len(connections) > 1:
            raise RuntimeError(f"Ambiguous WaterConnection search for ACCT_ID={acctid}; returned {len(connections)} rows.")
    raise LookupError(f"No WaterConnection found for oldConnectionNumber={acctid}")


def search_meter_readings(session: requests.Session, token: str, connection_no: str, app_no: str) -> List[Dict[str, Any]]:
    body = post_json(
        session, SEARCH_METER_READING_URL, token,
        {"tenantId": TENANT_ID, "connectionNos": connection_no, "offset": 0, "limit": 500},
        app_no,
    )
    return body.get("meterReadings") or body.get("MeterReadings") or []


def existing_reading_date(item: Dict[str, Any]) -> Optional[int]:
    return parse_date_ms(item.get("currentReadingDate") or item.get("currentreadingdate"))


def existing_reading_value(item: Dict[str, Any]) -> Optional[Decimal]:
    return parse_decimal(item.get("currentReading", item.get("currentreading")))


def existing_rqc(item: Dict[str, Any]) -> str:
    value = item.get("readingQualityCode") or item.get("readingqualitycode")
    if not value and isinstance(item.get("billingCycle"), dict):
        value = item["billingCycle"].get("readingQualityCode")
    return normalize_code(value)


def inspect_existing_reading(
    existing: List[Dict[str, Any]], current_date_ms: int, current_reading: Decimal,
    meter_status: str, quality_code: str,
) -> Tuple[str, str]:
    same_date = [x for x in existing if existing_reading_date(x) == current_date_ms]
    if same_date:
        for item in same_date:
            old_value = existing_reading_value(item)
            old_status = str(item.get("meterStatus") or item.get("meterstatus") or "").strip().lower()
            old_rqc = existing_rqc(item)
            value_ok = old_value == current_reading
            status_ok = old_status == meter_status.lower()
            # If RQC is not exposed by _search, timestamp + value + meter status still
            # proves the row exists; report the missing RQC for audit, but never duplicate it.
            rqc_ok = (old_rqc == quality_code) if old_rqc else True
            if value_ok and status_ok and rqc_ok:
                suffix = "" if old_rqc else " (RQC not returned by search API; skipped by matching timestamp/value/status)"
                return "ALREADY_EXISTS", "Identical meter reading already exists for this timestamp." + suffix
        return "REVIEW_REQUIRED", "A meter reading already exists for this timestamp but value/status/RQC differs; duplicate create blocked."
    later = [x for x in existing if (existing_reading_date(x) or 0) > current_date_ms]
    if later:
        return "REVIEW_REQUIRED", "A later meter reading already exists; historical insertion may overlap the billing sequence."
    return "MISSING", "No meter reading exists for this timestamp."


def valid_master_value(row: pd.Series, keys: List[str]) -> Optional[Decimal]:
    for key in keys:
        value = parse_decimal(row.get(key))
        if value is not None:
            return value
    return None


def valid_master_date(row: pd.Series, keys: List[str]) -> Optional[int]:
    for key in keys:
        value = parse_date_ms(row.get(key))
        if value is not None:
            return value
    return None


def load_master_lookup(path: str, logger: logging.Logger) -> Dict[str, Dict[str, Any]]:
    lookup: Dict[str, Dict[str, Any]] = {}
    if not Path(path).exists():
        logger.warning("Master Excel %s not found; only API/initial-meter baselines will be used.", path)
        return lookup
    xls = pd.ExcelFile(path)
    sheet = "data" if "data" in xls.sheet_names else xls.sheet_names[0]
    df = pd.read_excel(xls, sheet_name=sheet, dtype=str)
    for _, row in df.iterrows():
        acctid = normalize_acctid(row.get("ACCTID"))
        if not acctid:
            continue
        value = valid_master_value(row, ["ACTLRGMTRRD", "RGMTRRD"])
        date_ms = valid_master_date(row, ["ACTLMTRRDDT", "PREVMTRRDDT"])
        if value is not None and date_ms is not None:
            lookup[acctid] = {"reading": value, "date_ms": date_ms}
    logger.info("Loaded %d dated prior-reading records from %s [sheet=%s].", len(lookup), path, sheet)
    return lookup


def verify_previous_round_record(
    existing: List[Dict[str, Any]], previous_round_entry: Dict[str, Any],
) -> Tuple[bool, str]:
    """Require the exact 2026-01 report reading (date + value) to exist in API search."""
    expected_date = parse_date_ms(previous_round_entry.get("current_reading_date_ms"))
    expected_value = parse_decimal(previous_round_entry.get("current_reading"))
    expected_status = str(previous_round_entry.get("meter_status") or "").strip().lower()
    expected_rqc = normalize_code(previous_round_entry.get("reading_quality_code"))
    if expected_date is None or expected_value is None:
        return False, "Previous-round report has no valid reading date/value; 2026-02 reading deferred."

    same_date = [x for x in existing if existing_reading_date(x) == expected_date]
    if not same_date:
        return False, (
            "2026-01 reading is not present in meterConnection/_search at the exact previous-round "
            f"date ({date_label(expected_date)}); 2026-02 create blocked."
        )

    for item in same_date:
        api_value = existing_reading_value(item)
        api_status = str(item.get("meterStatus") or item.get("meterstatus") or "").strip().lower()
        api_rqc = existing_rqc(item)
        value_ok = api_value == expected_value
        status_ok = not expected_status or not api_status or api_status == expected_status
        rqc_ok = not expected_rqc or not api_rqc or api_rqc == expected_rqc
        if value_ok and status_ok and rqc_ok:
            return True, (
                f"Previous 2026-01 reading confirmed in API ({date_label(expected_date)}, "
                f"value={decimal_text(expected_value)}); current round may proceed."
            )

    return False, (
        f"2026-01 reading exists at {date_label(expected_date)} but API value/status/RQC "
        "does not match the previous-round report; 2026-02 create blocked for review."
    )


def resolve_previous_reading(
    existing: List[Dict[str, Any]], connection: Dict[str, Any], master: Dict[str, Any], current_date_ms: int,
) -> Tuple[Optional[Decimal], Optional[int], str]:
    # For DJB AVERAGE RQCs, use the most recent earlier OK cycle as the register baseline.
    earlier_ok = [
        x for x in existing
        if existing_reading_date(x) is not None
        and existing_reading_date(x) < current_date_ms
        and existing_rqc(x) == "OK"
    ]
    if earlier_ok:
        latest = max(earlier_ok, key=lambda x: existing_reading_date(x) or 0)
        value = existing_reading_value(latest)
        date_ms = existing_reading_date(latest)
        if value is not None and date_ms is not None:
            return value, date_ms, "Latest earlier OK reading from meterConnection/_search"

    if master.get("reading") is not None and master.get("date_ms") is not None and master["date_ms"] < current_date_ms:
        return master["reading"], master["date_ms"], "Master Excel previous reading"

    additional_details = connection.get("additionalDetails") or {}
    initial_raw = connection.get("initialMeterReading")
    if initial_raw is None:
        initial_raw = additional_details.get("initialMeterReading")
    initial_value = parse_decimal(initial_raw)

    initial_date = None
    date_keys = (
        "initialMeterReadingDate", "initialReadingDate",
        "meterInstallationDate", "meterInstalledDate", "connectionExecutionDate",
    )
    for key in date_keys:
        initial_date = parse_date_ms(connection.get(key))
        if initial_date is not None:
            break
    if initial_date is None:
        for key in date_keys:
            initial_date = parse_date_ms(additional_details.get(key))
            if initial_date is not None:
                break
    if initial_value is not None and initial_date is not None and initial_date < current_date_ms:
        return initial_value, initial_date, "WaterConnection initialMeterReading + installation/execution date"
    if initial_value is not None:
        return None, None, "WaterConnection initialMeterReading exists but a valid earlier effective date is missing."
    return None, None, "No earlier OK reading, dated master reading, or dated initial meter reading found."


def build_payload(token: str, connection_no: str, billing_period: str, current_reading: Decimal,
                  current_date_ms: int, last_reading: Decimal, last_date_ms: int,
                  meter_status: str, quality_code: str) -> Dict[str, Any]:
    return {
        "meterReadings": {
            "billingPeriod": billing_period,
            "connectionNo": connection_no,
            "currentReading": decimal_text(current_reading),
            "currentReadingDate": int(current_date_ms),
            "lastReading": decimal_json_number(last_reading),
            "lastReadingDate": int(last_date_ms),
            "meterStatus": meter_status,
            "readingQualityCode": quality_code,
            "tenantId": TENANT_ID,
        },
        "RequestInfo": get_request_info(token),
    }


def masked_payload(payload: Dict[str, Any]) -> str:
    copy = json.loads(json.dumps(payload))
    if copy.get("RequestInfo", {}).get("authToken"):
        copy["RequestInfo"]["authToken"] = "***MASKED***"
    return json.dumps(copy, ensure_ascii=False, separators=(",", ":"))


def api_response_success(response: requests.Response) -> Tuple[bool, str]:
    if response.status_code not in (200, 201):
        return False, f"HTTP {response.status_code}: {response.text[:400]}"
    try:
        body = response.json()
    except ValueError:
        return False, f"HTTP {response.status_code}, non-JSON response: {response.text[:300]}"
    if body.get("Errors") or body.get("errors"):
        return False, f"Business errors: {str(body.get('Errors') or body.get('errors'))[:400]}"
    info = body.get("ResponseInfo") or body.get("responseInfo") or {}
    status = str(info.get("status") or "").strip().lower()
    if status and status not in {"successful", "success"}:
        return False, f"API ResponseInfo.status={status}: {str(body)[:350]}"
    return True, f"HTTP {response.status_code}; ResponseInfo.status={status or 'not returned'}"


def write_report_row(writer: csv.DictWriter, handle, rec: Dict[str, Any]) -> None:
    writer.writerow({key: rec.get(key, "") for key in REPORT_FIELDS})
    handle.flush()


def process_one(
    session: requests.Session, token: str, row: pd.Series, source_row: int,
    master_lookup: Dict[str, Dict[str, Any]], skip_codes: set[str], previous_round_entry: Dict[str, Any], execute: bool,
    log_payload: bool, logger: logging.Logger,
) -> Dict[str, Any]:
    acctid = normalize_acctid(row.get("ACCT_ID"))
    current_date_ms = parse_date_ms(row.get("CURRENTREADATE"))
    raw_status = row.get("MTR_STATUS")
    meter_status, quality_code, raw_code = resolve_status_and_rqc(raw_status)
    source_reading = parse_decimal(row.get("CURRENTREADING"))

    rec = {"source_row": source_row, "acctid": acctid, "application_no": "", "connection_no": "",
           "billing_period": "", "meter_status": meter_status, "reading_quality_code": quality_code,
           "last_reading": "", "last_reading_date_ms": "", "current_reading": "",
           "current_reading_date_ms": current_date_ms or "", "status": "", "reason": "", "payload_json": ""}

    def finish(status: str, reason: str, payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        rec["status"] = status
        rec["reason"] = reason
        if payload is not None:
            rec["payload_json"] = masked_payload(payload)
        logger.info("[%s] %s | acctid=%s | connection=%s | RQC=%s | %s", source_row, status, acctid, rec["connection_no"], quality_code, reason)
        return rec

    if not acctid:
        return finish("REVIEW_REQUIRED", "ACCT_ID is blank/invalid.")
    if current_date_ms is None:
        return finish("REVIEW_REQUIRED", "CURRENTREADATE is blank/invalid; date was not fabricated.")
    if not raw_code:
        return finish("REVIEW_REQUIRED", "MTR_STATUS is blank; meterStatus/RQC cannot be derived.")
    if quality_code in skip_codes:
        return finish("SKIPPED_UNSUPPORTED_CODE", f"RQC {quality_code} is configured in --skip-quality-codes.")
    if quality_code not in SUPPORTED_QUALITY_CODES:
        return finish("SKIPPED_UNSUPPORTED_CODE", f"RQC {quality_code} is not in the supplied active DJBReadingQualityCode MDMS master; not submitted.")

    try:
        connection, app_no = find_water_connection(session, token, acctid)
        connection_no = str(connection.get("connectionNo") or "").strip()
        rec["application_no"] = app_no
        rec["connection_no"] = connection_no
    except LookupError as exc:
        return finish("SKIPPED_NO_CONNECTION", str(exc))
    except Exception as exc:
        return finish("FAILED", f"WaterConnection search failed: {exc}")

    try:
        existing = search_meter_readings(session, token, connection_no, app_no)
    except Exception as exc:
        return finish("FAILED", f"Meter reading search failed; create not attempted: {exc}")

    previous_round_ok, previous_round_reason = verify_previous_round_record(existing, previous_round_entry)
    if not previous_round_ok:
        return finish("DEFERRED_PREVIOUS_CYCLE_MISSING", previous_round_reason)

    previous, previous_date_ms, previous_source = resolve_previous_reading(
        existing, connection, master_lookup.get(acctid, {}), current_date_ms
    )
    if previous is None or previous_date_ms is None:
        return finish("REVIEW_REQUIRED", previous_source)
    if previous_date_ms >= current_date_ms:
        return finish("REVIEW_REQUIRED", f"Previous reading date is not earlier than current date. Source: {previous_source}")

    # RQC AVERAGE: a blank meter value is not zero. Preserve the register baseline.
    if source_reading is None:
        if quality_code in AVERAGE_QUALITY_CODES:
            current_reading = previous
            reading_source_note = "Blank AVERAGE reading normalized to previous reading; no zero invented."
        else:
            return finish("REVIEW_REQUIRED", "CURRENTREADING is blank/invalid for ACTUAL RQC.")
    else:
        current_reading = source_reading
        reading_source_note = "Current reading taken from Excel."

    state, existing_reason = inspect_existing_reading(
        existing, current_date_ms, current_reading, meter_status, quality_code
    )
    if state == "ALREADY_EXISTS":
        return finish("ALREADY_EXISTS", existing_reason)
    if state == "REVIEW_REQUIRED":
        return finish("REVIEW_REQUIRED", existing_reason)

    if current_reading < previous:
        return finish("REVIEW_REQUIRED", f"Current reading {current_reading} is lower than previous reading {previous}; no automatic clamping. {previous_source}")

    billing_period = f"{date_label(previous_date_ms)} - {date_label(current_date_ms)}"
    rec.update({
        "billing_period": billing_period,
        "last_reading": decimal_text(previous),
        "last_reading_date_ms": previous_date_ms,
        "current_reading": decimal_text(current_reading),
    })
    payload = build_payload(token, connection_no, billing_period, current_reading, current_date_ms,
                            previous, previous_date_ms, meter_status, quality_code)
    if log_payload:
        logger.info("[%s] PAYLOAD (token masked): %s", source_row, masked_payload(payload))

    if not execute:
        return finish("DRY_RUN_READY", f"{reading_source_note} Previous source: {previous_source}", payload)

    # Do not blindly retry a POST after a timeout. Re-search first to avoid duplicate creation.
    for attempt in range(1, 4):
        try:
            response = session.post(CREATE_METER_READING_URL, json=payload,
                                    headers=get_headers(token, app_no or connection_no), timeout=35)
            ok, response_reason = api_response_success(response)
            if ok:
                return finish("SUCCESS", f"{response_reason}. {reading_source_note} Previous source: {previous_source}", payload)

            response_text = response.text or ""
            if "INVALID_METER_READING_BILLING_PERIOD" in response_text or "overlaps an existing billing cycle" in response_text.lower():
                # The overlap error is not proof that the exact same reading exists.
                try:
                    refreshed = search_meter_readings(session, token, connection_no, app_no)
                    state2, reason2 = inspect_existing_reading(refreshed, current_date_ms, current_reading, meter_status, quality_code)
                    if state2 == "ALREADY_EXISTS":
                        return finish("ALREADY_EXISTS", "Create returned overlap; follow-up search confirmed exact reading. " + reason2, payload)
                except Exception:
                    pass
                return finish("REVIEW_REQUIRED", f"Billing-period overlap; exact reading was not confirmed. {response_reason}", payload)

            if attempt == 3:
                return finish("FAILED", response_reason, payload)
            logger.warning("[%s] Create attempt %d/3 failed: %s", source_row, attempt, response_reason)
            time.sleep(2)
        except requests.RequestException as exc:
            # Request may have reached the server. Search before considering another POST.
            try:
                refreshed = search_meter_readings(session, token, connection_no, app_no)
                state2, reason2 = inspect_existing_reading(refreshed, current_date_ms, current_reading, meter_status, quality_code)
                if state2 == "ALREADY_EXISTS":
                    return finish("SUCCESS_CONFIRMED_AFTER_TIMEOUT", "Create response was lost; search confirms the reading exists. " + reason2, payload)
                if state2 == "REVIEW_REQUIRED":
                    return finish("REVIEW_REQUIRED", "Create outcome uncertain after request exception; search found a timestamp conflict. " + reason2, payload)
            except Exception as search_exc:
                return finish("FAILED", f"Create request exception ({exc}); follow-up search also failed ({search_exc}); not retried to avoid duplicate.", payload)
            if attempt == 3:
                return finish("FAILED", f"Create request failed after {attempt} attempts: {exc}", payload)
            logger.warning("[%s] Create request exception attempt %d/3; no matching reading found, retrying: %s", source_row, attempt, exc)
            time.sleep(2)

    return finish("FAILED", "Create attempts exhausted without confirmed success.", payload)


def load_previous_round_report(path: str, logger: logging.Logger) -> Dict[str, Dict[str, Any]]:
    """Load every 2026-01 result; only SUCCESS/ALREADY_EXISTS are candidates for API confirmation."""
    report_path = Path(path)
    if not report_path.exists():
        raise FileNotFoundError(f"Previous-round report not found: {path}")
    prior = pd.read_csv(report_path, dtype=str).fillna("")
    required_cols = {
        "acctid", "status", "current_reading_date_ms", "current_reading", "meter_status",
        "reading_quality_code",
    }
    missing = required_cols - set(prior.columns)
    if missing:
        raise ValueError(f"Previous-round report is missing required columns: {sorted(missing)}")
    prior["acctid_norm"] = prior["acctid"].map(normalize_acctid)
    if prior["acctid_norm"].eq("").any():
        raise ValueError("Previous-round report contains blank/invalid ACCT_ID values.")
    duplicates = prior["acctid_norm"].duplicated(keep=False)
    if duplicates.any():
        sample = prior.loc[duplicates, "acctid_norm"].head(10).tolist()
        raise ValueError(f"Previous-round report contains duplicate ACCT_IDs; examples: {sample}")
    lookup = {row["acctid_norm"]: row.to_dict() for _, row in prior.iterrows()}
    status_counts = prior["status"].str.upper().value_counts().to_dict()
    logger.info("Loaded %d previous-round results from %s; statuses=%s", len(lookup), path, status_counts)
    logger.info("2026-02 will proceed only when the exact 2026-01 date/value is confirmed by API search.")
    return lookup


def make_deferred_record(row: pd.Series, source_row: int, status: str, reason: str) -> Dict[str, Any]:
    acctid = normalize_acctid(row.get("ACCT_ID"))
    raw_code = normalize_code(row.get("MTR_STATUS"))
    meter_status, quality_code, _ = resolve_status_and_rqc(row.get("MTR_STATUS"))
    current_date_ms = parse_date_ms(row.get("CURRENTREADATE"))
    current_value = parse_decimal(row.get("CURRENTREADING"))
    return {
        "source_row": source_row,
        "acctid": acctid,
        "application_no": "",
        "connection_no": "",
        "billing_period": "",
        "meter_status": meter_status,
        "reading_quality_code": quality_code or raw_code,
        "last_reading": "",
        "last_reading_date_ms": "",
        "current_reading": decimal_text(current_value) if current_value is not None else "",
        "current_reading_date_ms": current_date_ms or "",
        "status": status,
        "reason": reason,
        "payload_json": "",
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Resume-safe DJB 2026-02 meter-reading migration using the user's sequential script flow.")
    parser.add_argument("--input", default=DEFAULT_INPUT)
    parser.add_argument("--sheet", default=DEFAULT_SHEET)
    parser.add_argument("--master-file", default=DEFAULT_MASTER)
    parser.add_argument("--report", default=DEFAULT_REPORT)
    parser.add_argument("--skipped-report", default=DEFAULT_SKIPPED_REPORT)
    parser.add_argument("--log", default=DEFAULT_LOG)
    parser.add_argument("--offset", type=int, default=0, help="Zero-based Excel data-row offset.")
    parser.add_argument("--limit", default="all", help="Number of rows to process, or 'all'.")
    parser.add_argument("--skip-quality-codes", default="NUW,NS", help="Comma-separated RQCs to skip; default NUW,NS.")
    parser.add_argument("--previous-round-report", default=DEFAULT_DEFER_REPORT,
                        help="2026-01 report; every record must be confirmed in API before 2026-02 proceeds.")
    parser.add_argument("--workers", type=int, default=1, help="Only 1 is supported; processing is sequential.")
    parser.add_argument("--execute", action="store_true", help="Actually call _create. Without this flag the script only dry-runs.")
    parser.add_argument("--log-payload", action="store_true", help="Log payload with authToken masked.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    token = os.getenv("DJB_AUTH_TOKEN", "").strip()
    if not token:
        print("ERROR: DJB_AUTH_TOKEN is not set. Run: export DJB_AUTH_TOKEN='your_fresh_token'", file=sys.stderr)
        return 2
    if args.workers != 1:
        print("ERROR: This script is sequential; pass --workers 1.", file=sys.stderr)
        return 2
    if args.offset < 0:
        print("ERROR: --offset cannot be negative.", file=sys.stderr)
        return 2
    try:
        limit = None if str(args.limit).lower() == "all" else int(args.limit)
        if limit is not None and limit < 1:
            raise ValueError
    except ValueError:
        print("ERROR: --limit must be a positive integer or 'all'.", file=sys.stderr)
        return 2

    logger = setup_logger(args.log)
    input_path = Path(args.input)
    if not input_path.exists():
        logger.error("Input Excel not found: %s", input_path)
        return 2
    xls = pd.ExcelFile(input_path)
    sheet = args.sheet if args.sheet in xls.sheet_names else (xls.sheet_names[0] if len(xls.sheet_names) == 1 else None)
    if not sheet:
        logger.error("Sheet '%s' not found. Available sheets: %s", args.sheet, xls.sheet_names)
        return 2
    df = pd.read_excel(xls, sheet_name=sheet, dtype=str)
    required = {"ACCT_ID", "BILL_ROUND_ID", "MTR_STATUS", "CURRENTREADATE", "CURRENTREADING"}
    missing = required - set(df.columns)
    if missing:
        logger.error("Missing required Excel columns: %s", sorted(missing))
        return 2
    if "BILL_ROUND_ID" in df.columns:
        rounds = sorted({str(x).strip() for x in df["BILL_ROUND_ID"].dropna().unique()})
        if rounds and rounds != ["2026-02"]:
            logger.error("Input has unexpected BILL_ROUND_ID values: %s", rounds)
            return 2
    if df["ACCT_ID"].map(normalize_acctid).duplicated().any():
        dupes = df.loc[df["ACCT_ID"].map(normalize_acctid).duplicated(keep=False), "ACCT_ID"].tolist()
        logger.error("Duplicate ACCT_ID values exist in Excel; stopping. Examples: %s", dupes[:10])
        return 2

    # Log the actual round and reading-date span before any API requests.
    round_values = sorted({str(x).strip() for x in df["BILL_ROUND_ID"].dropna().unique()})
    date_values = [parse_date_ms(x) for x in df["CURRENTREADATE"].tolist()]
    valid_dates = [x for x in date_values if x is not None]
    if not valid_dates:
        logger.error("No valid CURRENTREADATE values found; stopping.")
        return 2
    logger.info("Workbook validation: rows=%d, unique_ACCT_ID=%d, BILL_ROUND_ID=%s, current_reading_dates=%s..%s",
                len(df), df["ACCT_ID"].map(normalize_acctid).nunique(), round_values,
                date_label(min(valid_dates)), date_label(max(valid_dates)))
    rqc_counts = df["MTR_STATUS"].map(normalize_code).value_counts(dropna=False).to_dict()
    logger.info("MTR_STATUS counts: %s", rqc_counts)

    master_lookup: Dict[str, Dict[str, Any]] = {}
    if Path(args.master_file).exists():
        master_lookup = load_master_lookup(args.master_file, logger)
    else:
        logger.warning("Master file not found (%s). Previous-round gate still applies; no 2026-02 create without an exact 2026-01 API record.", args.master_file)

    start = args.offset
    end = len(df) if limit is None else min(len(df), start + limit)
    if start >= len(df):
        logger.error("Offset %d is beyond Excel rows (%d).", start, len(df))
        return 2
    work = df.iloc[start:end]
    mode = "LIVE EXECUTION" if args.execute else "DRY RUN (NO _create CALLS)"
    logger.info("Starting 2026-02 sequential migration: mode=%s, rows=%d, offset=%d, input=%s, sheet=%s", mode, len(work), start, input_path, sheet)
    logger.info("Existing readings are checked via meterConnection/_search before every create. No local DB is used.")
    logger.info("STRICT RULE: no 2026-02 reading is created unless the exact 2026-01 reading is confirmed in API search.")

    skip_codes = {normalize_code(x) for x in args.skip_quality_codes.split(",") if normalize_code(x)}
    try:
        previous_round_map = load_previous_round_report(args.previous_round_report, logger)
    except Exception as exc:
        logger.error("Could not safely load previous-round report: %s", exc)
        return 2

    approved_previous_statuses = {"SUCCESS", "SUCCESS_CONFIRMED_AFTER_TIMEOUT", "ALREADY_EXISTS"}

    counts: Dict[str, int] = {}
    Path(args.report).parent.mkdir(parents=True, exist_ok=True)
    with open(args.report, "w", newline="", encoding="utf-8-sig") as report_file:
        writer = csv.DictWriter(report_file, fieldnames=REPORT_FIELDS)
        writer.writeheader()
        with requests.Session() as session:
            for processed, (df_index, row) in enumerate(work.iterrows(), start=1):
                excel_row = int(df_index) + 2
                acctid = normalize_acctid(row.get("ACCT_ID"))
                previous_entry = previous_round_map.get(acctid) if acctid else None
                if not acctid:
                    rec = make_deferred_record(row, excel_row, "REVIEW_REQUIRED", "ACCT_ID is blank/invalid; previous round cannot be matched.")
                elif previous_entry is None:
                    rec = make_deferred_record(
                        row, excel_row, "DEFERRED_PREVIOUS_CYCLE_MISSING",
                        "ACCT_ID is not present in the 2026-01 report; previous-round reading cannot be confirmed. No API create attempted."
                    )
                elif str(previous_entry.get("status", "")).strip().upper() not in approved_previous_statuses:
                    previous_status = str(previous_entry.get("status", "")).strip().upper() or "BLANK_STATUS"
                    rec = make_deferred_record(
                        row, excel_row, "DEFERRED_PREVIOUS_CYCLE_NOT_SUCCESS",
                        f"2026-01 report status is {previous_status}; previous-round reading was not confirmed as successfully migrated. No API create attempted."
                    )
                else:
                    rec = process_one(session, token, row, excel_row, master_lookup, skip_codes, previous_entry,
                                      args.execute, args.log_payload, logger)
                write_report_row(writer, report_file, rec)
                counts[rec["status"]] = counts.get(rec["status"], 0) + 1
                if processed % 10 == 0 or processed == len(work):
                    logger.info("PROGRESS %d/%d | %s", processed, len(work), counts)

    try:
        report_df = pd.read_csv(args.report, dtype=str)
        skipped = report_df[report_df["status"].astype(str).str.startswith("SKIPPED")]
        skipped.to_csv(args.skipped_report, index=False)
    except Exception as exc:
        logger.warning("Could not create skipped-code report: %s", exc)

    logger.info("--- 2026-02 MIGRATION FINISHED ---")
    logger.info("Mode: %s", mode)
    logger.info("Final counts: %s", counts)
    logger.info("Report: %s | Log: %s", args.report, args.log)
    if not args.execute:
        logger.info("DRY RUN ONLY: no meter reading create request was sent. Add --execute for live migration.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
