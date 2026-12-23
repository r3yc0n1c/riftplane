from __future__ import annotations

import pytest

from parsers.discom_bill import parse_discom_bill
from validators.discom import validate_discom_bill

VALID_BILLS = [
    (
        "BESCOM",
        """Bangalore Electricity Supply Company (BESCOM)
Account ID: 1234567890
Bill Number: BES-202611-88912
Billing Period: 2026-10-01 to 2026-10-31
Due Date: 2026-11-15
Meter Number: MTR-KA-99210
Opening Reading: 14200.0
Closing Reading: 14650.0
Multiplying Factor: 1.0
Billed Units: 450.0
Energy Charge: 3150.00
Fixed Charge: 440.00
Electricity Duty: 283.50
FPPCA: 112.50
Rebate / Arrears: 0.00
Net Payable: 3986.00""",
        {
            "schema_version": "1.0",
            "discom_code": "BESCOM",
            "consumer_id": "1234567890",
            "bill_number": "BES-202611-88912",
            "billing_period_start": "2026-10-01",
            "billing_period_end": "2026-10-31",
            "due_date": "2026-11-15",
            "meter_number": "MTR-KA-99210",
            "opening_reading": "14200.0",
            "closing_reading": "14650.0",
            "multiplying_factor": "1.0",
            "billed_units": "450.0",
            "energy_charge": "3150.00",
            "fixed_charge": "440.00",
            "electricity_duty": "283.50",
            "fppca": "112.50",
            "adjustments": "0.00",
            "net_payable": "3986.00",
        },
    ),
    (
        "MSEDCL",
        """Maharashtra State Electricity Distribution Co. Ltd. (MSEDCL)
Consumer No: 123456789012
Bill Number: MSE-202611-10021
Billing Period: 2026-10-01 to 2026-10-31
Due Date: 2026-11-20
Meter Number: MTR-MH-11223
Opening Reading: 1000.0
Closing Reading: 1200.0
Multiplying Factor: 1.0
Billed Units: 200.0
Energy Charge: 1400.00
Fixed Charge: 250.00
Electricity Duty: 120.00
FAC: 80.00
Wheeling / Arrears: 150.00
Net Payable: 2000.00""",
        {
            "schema_version": "1.0",
            "discom_code": "MSEDCL",
            "consumer_id": "123456789012",
            "bill_number": "MSE-202611-10021",
            "billing_period_start": "2026-10-01",
            "billing_period_end": "2026-10-31",
            "due_date": "2026-11-20",
            "meter_number": "MTR-MH-11223",
            "opening_reading": "1000.0",
            "closing_reading": "1200.0",
            "multiplying_factor": "1.0",
            "billed_units": "200.0",
            "energy_charge": "1400.00",
            "fixed_charge": "250.00",
            "electricity_duty": "120.00",
            "fppca": "80.00",
            "adjustments": "150.00",
            "net_payable": "2000.00",
        },
    ),
    (
        "WBSEDCL",
        """West Bengal State Electricity Distribution Co. Ltd. (WBSEDCL)
Consumer ID: 987654321
Bill Number: WBS-202611-55412
Billing Period: 2026-10-01 to 2026-10-31
Due Date: 2026-11-18
Meter Number: MTR-WB-77889
Opening Reading: 500.0
Closing Reading: 650.0
Multiplying Factor: 1.0
Billed Units: 150.0
Energy Charge: 900.00
Fixed Charge: 100.00
Electricity Duty: 50.00
MVCA: 45.00
Govt Subsidy / Rebate: -50.00
Net Payable: 1045.00""",
        {
            "schema_version": "1.0",
            "discom_code": "WBSEDCL",
            "consumer_id": "987654321",
            "bill_number": "WBS-202611-55412",
            "billing_period_start": "2026-10-01",
            "billing_period_end": "2026-10-31",
            "due_date": "2026-11-18",
            "meter_number": "MTR-WB-77889",
            "opening_reading": "500.0",
            "closing_reading": "650.0",
            "multiplying_factor": "1.0",
            "billed_units": "150.0",
            "energy_charge": "900.00",
            "fixed_charge": "100.00",
            "electricity_duty": "50.00",
            "fppca": "45.00",
            "adjustments": "-50.00",
            "net_payable": "1045.00",
        },
    ),
    (
        "TATA_POWER",
        """The Tata Power Company Limited
CA No: 90012345678
Bill Number: TPW-202611-33210
Billing Period: 2026-10-01 to 2026-10-31
Due Date: 2026-11-22
Meter Number: MTR-MH-44556
Opening Reading: 2100.0
Closing Reading: 2400.0
Multiplying Factor: 1.0
Billed Units: 300.0
Energy Charge: 2100.00
Fixed Charge: 300.00
Electricity Duty: 180.00
FAC: 90.00
Regulatory Asset Charge: 130.00
Net Payable: 2800.00""",
        {
            "schema_version": "1.0",
            "discom_code": "TATA_POWER",
            "consumer_id": "90012345678",
            "bill_number": "TPW-202611-33210",
            "billing_period_start": "2026-10-01",
            "billing_period_end": "2026-10-31",
            "due_date": "2026-11-22",
            "meter_number": "MTR-MH-44556",
            "opening_reading": "2100.0",
            "closing_reading": "2400.0",
            "multiplying_factor": "1.0",
            "billed_units": "300.0",
            "energy_charge": "2100.00",
            "fixed_charge": "300.00",
            "electricity_duty": "180.00",
            "fppca": "90.00",
            "adjustments": "130.00",
            "net_payable": "2800.00",
        },
    ),
]


@pytest.mark.parametrize("code,text,expected", VALID_BILLS)
def test_valid_discom_bills_parse_and_validate(code: str, text: str, expected: dict) -> None:
    parsed = parse_discom_bill(text)
    assert parsed["discom_code"] == code
    assert parsed == expected
    assert validate_discom_bill(parsed) == []


def test_multiplying_factor_reconciliation() -> None:
    bill = dict(VALID_BILLS[0][2])
    bill["opening_reading"] = "100.0"
    bill["closing_reading"] = "145.0"
    bill["multiplying_factor"] = "10.0"
    bill["billed_units"] = "450.0"
    assert validate_discom_bill(bill) == []

    bill["billed_units"] = "448.0"
    assert validate_discom_bill(bill) == ["ERR_DISCOM_UNIT_MISMATCH"]


def test_total_mismatch_tolerance() -> None:
    bill = dict(VALID_BILLS[0][2])
    bill["net_payable"] = "3987.00"  # +1.00 within tolerance
    assert validate_discom_bill(bill) == []

    bill["net_payable"] = "3987.01"  # +1.01 exceeds tolerance
    assert validate_discom_bill(bill) == ["ERR_DISCOM_TOTAL_MISMATCH"]


def test_missing_or_malformed_consumer_id() -> None:
    bill = dict(VALID_BILLS[0][2])
    bill["consumer_id"] = ""
    assert validate_discom_bill(bill) == ["ERR_DISCOM_MISSING_CONSUMER_NO"]

    bill["consumer_id"] = "12345"  # BESCOM expects 10 digits
    assert validate_discom_bill(bill) == ["ERR_DISCOM_MISSING_CONSUMER_NO"]


def test_negative_adjustments_reconcile_cleanly() -> None:
    bill = dict(VALID_BILLS[2][2])
    bill["adjustments"] = "-125.50"
    bill["net_payable"] = "969.50"  # 900 + 100 + 50 + 45 - 125.50
    assert validate_discom_bill(bill) == []
