# Phase 3 Extraction & Validation Contract (`extraction_results.extracted_json`)

All monetary values are serialized as strings or fixed 2-decimal numbers (`Decimal` in Python math—never binary `float` for tax/tariff reconciliation).

## 1. `GST_INVOICE` Canonical JSON (`schema_version: "1.0"`)

```json
{
  "schema_version": "1.0",
  "invoice_number": "INV-2026-00421",
  "invoice_date": "2026-11-15",
  "supplier_name": "Acme Components Pvt Ltd",
  "supplier_gstin": "29ABCDE1234F1Z5",
  "buyer_name": "Rift Logistics LLP",
  "buyer_gstin": "29PQRSX5678K1Z2",
  "place_of_supply_state_code": "29",
  "line_items": [
    {
      "description": "Industrial Relay Module",
      "hsn_sac": "85364900",
      "quantity": 10,
      "unit_price": "1200.00",
      "taxable_value": "12000.00"
    }
  ],
  "taxable_value": "12000.00",
  "cgst": "1080.00",
  "sgst": "1080.00",
  "igst": "0.00",
  "cess": "0.00",
  "grand_total": "14160.00"
}
```

### GSTIN Mod-36 Check Digit Formula (Shared by `synthgen` & `validators`)

- Alphabet: `0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ` (`BASE = 36`).
- Regex: `^[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z]{1}[1-9A-Z]{1}Z[0-9A-Z]{1}$` (state code `01`–`38` or `97`).
- For 0-based index `i` in `0..13`: `val = ALPHABET.index(ch)`, `factor = 1 if i % 2 == 0 else 2`, `prod = val * factor`, `total += (prod // 36) + (prod % 36)`.
- `check_char = ALPHABET[(36 - (total % 36)) % 36]`.

### GST Violation Codes (`NEEDS_REVIEW`, NOT SLO error)

- `ERR_GST_INVALID_GSTIN`: Supplier or buyer GSTIN fails regex or Mod-36 checksum.
- `ERR_GST_TAX_MODE_MISMATCH`: Same 2-digit supplier/buyer state prefix must have `igst == 0` and `abs(cgst - sgst) <= 0.01`; different state prefix must have `cgst == 0`, `sgst == 0`, and `igst > 0`.
- `ERR_GST_TOTAL_MISMATCH`: `abs((taxable_value + cgst + sgst + igst + cess) - grand_total) > 1.00`.
- `ERR_GST_MISSING_HSN`: Empty `line_items` or any line item missing a 4, 6, or 8-digit numeric `hsn_sac`.

## 2. `DISCOM_BILL` Canonical JSON (`schema_version: "1.0"`)

Supported `discom_code` values: `BESCOM`, `MSEDCL`, `WBSEDCL`, `TATA_POWER`.

```json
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
  "net_payable": "3986.00"
}
```

### DISCOM Layout Normalization Map

| **Utility** | **Consumer Identifier Label** | **FPPCA Field Alias** | **Other Charges → adjustments** |
| --- | --- | --- | --- |
| **BESCOM** | `Account ID` (10 digits) / `RR No` | `FPPCA` / `FAC` | Rebate / Arrears / Interest |
| **MSEDCL** | `Consumer No` (12 digits) | FAC | Wheeling Charge + Rebate/Arrears |
| **WBSEDCL** | `Consumer ID` (9 digits) | MVCA | Rebate / Govt Subsidy / Arrears |
| **TATA\_POWER** | `CA No` (10–12 digits) | FAC | Wheeling + Regulatory Asset Charge |


### DISCOM Violation Codes (`NEEDS_REVIEW`, NOT SLO error)

- `ERR_DISCOM_MISSING_CONSUMER_NO`: Missing or malformed `consumer_id` for the detected DISCOM.
- `ERR_DISCOM_UNIT_MISMATCH`: `abs(((closing_reading - opening_reading) * multiplying_factor) - billed_units) > 1.0`.
- `ERR_DISCOM_TOTAL_MISMATCH`: `abs((energy_charge + fixed_charge + electricity_duty + fppca + adjustments) - net_payable) > 1.00`.
