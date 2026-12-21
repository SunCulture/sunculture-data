"""Reshape a TotalEnergies Transaction Report CSV into the standard column layout.

Usage:
    python total.py [path\\to\\Transaction_Report.csv]

The output .xlsx is written to Results/<MON YYYY>/ next to this script (the
month folder is created when needed), named after the date range,
e.g. "Results/OCT 2026/01-10-26 ＜＞ 17-10-26 Fuel Transactions.xlsx".
"""

import csv
import sys
from datetime import date, datetime
from pathlib import Path

from openpyxl import Workbook
from openpyxl.styles import Font

DEFAULT_INPUT = None  # pass the TotalEnergies Transaction_Report_*.csv path on the command line
OUTPUT_DIR = Path(__file__).resolve().parent / "Results"

# Output column -> source CSV column. A None source means the report has no
# such field; the value from CONSTANTS is used instead (blank if absent there).
COLUMNS = {
    "Customer num.": "Customer Number",
    "Customer": "Customer Name",
    "Date": "Transaction Date",
    "Hour": "Transaction Time",
    "Driver code": "Driver Number",
    "Registration num.": "Registration Plate",
    "Card type": None,
    "Card num.": "Payment Method Number",
    "Card name": "Payment Method Holder Name",
    "Receipt num.": "Ticket Number",
    "Past mileage": "Previous Mileage",
    "Current mileage": "Current Mileage",
    "Operation type": "Transaction Name",
    "Product code": None,
    "Product": "Product Name",
    "Unit price": "Unit Price",
    "Quantity": "Volume",
    "Amount": "Amount",
    "Currency num.": None,
    "Currency": None,
    "Balance": "Balance After",
    "Station num.": "Station Number",
    "Place": "Station Name",
    "Invoice date": None,
    "Invoice num.": None,
}

STATUS_COLUMN = "Transaction Status"
KEEP_STATUS = "Payment Reconciled"
CANCELLED_STATUS = "Timeout Auto Cancel"

CONSTANTS = {
    "Currency num.": 404,  # ISO 4217 code for KES
    "Currency": "KES",
}

# Kept as text so Excel doesn't drop leading zeros or round long numbers.
TEXT_COLUMNS = {"Driver code", "Card num.", "Registration num."}
INT_COLUMNS = {"Customer num.", "Receipt num.", "Past mileage", "Current mileage", "Station num."}
FLOAT_COLUMNS = {"Unit price", "Quantity", "Amount", "Balance"}


def clean(value):
    """Strip whitespace and Excel's ="..." text wrapper used for card numbers."""
    value = (value or "").strip()
    if value.startswith('="') and value.endswith('"'):
        value = value[2:-1]
    return value.strip()


def convert(column, value):
    if value == "" or column in TEXT_COLUMNS:
        return value
    try:
        if column in INT_COLUMNS:
            return int(value)
        if column in FLOAT_COLUMNS:
            return float(value.replace(",", ""))
        if column == "Date":
            return datetime.strptime(value, "%d/%m/%Y").date()
    except ValueError:
        pass
    return value


def amount(record):
    try:
        return round(float(clean(record["Amount"]).replace(",", "")), 2)
    except ValueError:
        return None


def filter_reconciled(records):
    """Keep only Payment Reconciled rows, minus the sales a timeout cancelled.

    A "Timeout Auto Cancel" row reverses an earlier sale on the same card, but
    that sale is still marked Payment Reconciled. Each cancel is paired with
    the closest earlier reconciled sale on the same card for the same amount,
    and both are dropped.
    """
    voided = set()
    for i, rec in enumerate(records):
        if clean(rec[STATUS_COLUMN]) != CANCELLED_STATUS:
            continue
        card, target = clean(rec["Payment Method Number"]), amount(rec)
        match = next(
            (j for j in range(i - 1, -1, -1)
             if j not in voided
             and clean(records[j][STATUS_COLUMN]) == KEEP_STATUS
             and clean(records[j]["Payment Method Number"]) == card
             and target is not None and amount(records[j]) == -target),
            None,
        )
        if match is None:
            print(f"  Warning: no matching sale found for cancelled receipt "
                  f"{clean(rec['Ticket Number'])} ({card}, {target})")
        else:
            voided.add(match)
            print(f"  Dropped receipt {clean(records[match]['Ticket Number'])} "
                  f"({clean(records[match]['Registration Plate'])}, {amount(records[match]):,.2f}) "
                  f"- voided by cancel {clean(rec['Ticket Number'])}")

    kept = [r for j, r in enumerate(records)
            if j not in voided and clean(r[STATUS_COLUMN]) == KEEP_STATUS]
    return kept, len(records) - len(kept)


def detect_encoding(path):
    """The portal exports UTF-8, but a report re-saved from Excel is UTF-16."""
    with open(path, "rb") as f:
        head = f.read(4)
    if head.startswith((b"\xff\xfe", b"\xfe\xff")):
        return "utf-16"
    return "utf-8-sig"


def read_rows(path):
    with open(path, newline="", encoding=detect_encoding(path)) as f:
        header = f.readline()
        f.seek(0)
        # Excel's "Unicode Text" export is tab-separated rather than comma-separated.
        delimiter = "\t" if header.count("\t") > header.count(",") else ","
        reader = csv.DictReader(f, delimiter=delimiter)
        required = [src for src in COLUMNS.values() if src] + [STATUS_COLUMN]
        missing = [src for src in required if src not in reader.fieldnames]
        if missing:
            sys.exit(f"Input is missing expected columns: {', '.join(missing)}")
        records = list(reader)

    # Sort chronologically so each cancel is matched against the sales before it.
    records.sort(key=lambda r: (
        datetime.strptime(clean(r["Transaction Date"]), "%d/%m/%Y"),
        clean(r["Transaction Time"]),
    ))
    records, dropped = filter_reconciled(records)
    print(f"Excluded {dropped} rows (timeout cancels and the sales they voided)")

    for record in records:
        row = []
        for out_col, src_col in COLUMNS.items():
            value = clean(record[src_col]) if src_col else CONSTANTS.get(out_col, "")
            row.append(convert(out_col, value) if isinstance(value, str) else value)
        yield row


def main():
    # The output name uses non-ASCII characters the default Windows console can't encode.
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if len(sys.argv) < 2 and DEFAULT_INPUT is None:
        sys.exit("Usage: python total.py <Transaction_Report.csv>")
    input_path = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_INPUT
    if not input_path.exists():
        sys.exit(f"Input file not found: {input_path}")

    wb = Workbook()
    ws = wb.active
    ws.title = "Transactions"
    headers = list(COLUMNS)
    ws.append(headers)
    for cell in ws[1]:
        cell.font = Font(bold=True)

    date_idx = headers.index("Date")
    dates = []
    count = 0
    for row in read_rows(input_path):
        ws.append(row)
        if isinstance(row[date_idx], date):
            dates.append(row[date_idx])
        count += 1
    if not dates:
        sys.exit("No dated transactions left to write")

    for idx, header in enumerate(headers, start=1):
        letter = ws.cell(row=1, column=idx).column_letter
        if header == "Date":
            for cell in ws[letter][1:]:
                cell.number_format = "DD/MM/YYYY"
        elif header in FLOAT_COLUMNS:
            for cell in ws[letter][1:]:
                cell.number_format = "#,##0.00"
        width = max(len(str(c.value or "")) for c in ws[letter])
        ws.column_dimensions[letter].width = min(max(width, 10) + 2, 40)
    ws.freeze_panes = "A2"

    # Windows forbids "<" and ">" in file names, so use their full-width look-alikes.
    start, end = min(dates).strftime("%d-%m-%y"), max(dates).strftime("%d-%m-%y")
    # One folder per month, named like the existing "OCT 2026", keyed on the report's start date.
    month_dir = OUTPUT_DIR / min(dates).strftime("%b %Y").upper()
    month_dir.mkdir(parents=True, exist_ok=True)
    output_path = month_dir / f"{start} ＜＞ {end} Fuel Transactions.xlsx"
    wb.save(output_path)
    print(f"Wrote {count} rows to {output_path}")


if __name__ == "__main__":
    main()

#python total.py