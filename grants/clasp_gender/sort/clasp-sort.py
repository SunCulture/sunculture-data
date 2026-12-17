"""
Clasp Sort - force a submission sheet into the CLASP back-office upload format.

Usage:
    python clasp-sort.py <submission.csv> [template.csv] [-o output.csv]

The template CSV is read for:
  row 1  - machine column names (output column order)
  row 3  - field types (text_field, select, number_field, date_field, camera)
  row 2-6 - "Valid options: ..." and "Rule (remove before upload): ..." cells

Output:
  <submission> - FORMATTED.csv  header + rows that pass every rule, ready to upload
  <submission> - REJECTED.csv   cleaned rows held back because they break a rule
  <submission> - ISSUES.csv     what each held-back row is missing / getting wrong
"""

import argparse
import csv
import re
import sys
from datetime import datetime, date
from pathlib import Path

DEFAULT_TEMPLATE = "sales_data_from_backoffice_form_template (5).csv"

NULL_TOKENS = {"n/a", "na", "n.a", "none", "null", "nil", "-", "--", "#n/a", "nan"}
TRUE_TOKENS = {"true", "yes", "y", "1"}
FALSE_TOKENS = {"false", "no", "n", "0"}

COUNTRY_DIAL_CODES = {"KE": "254", "ET": "251", "NG": "234"}

# Product model names as the back office accepts them (taken from the approved
# 1045-row sample in "Products + Sample 1045"). The template lists no options
# for `model`, so the short codes field staff type in have to be mapped here.
APPROVED_MODELS = [
    "ClimateSmart Direct + RainMaker2S",
    "ClimateSmart Direct + RainMaker2C Kubwa",
    "ClimateSmart Battery2 + RainMaker2S",
    "ClimateSmart Direct2 + RainMaker2S",
    "ClimateSmart Direct2 + RainMaker2C Kubwa",
]
MODEL_ALIASES = {  # keys are lowercased with everything but a-z0-9 removed
    "csb2rm2s": "ClimateSmart Battery2 + RainMaker2S",
    "csdrm2s": "ClimateSmart Direct + RainMaker2S",
    "climatesmartdirect": "ClimateSmart Direct + RainMaker2S",
    "csdrm2ck": "ClimateSmart Direct + RainMaker2C Kubwa",
    "csdrm2ck75": "ClimateSmart Direct + RainMaker2C Kubwa",
    "csd2rm2s": "ClimateSmart Direct2 + RainMaker2S",
    "csd2rm2ck": "ClimateSmart Direct2 + RainMaker2C Kubwa",
}

DATE_FORMATS = [
    "%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S",
    "%Y/%m/%d", "%d/%m/%Y", "%d-%m-%Y", "%d.%m.%Y", "%d/%m/%Y %H:%M:%S",
    "%d/%m/%Y %H:%M", "%d %b %Y", "%d %B %Y", "%b %d, %Y", "%B %d, %Y",
]


# ---------------------------------------------------------------- template --

def load_template(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        rows = list(csv.reader(f))
    columns = [c.strip() for c in rows[0]]
    types = rows[2] if len(rows) > 2 else []

    spec = {}
    for i, col in enumerate(columns):
        s = {"type": (types[i].strip() if i < len(types) else "text_field"),
             "options": None, "required": False, "required_if": [],
             "regex": None, "max": None, "max_date_today": False, "must_equal": None}
        for row in rows[1:]:
            cell = row[i].strip() if i < len(row) else ""
            if cell.startswith("Valid options:"):
                opts = [o.strip() for o in cell[len("Valid options:"):].split(",")]
                s["options"] = [o for o in opts if o]
            elif cell.startswith("Rule (remove before upload):"):
                rule = cell.split(":", 1)[1].strip()
                if rule == "required":
                    s["required"] = True
                elif rule.startswith("required_if:"):
                    field, val = rule[len("required_if:"):].split("=", 1)
                    s["required_if"].append((field.strip(), val.strip()))
                elif rule.startswith("max:"):
                    s["max"] = int(rule[4:])
                elif rule == "max_date:today":
                    s["max_date_today"] = True
                elif rule.startswith("regex:"):
                    pattern = rule[len("regex:"):].replace("COMMA", ",")
                    if pattern in ("true", "false"):
                        s["must_equal"] = pattern
                    else:
                        s["regex"] = pattern
        spec[col] = s
    return columns, spec


# ------------------------------------------------------------ normalizers --

def is_null(v):
    return v.strip().lower() in NULL_TOKENS


def norm_bool(v):
    low = v.strip().lower()
    if low in TRUE_TOKENS:
        return "true"
    if low in FALSE_TOKENS:
        return "false"
    return v


def norm_select(v, options):
    if options == ["true", "false"]:
        return norm_bool(v)
    low = v.strip().lower()
    for o in options:
        if o.lower() == low:
            return o
    # Loose match: "Individual or SME" -> individual_or_sme, "Female" -> F
    squashed = re.sub(r"[^a-z0-9]", "", low)
    for o in options:
        if re.sub(r"[^a-z0-9]", "", o.lower()) == squashed:
            return o
    for o in options:
        if len(o) == 1 and low.startswith(o.lower()):
            return o
    return v.strip()


def norm_number(v):
    s = re.sub(r"[^\d.\-]", "", v)  # drop commas, currency, spaces
    if s in ("", "-", "."):
        return v.strip()
    try:
        n = float(s)
    except ValueError:
        return v.strip()
    return str(int(n)) if n == int(n) else str(n)


def norm_date(v):
    s = v.strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            pass
    # Spreadsheet serial number (e.g. 45900)
    if re.fullmatch(r"\d{5}(\.\d+)?", s):
        return date.fromordinal(date(1899, 12, 30).toordinal() + int(float(s))).isoformat()
    return s


def norm_phone(v, country):
    s = v.strip()
    if "e+" in s.lower():  # 2.54725E+11 from Excel
        try:
            s = str(int(float(s)))
        except ValueError:
            pass
    digits = re.sub(r"\D", "", s)
    if not digits:
        return s
    dial = COUNTRY_DIAL_CODES.get(country, "")
    if digits.startswith("00"):
        digits = digits[2:]
    elif dial and digits.startswith("0"):
        digits = dial + digits[1:]
    elif dial and len(digits) == 9 and not digits.startswith(dial):
        digits = dial + digits  # 725442708 -> 254725442708
    return "+" + digits


def norm_text(v):
    return re.sub(r"\s+", " ", v).strip()


def norm_gps(v):
    """'0.778995°N, 34.791588°E' (degree sign often garbled) -> '0.778995,34.791588'."""
    m = re.fullmatch(r"\s*(-?\d+(?:\.\d+)?)\D*?([NS])\W*(-?\d+(?:\.\d+)?)\D*?([EW])\s*", v, re.I)
    if not m:
        return norm_text(v)
    lat, ns, lon, ew = m.groups()
    lat = ("-" if ns.upper() == "S" and not lat.startswith("-") else "") + lat
    lon = ("-" if ew.upper() == "W" and not lon.startswith("-") else "") + lon
    return f"{lat},{lon}"


def norm_model(v):
    squashed = re.sub(r"[^a-z0-9]", "", v.lower())
    for m in APPROVED_MODELS:
        if re.sub(r"[^a-z0-9]", "", m.lower()) == squashed:
            return m
    return MODEL_ALIASES.get(squashed, norm_text(v))


# ------------------------------------------------------------- per row -----

def clean_row(src, columns, spec):
    out = {}
    for col in columns:
        raw = src.get(col, "") or ""
        v = "" if is_null(raw) else raw.strip()
        out[col] = v

    country = norm_select(out.get("country", ""), spec["country"]["options"] or []).upper() \
        if "country" in spec else ""

    for col in columns:
        v, s = out[col], spec[col]
        if v == "":
            continue
        if col == "model":
            v = norm_model(v)
        elif col == "gps_location":
            v = norm_gps(v)
        elif s["regex"] and "\\+" in s["regex"]:
            v = norm_phone(v, country)
        elif s["options"]:
            v = norm_select(v, s["options"])
        elif s["type"] == "number_field":
            v = norm_number(v)
        elif s["type"] == "date_field":
            v = norm_date(v)
        elif s["type"] == "camera":
            v = v.strip()
        elif s["must_equal"]:
            v = norm_bool(v)
        else:
            v = norm_text(v)
        out[col] = v

    # Conditional fields: blank them when their trigger is not met so stray
    # values like "FALSE" or "n/a" don't get uploaded.
    for col in columns:
        conds = spec[col]["required_if"]
        if conds and not any(out.get(f, "") == val for f, val in conds):
            if col.startswith("installation_location_area") or col == "customer_category_other":
                out[col] = ""
    return out


def validate_row(row, columns, spec):
    problems = []
    today = date.today().isoformat()
    for col in columns:
        v, s = row[col], spec[col]
        needed = s["required"] or any(row.get(f, "") == val for f, val in s["required_if"])
        if v == "":
            if needed:
                problems.append((col, "required but empty"))
            continue
        if col == "model" and v not in APPROVED_MODELS:
            problems.append((col, f"'{v}' is not an approved model name"))
        if s["options"] and v not in s["options"]:
            problems.append((col, f"'{v}' not in {s['options']}"))
        if s["must_equal"] and v != s["must_equal"]:
            problems.append((col, f"must be '{s['must_equal']}', got '{v}'"))
        if s["regex"] and not re.fullmatch(s["regex"].strip("^$"), v):
            problems.append((col, f"'{v}' does not match {s['regex']}"))
        if s["max"] and len(v) > s["max"]:
            problems.append((col, f"longer than {s['max']} chars"))
        if s["type"] == "number_field" and not re.fullmatch(r"-?\d+(\.\d+)?", v):
            problems.append((col, f"'{v}' is not a number"))
        if s["type"] == "date_field":
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", v):
                problems.append((col, f"'{v}' is not a YYYY-MM-DD date"))
            elif s["max_date_today"] and v > today:
                problems.append((col, f"{v} is in the future"))
    return problems


# ------------------------------------------------------------------ input --

def xlsx_cell(v):
    """Turn an Excel cell value into the text a CSV export would hold."""
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%d")
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, float) and v.is_integer():
        return str(int(v))  # 254721251630.0 -> 254721251630
    return str(v)


def read_submission(path):
    """Return (header, rows) from a .csv or .xlsx/.xlsm submission (first sheet)."""
    if Path(path).suffix.lower() in (".xlsx", ".xlsm"):
        import openpyxl
        ws = openpyxl.load_workbook(path, read_only=True, data_only=True).worksheets[0]
        rows = [[xlsx_cell(v) for v in r] for r in ws.iter_rows(values_only=True)]
        return [h.strip() for h in rows[0]], rows[1:]
    with open(path, encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        return header, list(reader)


# ------------------------------------------------------------------ main ---

def main():
    here = Path(__file__).resolve().parent
    ap = argparse.ArgumentParser(description="Force a submission CSV into the CLASP upload format.")
    ap.add_argument("submission")
    ap.add_argument("template", nargs="?", default=str(here / DEFAULT_TEMPLATE))
    ap.add_argument("-o", "--output")
    ap.add_argument("--keep-invalid", action="store_true",
                    help="keep rows that break a rule in the upload file instead of moving them to REJECTED")
    ap.add_argument("--optional", action="append", default=[], metavar="COLUMN",
                    help="let this column be blank even if the template requires it (repeatable), "
                         "e.g. --optional customer_photo")
    args = ap.parse_args()

    columns, spec = load_template(args.template)
    for col in args.optional:
        if col not in spec:
            ap.error(f"--optional: '{col}' is not a template column")
        spec[col]["required"] = False
        spec[col]["required_if"] = []

    header, data = read_submission(args.submission)
    data = [r for r in data if any(c.strip() for c in r)]

    # Match submission headers to template columns (case/space-insensitive)
    key = lambda h: re.sub(r"[^a-z0-9]", "", h.lower())
    template_by_key = {key(c): c for c in columns}
    src_map = {}
    for i, h in enumerate(header):
        col = template_by_key.get(key(h))
        if col and col not in src_map:
            src_map[col] = i
    missing = [c for c in columns if c not in src_map]
    extra = [h for h in header if key(h) not in template_by_key]
    # Skip template helper rows if someone left them in the submission
    data = [r for r in data if not any(
        c.startswith(("Rule (remove before upload)", "Valid options:")) or c in ("text_field", "select")
        for c in r)]

    cleaned, rejected, issues = [], [], []
    for n, r in enumerate(data, start=2):
        src = {c: (r[i] if i < len(r) else "") for c, i in src_map.items()}
        row = clean_row(src, columns, spec)
        who = f"{row.get('customer_firstname', '')} {row.get('customer_surname', '')}".strip()
        problems = validate_row(row, columns, spec)
        for col, msg in problems:
            issues.append({"sheet_row": n, "customer": who,
                           "account_external_id": row.get("account_external_id", ""),
                           "column": col, "problem": msg})
        # The importer fails the whole file on any bad row, so keep bad rows out
        (rejected if problems and not args.keep_invalid else cleaned).append(row)

    sub = Path(args.submission)
    out_path = Path(args.output) if args.output else sub.with_name(f"{sub.stem} - FORMATTED.csv")
    base = out_path.stem.replace(" - FORMATTED", "")
    issues_path = out_path.with_name(base + " - ISSUES.csv")
    rejected_path = out_path.with_name(base + " - REJECTED.csv")

    with open(out_path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=columns)
        w.writeheader()
        w.writerows(cleaned)

    if rejected:
        with open(rejected_path, "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=columns)
            w.writeheader()
            w.writerows(rejected)
    elif rejected_path.exists():
        rejected_path.unlink()

    if issues:
        with open(issues_path, "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["sheet_row", "customer", "account_external_id", "column", "problem"])
            w.writeheader()
            w.writerows(issues)
    elif issues_path.exists():
        issues_path.unlink()

    print(f"Rows to upload : {len(cleaned)}  -> {out_path}")
    if rejected:
        print(f"Rows held back : {len(rejected)}  -> {rejected_path}")
    if missing:
        print(f"Columns missing from submission (left blank): {', '.join(missing)}")
    if extra:
        print(f"Columns dropped (not in template): {', '.join(extra)}")
    if issues:
        by_col = {}
        for i in issues:
            by_col[i["column"]] = by_col.get(i["column"], 0) + 1
        print(f"Rule problems  : {len(issues)} (see {issues_path})")
        for col, cnt in sorted(by_col.items(), key=lambda x: -x[1]):
            print(f"   {col}: {cnt}")
    else:
        print("Rule problems  : none - ready to upload")
    return 0


if __name__ == "__main__":
    sys.exit(main())
