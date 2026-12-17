"""
Prospect Data Master Formatter
================================
Formats input Excel/CSV files for all 4 Prospect tables:
  - installations
  - payments_ts
  - customers
  - agents

Usage:
    1. Set the file paths in the CONFIG section at the bottom
    2. Run: py prospect_master_1.py
    3. Output CSVs will be saved in the same folder as this script

NOTE ON INTEGER COLUMNS
-----------------------
Prospect rejects integer fields that arrive with a decimal point (e.g. "24.0").
This happens because pandas reads any column containing blanks as a float, which
tacks a ".0" onto every value. Two safeguards now prevent that:
  1. Column headers are stripped + canonicalised on load, so a trailing space or
     different casing can no longer cause a column to be silently skipped.
  2. format_integers() casts to pandas' nullable Int64 dtype, which writes a clean
     integer ("24") and never a float ("24.0").
"""

# python prospect_master_1.py
import pandas as pd
import numpy as np
import os
import re
import sys
from datetime import datetime
# Credentials come from the environment or a .env file (see grants/README.md); never put them in this file.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

DATE_SUFFIX = datetime.now().strftime("%Y-%m-%d")

# ── Double-dipping check ─────────────────────────────────────────────────────
# These installations are submitted to BGFA, so no device or account in them
# may also be claimed under another RBF programme (UECCC, GreenMax, ...).
#  1. The double-dipped verdict file is the decision already made per device:
#     'REMOVE FROM BGFA' rows are always dropped; 'LEAVE ON BGFA' rows are kept
#     even though the device is also in UECCC.
#  2. Everything else is checked against the accounts already claimed under an
#     RBF programme (the table rbf.py loads). A match in UECCC (CONFLICT_PROGRAMS)
#     is a double dip and is dropped if REMOVE_CONFLICTS is True; matches in
#     other programmes are ignored. A match in BGFA
#     itself is fine, unless the serial sits under a different account id (or
#     the account under a different serial) - that device would be claimed on
#     BGFA twice, so it is dropped if REMOVE_BGFA_CONTRADICTIONS is True.
# ClickHouse connection comes from SC_CH_DB_HOST / SC_CH_DB_USER / SC_CH_DB_PASSWORD
# (environment or .env). A CLICKHOUSE_PASS environment variable, if set, still wins.
RBF_CHECK_ENABLED = True
VERDICT_FILE      = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                 "Doube dipped verdict.xlsx")
VERDICT_REMOVE    = "remove from bgfa"     # start of the 'Action Taken' text
VERDICT_KEEP      = "leave on bgfa"
SUBMISSION_PROGRAM = "bgfa"   # matched case-insensitively within the programme name
# Programmes a BGFA device must not also be claimed under. Matches in any other
# programme (GreenMax, ...) are ignored.
CONFLICT_PROGRAMS  = ("uecc",)
CLICKHOUSE_HOST   = os.environ.get("SC_CH_DB_HOST", "")
CLICKHOUSE_PORT   = int(os.environ.get("SC_CH_DB_PORT", "8443"))
CLICKHOUSE_USER   = os.environ.get("SC_CH_DB_USER", "")
CLICKHOUSE_PASS   = os.environ.get("SC_CH_DB_PASSWORD", "")
CLICKHOUSE_DB     = "manual_data_dump"
RBF_TABLE         = "accounts_under_rbf"
# True = drop rows double-dipped in another programme; False = report only.
REMOVE_CONFLICTS  = True
# True = drop rows whose device/account is already on BGFA under a different
# account/device; False = keep them and flag them in the report.
REMOVE_BGFA_CONTRADICTIONS = True

# Product (model) names to rewrite in installations. Keys are matched ignoring
# case and spaces, so "Surface Pump + Refurb" and "surface pump+refurb" both match.
MODEL_RENAMES = {
    "Surface Pump+Refurb": "CSD + Surface Pump Refurb",
}


def log(msg, level="INFO"):
    icon = {"INFO": "ℹ️ ", "OK": "OKAY", "WARN": "WARNING ", "ERR": "ERROR"}.get(level, "  ")
    print(f"{icon}  {msg}")

def load_file(path):
    """Load Excel or CSV file into a DataFrame, stripping whitespace from headers."""
    if not os.path.exists(path):
        log(f"File not found: {path}", "ERR")
        return None
    ext = os.path.splitext(path)[1].lower()
    try:
        if ext in [".xlsx", ".xls"]:
            df = pd.read_excel(path)
        elif ext == ".csv":
            df = pd.read_csv(path)
        else:
            log(f"Unsupported file type: {ext}", "ERR")
            return None
        # Strip stray whitespace from every header so exact-name matching works
        df.columns = [str(c).strip() for c in df.columns]
        log(f"Loaded '{os.path.basename(path)}' — {len(df)} rows, {len(df.columns)} columns", "OK")
        df = drop_junk_rows(df)
        if df.empty:
            # e.g. a Power BI export saved before the data came through: no
            # output is written, so an empty CSV can't be forwarded by mistake
            log(f"'{os.path.basename(path)}' has no data rows — table skipped, no output written", "ERR")
            return None
        return df
    except Exception as e:
        log(f"Could not load '{path}': {e}", "ERR")
        return None

def drop_junk_rows(df):
    """Drop fully empty rows and the report export's 'Applied filters:' footer.

    The original index is kept, so idx + 2 still gives the Excel row number.
    """
    empty = df.isna().all(axis=1)
    footer = df.apply(lambda r: any(str(v).strip().lower().startswith("applied filters")
                                    for v in r if isinstance(v, str)), axis=1)
    junk = empty | footer
    if junk.any():
        df = df[~junk]
        log(f"Dropped {int(empty.sum())} empty row(s) and {int((footer & ~empty).sum())} "
            f"export footer row(s) — {len(df)} rows remain", "OK")
    return df

def normalise_gender(df, table_name):
    """Map gender text onto Prospect's M / F / O; 'Unknown' and other text become O."""
    if "gender" not in df.columns:
        return df
    gender_map = {"m": "M", "male": "M", "f": "F", "female": "F"}
    before = df["gender"].copy()
    df["gender"] = df["gender"].map(
        lambda v: v if pd.isna(v) else gender_map.get(str(v).strip().lower(), "O"))
    changed = int((before.fillna("") != df["gender"].fillna("")).sum())
    if changed:
        log(f"[{table_name}] 'gender' — {changed} row(s) mapped to M/F/O "
            f"(unrecognised values such as 'Unknown' → 'O')", "OK")
    return df

def canonicalize_columns(df, canonical_names, table_name):
    """Rename columns to their canonical names, matching case- and whitespace-insensitively.

    This fixes headers like 'Payment_Plan_Installment_Period_Days ' or
    'payment_plan_installment_period_days ' that would otherwise be skipped by exact-name
    matching in the formatters and left in the wrong (float) format.
    """
    lookup = {str(c).strip().lower(): c for c in df.columns}
    rename_map = {}
    for canon in canonical_names:
        key = canon.strip().lower()
        actual = lookup.get(key)
        if actual is not None and actual != canon:
            rename_map[actual] = canon
    if rename_map:
        df = df.rename(columns=rename_map)
        for old, new in rename_map.items():
            log(f"[{table_name}] Column '{old}' → '{new}' (header normalised)", "OK")
    return df

def clean_string_columns(df):
    """Strip whitespace from all string/object columns."""
    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].astype(str).str.strip()
        df[col] = df[col].replace({"nan": np.nan, "None": np.nan, "": np.nan})
    return df

def format_dates(df, cols, fmt="%Y-%m-%d"):
    """Convert date columns to YYYY-MM-DD string format."""
    for col in cols:
        if col in df.columns:
            try:
                df[col] = pd.to_datetime(df[col], errors="coerce").dt.strftime(fmt)
            except Exception as e:
                log(f"Date conversion failed for '{col}': {e}", "WARN")
    return df

def format_datetimes(df, cols):
    """Convert datetime columns to ISO 8601 format."""
    return format_dates(df, cols, fmt="%Y-%m-%dT%H:%M:%S")

def format_floats(df, cols):
    """Convert columns to float, stripping commas first."""
    for col in cols:
        if col in df.columns:
            df[col] = (
                df[col].astype(str)
                .str.replace(",", "", regex=False)
                .pipe(pd.to_numeric, errors="coerce")
            )
    return df

def format_integers(df, cols):
    """Convert columns to nullable integer.

    Casting to Int64Dtype guarantees a clean integer in the CSV ("24"), never a
    float ("24.0") — which is exactly what Prospect requires for integer fields
    such as payment_plan_installment_period_days. Commas and any trailing ".0"
    are stripped defensively before the numeric conversion.
    """
    for col in cols:
        if col in df.columns:
            df[col] = (
                df[col].astype(str)
                .str.replace(",", "", regex=False)
                .str.replace(r"\.0+$", "", regex=True)
                .pipe(pd.to_numeric, errors="coerce")
                .astype(pd.Int64Dtype())
            )
    return df

def format_booleans(df, cols):
    """Normalise boolean columns to lowercase true/false strings."""
    bool_map = {
        1: "true", 0: "false",
        "1": "true", "0": "false",
        "yes": "true", "no": "false",
        "true": "true", "false": "false",
        "True": "true", "False": "false",
        True: "true", False: "false",
    }
    for col in cols:
        if col in df.columns:
            df[col] = df[col].map(bool_map)
    return df

def validate_enums(df, enum_map, table_name):
    """Warn about values outside allowed enum lists."""
    for col, allowed in enum_map.items():
        if col not in df.columns:
            continue
        bad = df[~df[col].isna() & ~df[col].isin(allowed)][col].unique()
        if len(bad) > 0:
            log(f"[{table_name}] Invalid values in '{col}': {list(bad)}", "WARN")

def coerce_enum_default(df, col, allowed, default, table_name):
    """Force an enum column into its allowed set.

    Any value that isn't in `allowed` (after lowercasing/trimming) — including blanks
    and unrecognised text — is replaced with `default`. Used so provider_category never
    fails ingestion: anything that isn't a recognised category becomes 'mobile money'.
    """
    if col not in df.columns:
        df[col] = default
        log(f"[{table_name}] '{col}' not found — created and set to '{default}' for all rows", "OK")
        return df

    allowed_lookup = {a.strip().lower(): a for a in allowed}

    def _map(v):
        if pd.isna(v):
            return default
        key = str(v).strip().lower()
        return allowed_lookup.get(key, default)

    before = df[col].copy()
    df[col] = df[col].map(_map)
    changed = int((before.astype(str).str.strip().str.lower()
                   != df[col].astype(str).str.strip().str.lower()).sum())
    if changed > 0:
        log(f"[{table_name}] '{col}' — {changed} row(s) not in allowed list set to '{default}'", "OK")
    else:
        log(f"[{table_name}] '{col}' — all values already valid", "OK")
    return df

def validate_required(df, required_cols, table_name):
    """Check mandatory fields for nulls."""
    for col in required_cols:
        if col not in df.columns:
            log(f"[{table_name}] Required column '{col}' is MISSING from file", "ERR")
        else:
            missing = df[col].isna().sum()
            if missing > 0:
                log(f"[{table_name}] '{col}' has {missing} blank rows — these will fail upload", "ERR")
            else:
                log(f"[{table_name}] '{col}' — OK, no blanks", "OK")

def rename_models(df, table_name):
    """Rewrite product names in the 'model' column per MODEL_RENAMES."""
    if "model" not in df.columns:
        return df
    norm = lambda v: re.sub(r"\s+", "", str(v)).lower()
    lookup = {norm(old): new for old, new in MODEL_RENAMES.items()}
    keys = df["model"].map(lambda v: "" if pd.isna(v) else norm(v))
    hits = keys.isin(lookup.keys())
    if hits.any():
        df.loc[hits, "model"] = keys[hits].map(lookup)
        log(f"[{table_name}] 'model' — {int(hits.sum())} row(s) renamed "
            f"({', '.join(f'{o} → {n}' for o, n in MODEL_RENAMES.items())})", "OK")
    return df

def save_output(df, output_dir, filename):
    """Save DataFrame to CSV in output directory."""
    os.makedirs(output_dir, exist_ok=True)
    out_path = os.path.join(output_dir, filename)
    df.to_csv(out_path, index=False)
    log(f"Saved → {out_path}", "OK")
    return out_path


def id_key(value):
    """Comparison key for an account id / serial number.

    Excel hands numeric ids back as floats (869531078392069.0), so the trailing
    '.0' is dropped; case and surrounding whitespace are ignored.
    """
    if value is None or pd.isna(value):
        return ""
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    text = re.sub(r"\.0+$", "", str(value).strip()).upper()
    return "" if text.lower() in ("", "nan", "none", "n/a", "#n/a", "-") else text

def format_ids(df, cols):
    """Write id columns as plain text: 83238 rather than the 83238.0 Excel floats give."""
    for col in cols:
        if col in df.columns:
            df[col] = df[col].map(
                lambda v: v if pd.isna(v) else
                str(int(v)) if isinstance(v, float) and v.is_integer() else
                re.sub(r"\.0+$", "", str(v).strip()))
    return df

def fetch_rbf_accounts():
    """Load accountId / amtDeviceId / program from ClickHouse, or None if unavailable."""
    password = os.environ.get("CLICKHOUSE_PASS", CLICKHOUSE_PASS)
    if not password:
        log("[installations] CLICKHOUSE_PASS is not set — RBF duplicate check skipped", "WARN")
        return None
    try:
        import clickhouse_connect
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST, port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER, password=password,
            database=CLICKHOUSE_DB, secure=True,
            connect_timeout=60, send_receive_timeout=300,
        )
        rbf = client.query_df(
            f"SELECT accountId, amtDeviceId, program, programStatus "
            f"FROM {CLICKHOUSE_DB}.`{RBF_TABLE}`"
        )
    except Exception as e:
        log(f"[installations] Could not read {RBF_TABLE} from ClickHouse: {e} — RBF check skipped", "WARN")
        return None
    log(f"[installations] Loaded {len(rbf)} RBF accounts from {RBF_TABLE}", "OK")
    return rbf

def load_verdict():
    """Serial key -> 'Action Taken' text (lowercased) from the double-dipped verdict file."""
    if not os.path.exists(VERDICT_FILE):
        log(f"[installations] Verdict file not found: {VERDICT_FILE} — verdict check skipped", "WARN")
        return {}
    v = pd.read_excel(VERDICT_FILE)
    v.columns = [str(c).strip() for c in v.columns]
    verdict = {}
    for _, r in v.iterrows():
        key = id_key(r.get("device_serial_number"))
        if key:
            verdict[key] = str(r.get("Action Taken", "")).strip().lower()
    log(f"[installations] Loaded {len(verdict)} double-dipped verdicts", "OK")
    return verdict

def link_to_installations(df, key_col, wanted_ids, table_name, merge_duplicates=False):
    """VLOOKUP-style: keep one row per id the installations refer to, in installation order.

    wanted_ids are the ids taken from the installations (customer_external_id or
    seller_agent_external_id). Rows for any other id are dropped. A repeated id
    is collapsed to one row - with merge_duplicates the first non-blank value
    per column is kept, otherwise simply the first row.
    """
    if wanted_ids is None:
        return df
    if key_col not in df.columns:
        log(f"[{table_name}] '{key_col}' missing — cannot link to installations", "ERR")
        return df

    keys = df[key_col].map(id_key)
    dupes = int(keys[keys != ""].duplicated().sum())
    df = df.assign(_key=keys)
    if merge_duplicates:
        df = df.groupby("_key", sort=False).first()
    else:
        df = df.drop_duplicates("_key").set_index("_key")

    order = list(dict.fromkeys(k for k in wanted_ids if k))  # unique, installation order
    missing = [k for k in order if k not in df.index]
    found = [k for k in order if k in df.index]
    linked = df.loc[found].reset_index(drop=True)

    log(f"[{table_name}] Linked to installations — {len(linked)} of {len(order)} id(s) found "
        f"({len(keys)} rows in file, {dupes} duplicate id row(s) collapsed)", "OK")
    if missing:
        log(f"[{table_name}] {len(missing)} id(s) used in installations are NOT in this file: "
            f"{', '.join(missing[:20])}{' …' if len(missing) > 20 else ''}", "ERR")
    return linked

def check_double_dipping(df, output_dir):
    """Drop / flag installations that would double-dip across RBF programmes.

    See the 'Double-dipping check' notes at the top of the file for the rules.
    Writes a report CSV of every finding and returns the frame with the
    removed rows dropped.
    """
    verdict = load_verdict()
    rbf = fetch_rbf_accounts()

    # serial -> [(program, status, account)] and account -> [(program, status, serial)]
    by_serial, by_account = {}, {}
    if rbf is not None:
        for _, r in rbf.iterrows():
            serial, account = id_key(r["amtDeviceId"]), id_key(r["accountId"])
            if serial:
                by_serial.setdefault(serial, []).append((r["program"], r["programStatus"], account))
            if account:
                by_account.setdefault(account, []).append((r["program"], r["programStatus"], serial))

    findings, drop_idx = [], set()

    def add(idx, row, check, matched_on, program, detail, outcome):
        id_name = "serial number" if matched_on == "serial_number" else "account id"
        if check == "verdict":
            reason = (f"Double-dipped verdict sheet says {detail}: device is also "
                      f"claimed under {program}")
        elif SUBMISSION_PROGRAM in str(program).lower():
            reason = f"{id_name.capitalize()} {detail} - device would be claimed on BGFA twice"
        else:
            reason = f"{id_name.capitalize()} already claimed under {program} (double dipping)"
            if outcome == "kept - verdict":
                reason += " - kept because the verdict sheet says LEAVE ON BGFA"
        findings.append({
            "source_row": idx + 2,  # Excel row number (header is row 1)
            "account_external_id": id_key(row.get("account_external_id")),
            "customer_external_id": id_key(row.get("customer_external_id")),
            "serial_number": id_key(row.get("serial_number")),
            "program": program, "outcome": outcome, "reason": reason,
        })

    for idx, row in df.iterrows():
        serial = id_key(row.get("serial_number"))
        account = id_key(row.get("account_external_id"))

        # 1. Decision already taken in the verdict file
        action = verdict.get(serial, "") if serial else ""
        if action.startswith(VERDICT_REMOVE):
            drop_idx.add(idx)
            add(idx, row, "verdict", "serial_number", "UECCC", action.upper(), "removed")
            continue
        keep_on_bgfa = action.startswith(VERDICT_KEEP)

        # 2. Against what is already claimed under RBF programmes
        hits = [("serial_number", p, s, other) for p, s, other in by_serial.get(serial, [])] if serial else []
        hits += [("account_external_id", p, s, other) for p, s, other in by_account.get(account, [])] if account else []
        for matched_on, program, status, other in hits:
            if SUBMISSION_PROGRAM in str(program).lower():
                mine = account if matched_on == "serial_number" else serial
                if other and mine and other != mine:
                    other_name = "account" if matched_on == "serial_number" else "serial"
                    detail = f"already on BGFA under {other_name} {other}"
                    if REMOVE_BGFA_CONTRADICTIONS:
                        drop_idx.add(idx)
                        add(idx, row, "rbf", matched_on, program, detail, "removed")
                    else:
                        add(idx, row, "rbf", matched_on, program, detail, "kept - CHECK CONTRADICTION")
                continue
            # Only the programmes in CONFLICT_PROGRAMS count as double dipping;
            # a device also listed under any other programme is left alone.
            if not any(c in str(program).lower() for c in CONFLICT_PROGRAMS):
                continue
            if keep_on_bgfa:
                add(idx, row, "rbf", matched_on, program,
                    f"{status}; verdict: LEAVE ON BGFA", "kept - verdict")
            elif REMOVE_CONFLICTS:
                drop_idx.add(idx)
                add(idx, row, "rbf", matched_on, program, status, "removed")
            else:
                add(idx, row, "rbf", matched_on, program, status, "kept - DOUBLE DIP")

    if not findings:
        log("[installations] Double-dipping check — no conflicts with the verdict file or other RBF programmes", "OK")
        # still written, so every run's folder carries its verdict - here, an empty one
        save_output(pd.DataFrame(columns=["source_row", "account_external_id", "customer_external_id",
                                          "serial_number", "outcome", "programs", "reason"]),
                    output_dir, f"removed_installations_double_dipping_{DATE_SUFFIX}.csv")
        return df

    report = pd.DataFrame(findings)
    for (program, outcome), grp in report.groupby(["program", "outcome"]):
        level = "OK" if outcome in ("removed", "kept - verdict") else "ERR"
        log(f"[installations] {grp['source_row'].nunique()} row(s) {outcome} — match in '{program}'", level)

    # One line per installation, all of its reasons together; removed rows first.
    id_cols = ["source_row", "account_external_id", "customer_external_id", "serial_number"]
    summary = (report.groupby(id_cols + ["outcome"], sort=False)
                     .agg(programs=("program", lambda s: ", ".join(dict.fromkeys(map(str, s)))),
                          reason=("reason", lambda s: "; ".join(dict.fromkeys(s))))
                     .reset_index())
    summary = summary.sort_values(["outcome", "source_row"],
                                  key=lambda s: s.ne("removed") if s.name == "outcome" else s)
    save_output(summary, output_dir, f"removed_installations_double_dipping_{DATE_SUFFIX}.csv")

    if drop_idx:
        df = df.drop(index=sorted(drop_idx))
        log(f"[installations] {len(drop_idx)} row(s) removed from the installations output "
            f"to avoid double dipping", "OK")
    return df


def process_installations(path, output_dir):
    print("\n" + "="*50)
    print("INSTALLATIONS")
    print("="*50)

    df = load_file(path)
    if df is None:
        return

    required = ["manufacturer", "customer_external_id", "serial_number"]

    date_cols = [
        "installation_date", "purchase_date", "paid_off_date",
        "write_off_date", "repossession_date"
    ]
    datetime_cols = ["updated_at", "created_at"]

    float_cols = [
        "latitude", "longitude", "latitude_autogen", "longitude_autogen",
        "battery_capacity_wh", "pv_power_w", "rated_power_w",
        "payment_plan_cash_price",
        "payment_plan_amount_down_payment", "payment_plan_amount_financed_total",
        "payment_plan_amount_financed_interest", "payment_plan_amount_financed_principal"
    ]

    int_cols = [
        "payment_plan_days_financed", "payment_plan_number_of_installments",
        "payment_plan_installment_period_days", "payment_plan_days_down_payment",
        "payment_plan_installment_amount",
        "organization_id", "import_id", "source_id",
        "last_import_id", "last_source_id"
    ]

    bool_cols = ["is_test"]

    enums = {
        "payment_plan_category":  ["paygo", "upfront", "arrears", "subscription", "other"],
        "usage_category":         ["household", "institutional", "commercial", "productive_use"],
        "location_category":      ["customer_residence", "installation", "sale",
                                   "nearest_fixed_point_of_sale", "other"],
        "device_category":        ["solar_home_system", "water_pump", "meter", "grid",
                                   "inverter", "lantern", "refrigerator", "water_heater",
                                   "EPC", "electric_stove", "non_electric_cooking",
                                   "milling", "other_production_use"]
    }

    # 'Tiers' is an internal column from the export, not part of the Prospect bucket.
    tier_cols = [c for c in df.columns if c.strip().lower() in ("tier", "tiers")]
    if tier_cols:
        df = df.drop(columns=tier_cols)
        log(f"[installations] Dropped column(s) {tier_cols}", "OK")

    known = (required + date_cols + datetime_cols + float_cols
             + int_cols + bool_cols + list(enums.keys()) + ["repossession_category"])
    df = canonicalize_columns(df, known, "installations")

    df = clean_string_columns(df)
    df = rename_models(df, "installations")

    validate_required(df, required, "installations")
    df = format_dates(df, date_cols)
    df = format_datetimes(df, datetime_cols)
    df = format_floats(df, float_cols)
    df = format_integers(df, int_cols)
    df = format_booleans(df, bool_cols)
    df = format_ids(df, ["account_external_id", "customer_external_id", "seller_agent_external_id",
                         "parent_customer_external_id", "serial_number"])
    validate_enums(df, enums, "installations")

    if RBF_CHECK_ENABLED:
        df = check_double_dipping(df, output_dir)

    df["repossession_category"] = pd.NA
    log("[installations] 'repossession_category' left blank for all rows", "OK")

    save_output(df, output_dir, f"installations_{DATE_SUFFIX}.csv")
    return df


def process_payments(path, output_dir):
    print("\n" + "="*50)
    print("PAYMENTS_TS")
    print("="*50)

    df = load_file(path)
    if df is None:
        return

    required = ["payment_external_id", "paid_at", "amount", "currency",
                "account_origin", "account_external_id"]

    datetime_cols = ["paid_at", "reverted_at", "paid_until", "updated_at", "created_at"]
    float_cols = ["amount", "days_active", "purchase_quantity"]
    int_cols = ["organization_id", "import_id", "source_id",
                "last_import_id", "last_source_id"]
    enums = {"account_origin": ["meters", "shs", "installations", "grids"]}

    provider_category_allowed = [
        "mobile money", "bank transfer", "other",
        "cash", "payment gateway", "crm wallet"
    ]

    known = (required + datetime_cols + float_cols + int_cols
             + list(enums.keys()) + ["provider_category"])
    df = canonicalize_columns(df, known, "payments_ts")

    # The export carries the amount twice ('amount' and 'amount.1'); they agree
    # wherever both are filled, but 'amount' is blank on some rows that the
    # second copy has, so fill from it and drop the duplicate.
    if "amount.1" in df.columns:
        filled = int((df["amount"].isna() & df["amount.1"].notna()).sum()) if "amount" in df.columns else len(df)
        df["amount"] = df["amount"].fillna(df["amount.1"]) if "amount" in df.columns else df["amount.1"]
        df = df.drop(columns=["amount.1"])
        log(f"[payments_ts] 'amount' filled from 'amount.1' on {filled} row(s); duplicate column dropped", "OK")

    df = clean_string_columns(df)

    validate_required(df, required, "payments_ts")
    if "account_origin" in df.columns:
        df["account_origin"] = df["account_origin"].str.lower().str.strip()
        log("[payments_ts] 'account_origin' normalised to lowercase", "OK")

    df = format_datetimes(df, datetime_cols)
    df = format_floats(df, float_cols)
    validate_enums(df, enums, "payments_ts")
    df = coerce_enum_default(df, "provider_category",
                             provider_category_allowed, "mobile money", "payments_ts")

    df = format_integers(df, int_cols)
    df = format_ids(df, ["payment_external_id", "account_external_id"])

    save_output(df, output_dir, f"payments_ts_{DATE_SUFFIX}.csv")


def process_customers(path, output_dir, installations=None):
    print("\n" + "="*50)
    print("CUSTOMERS")
    print("="*50)

    df = load_file(path)
    if df is None:
        return

    required = ["external_id"]
    datetime_cols = ["updated_at", "created_at"]
    int_cols = [
        "household_size", "birth_year",
        "organization_id", "import_id", "source_id",
        "last_import_id", "last_source_id"
    ]
    enums = {"gender": ["M", "F", "O"]}
    sensitive = ["phone", "phone_2", "email", "name", "address", "identification_number"]
    known = required + datetime_cols + int_cols + list(enums.keys()) + sensitive
    df = canonicalize_columns(df, known, "customers")

    if installations is not None and "customer_external_id" in installations.columns:
        df = link_to_installations(df, "external_id",
                                   installations["customer_external_id"].map(id_key), "customers")

    df = clean_string_columns(df)

    validate_required(df, required, "customers")
    df = format_datetimes(df, datetime_cols)
    df = format_integers(df, int_cols)
    df = normalise_gender(df, "customers")
    df = format_ids(df, ["external_id"])
    validate_enums(df, enums, "customers")
    for col in sensitive:
        if col in df.columns:
            log(f"[customers] '{col}' is present — ensure it is pseudonymised/hashed before upload", "WARN")

    save_output(df, output_dir, f"customers_{DATE_SUFFIX}.csv")


def process_agents(path, output_dir, installations=None):
    print("\n" + "="*50)
    print("AGENTS")
    print("="*50)

    df = load_file(path)
    if df is None:
        return
    required = ["external_id"]
    datetime_cols = ["updated_at", "created_at"]
    float_cols = ["latitude", "longitude", "latitude_autogen", "longitude_autogen"]
    int_cols = ["organization_id", "import_id", "source_id",
                "last_import_id", "last_source_id"]
    enums = {"gender": ["M", "F", "O"]}
    sensitive = ["name", "phone", "email", "address"]
    known = (required + datetime_cols + float_cols + int_cols
             + list(enums.keys()) + sensitive + ["agent_type"])
    df = canonicalize_columns(df, known, "agents")

    # The agents export repeats each agent once per lead source (Door to Door,
    # SMS, referral, ...); agent_type is overwritten below, so those collapse
    # into one row per agent.
    if installations is not None and "seller_agent_external_id" in installations.columns:
        df = link_to_installations(df, "external_id",
                                   installations["seller_agent_external_id"].map(id_key),
                                   "agents", merge_duplicates=True)

    df = clean_string_columns(df)

    validate_required(df, required, "agents")
    df = format_datetimes(df, datetime_cols)
    df = format_floats(df, float_cols)
    df = format_integers(df, int_cols)
    if "agent_type" in df.columns:
        df["agent_type"] = "sales_agent"
        log("[agents] 'agent_type' set to 'sales_agent' for all rows", "OK")
    else:
        df["agent_type"] = "sales_agent"
        log("[agents] 'agent_type' column created and set to 'sales_agent'", "OK")

    df = normalise_gender(df, "agents")
    df = format_ids(df, ["external_id"])
    validate_enums(df, enums, "agents")
    for col in sensitive:
        if col in df.columns:
            log(f"[agents] '{col}' is present — ensure it is pseudonymised/hashed before upload", "WARN")

    save_output(df, output_dir, f"agents_{DATE_SUFFIX}.csv")

if __name__ == "__main__":

    # Set path to None to skip that table
    # Raw exports for this submission go in an "input" folder next to this script
    # (customer data: never commit it). Rename to match the files you have.
    INPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "input")
    FILES = {
        "installations": os.path.join(INPUT_DIR, "installations.xlsx"),
        "payments":      os.path.join(INPUT_DIR, "payments.xlsx"),
        "customers":     os.path.join(INPUT_DIR, "customers.xlsx"),
        "agents":        os.path.join(INPUT_DIR, "agents.xlsx"),
    }

    # Everything this run produces - the four clean buckets to forward plus the
    # verdict (installations removed for double dipping, and why) - lands in a
    # dated sub-folder next to the raw data, so each run's set stays together.
    raw_dir = os.path.dirname(next(p for p in FILES.values() if p))
    OUTPUT_DIR = os.path.join(raw_dir, f"Clean Sheets and Verdict {DATE_SUFFIX}")

    # Installations are the primary bucket: customers and agents are cut down
    # to the ones the (double-dip-checked) installations actually refer to.
    # If installations are skipped, customers and agents go through unfiltered.
    installations_df = None

    print("\n  Prospect Master Formatter")
    print(f"    Output folder: {OUTPUT_DIR}")
    print(f"    Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    if FILES.get("installations"):
        installations_df = process_installations(FILES["installations"], OUTPUT_DIR)

    if FILES.get("payments"):
        process_payments(FILES["payments"], OUTPUT_DIR)

    if FILES.get("customers"):
        process_customers(FILES["customers"], OUTPUT_DIR, installations_df)

    if FILES.get("agents"):
        process_agents(FILES["agents"], OUTPUT_DIR, installations_df)

    print("\n" + "="*50)
    print(f"  Done. Output files saved to: {OUTPUT_DIR}")
    print("="*50 + "\n")
    
# python prospect_master_1.py