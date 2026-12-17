#!/usr/bin/env python3
"""
new_insurance_report.py

Reproduces the "new insurance customers" analysis against sunculture-prod
ClickHouse (database: soil_testing_prod) for a given month.

A customer counts as new in the target month if EITHER:
  (a) their first-ever successful policy has a startDate inside the month, OR
  (b) their first-ever successful policy is a CLIMATE policy (APA Climate
      Embedded / ACRE Africa Annual Climate) CREATED in the month, even
      though coverage starts later on a fixed seasonal date (e.g. Jun 1/Oct 1).
"Successful" excludes status FAILED, REJECTED, INSUFFICIENT_FUNDS, or blank.

soil_testing_prod.policies is a ReplacingMergeTree versioned on `updatedAt`,
but `updatedAt` changes on almost every sync, so plain FINAL doesn't collapse
history correctly -- this script de-dupes manually via argMax(..., updatedAt).

Output: an Excel file (filters on every column) of new customers (identity,
country, entry reason, category flags, ACTIVE status, lifetime policy count,
policy detail string, plus account type / installment date / sale date
from marts.mart_accounts) and a printed summary.

Usage:   python new_insurance_report.py --year 2026 --month 8 [--output FILE]
Install: pip install -r requirements.txt
Setup:   copy .env.example to .env and fill in CLICKHOUSE_* credentials
         (or pass --host/--username/--password directly).
"""

import argparse
import calendar
import datetime as dt
import os
import sys
from collections import defaultdict

try:
    import clickhouse_connect
    from dotenv import load_dotenv
    from openpyxl import Workbook
    from openpyxl.styles import Font
    from openpyxl.utils import get_column_letter
except ImportError:
    sys.exit("Missing dependency. Install with: pip install -r requirements.txt")

load_dotenv()


# ---------------------------------------------------------------------------
# Config (override via CLI flags if needed)
# ---------------------------------------------------------------------------

CLIMATE_PRODUCT_IDS = ("9", "10")  # APA Climate Embedded, ACRE Africa Annual Climate
EXCLUDED_STATUSES = ("FAILED", "REJECTED", "INSUFFICIENT_FUNDS")

OUTPUT_FIELDNAMES = [
    "customer_id",
    "first_name",
    "middle_name",
    "last_name",
    "id_number",
    "country",
    "entry_reason",
    "month_policy_count",
    "lifetime_policy_count",
    "has_optin",
    "has_embedded_health",
    "has_embedded_climate",
    "has_optin_climate",
    "has_climate",
    "is_active",
    "policies_detail",
    "account_type",
    "installment_date",
    "installment_in_month",
    "sale_date",
    "sale_in_month",
]


def _in_clause(values):
    return "(" + ", ".join(f"'{v}'" for v in values) + ")"


def month_bounds(year: int, month: int):
    start = dt.date(year, month, 1)
    end = dt.date(year, month, calendar.monthrange(year, month)[1])
    return start, end


# ---------------------------------------------------------------------------
# Shared SQL: dedup policies to latest snapshot, filter to successful rows,
# and build the "new customer" cohort for the target month.
# ---------------------------------------------------------------------------

def cohort_cte(year: int, month: int, climate_ids, excluded_statuses) -> str:
    start, end = month_bounds(year, month)
    year_month = year * 100 + month
    climate_in = _in_clause(climate_ids)
    excluded_in = _in_clause(excluded_statuses)

    return f"""
WITH latest_policies AS (
    SELECT id,
        argMax(customerId, updatedAt) AS customerId,
        argMax(productId, updatedAt) AS productId,
        argMax(productPackId, updatedAt) AS productPackId,
        argMax(policyType, updatedAt) AS policyType,
        argMax(status, updatedAt) AS status,
        argMax(startDate, updatedAt) AS startDate,
        argMax(createdAt, updatedAt) AS createdAt,
        argMax(companyRegionId, updatedAt) AS companyRegionId
    FROM soil_testing_prod.policies
    GROUP BY id
),
successful AS (
    SELECT *
    FROM latest_policies
    WHERE status NOT IN {excluded_in}
      AND status != ''
      AND status IS NOT NULL
      AND customerId IS NOT NULL
      AND customerId != ''
),
cust_first_start AS (
    SELECT customerId, min(startDate) AS first_start_date
    FROM successful
    WHERE startDate IS NOT NULL
    GROUP BY customerId
),
set_a AS (
    SELECT customerId
    FROM cust_first_start
    WHERE first_start_date >= toDate('{start.isoformat()}')
      AND first_start_date <= toDate('{end.isoformat()}')
),
cust_first_created AS (
    SELECT customerId, min(createdAt) AS first_created_at
    FROM successful
    GROUP BY customerId
),
climate_created_in_month AS (
    SELECT DISTINCT customerId
    FROM successful
    WHERE productId IN {climate_in}
      AND toYYYYMM(createdAt) = {year_month}
),
set_b AS (
    SELECT ccm.customerId AS customerId
    FROM climate_created_in_month AS ccm
    INNER JOIN cust_first_created AS cfc ON ccm.customerId = cfc.customerId
    INNER JOIN successful AS s
        ON s.customerId = ccm.customerId AND s.createdAt = cfc.first_created_at
    WHERE s.productId IN {climate_in}
      AND toYYYYMM(s.createdAt) = {year_month}
),
cohort AS (
    SELECT customerId, 'startdate_in_month' AS reason FROM set_a
    UNION DISTINCT
    SELECT customerId, 'climate_created_in_month' AS reason FROM set_b
),
cohort_agg AS (
    SELECT customerId, arrayStringConcat(groupUniqArray(reason), '+') AS entry_reason
    FROM cohort
    GROUP BY customerId
),
relevant_policies AS (
    SELECT
        s.customerId AS customerId,
        s.policyType AS policyType,
        s.status AS status,
        s.startDate AS startDate,
        s.createdAt AS createdAt,
        s.companyRegionId AS companyRegionId,
        s.productId AS productId,
        (s.productId IN {climate_in}) AS is_climate
    FROM successful AS s
    INNER JOIN cohort_agg AS c ON s.customerId = c.customerId
    WHERE (s.startDate >= toDate('{start.isoformat()}') AND s.startDate <= toDate('{end.isoformat()}'))
       OR (s.productId IN {climate_in} AND toYYYYMM(s.createdAt) = {year_month})
)
"""


# ---------------------------------------------------------------------------
# Data access
# ---------------------------------------------------------------------------

def get_client(args):
    return clickhouse_connect.get_client(
        host=args.host,
        port=args.port,
        username=args.username,
        password=args.password,
        secure=args.secure,
    )


def fetch_region_map(client) -> dict:
    """id -> Title-cased country/region name, from amt.company_regions."""
    result = client.query("SELECT id, region FROM amt.company_regions")
    return {int(rid): (region or "Unknown").title() for rid, region in result.result_rows}


def fetch_customer_detail(client, year, month, climate_ids, excluded_statuses):
    sql = cohort_cte(year, month, climate_ids, excluded_statuses) + f"""
, product_name_map AS (
    SELECT toString(productId) AS productId, argMax(name, updatedAt) AS name
    FROM soil_testing_prod.product_packs
    WHERE productId IS NOT NULL
    GROUP BY productId
),
customers_latest AS (
    SELECT id,
        argMax(firstName, updatedAt) AS firstName,
        argMax(middleName, updatedAt) AS middleName,
        argMax(lastName, updatedAt) AS lastName,
        argMax(idNumber, updatedAt) AS idNumber
    FROM soil_testing_prod.customers
    GROUP BY id
),
policy_detail AS (
    SELECT
        rp.customerId AS customerId,
        rp.companyRegionId AS companyRegionId,
        rp.policyType AS policyType,
        rp.status AS status,
        rp.is_climate AS is_climate,
        concat(
            coalesce(pnm.name, concat('productId_', toString(rp.productId))),
            ' [', rp.policyType, ']',
            ' (', rp.status, ')',
            ' start:', toString(rp.startDate),
            if(rp.is_climate, ' CLIMATE', '')
        ) AS policy_label
    FROM relevant_policies AS rp
    LEFT JOIN product_name_map AS pnm ON toString(rp.productId) = pnm.productId
),
cust_agg AS (
    SELECT
        customerId,
        max(companyRegionId) AS companyRegionId,
        arrayStringConcat(groupUniqArray(policy_label), ' | ') AS policies_detail,
        count() AS policy_count_in_month,
        maxIf(1, policyType = 'optin' AND NOT is_climate) AS has_optin,
        maxIf(1, policyType = 'embedded' AND NOT is_climate) AS has_embedded_health,
        maxIf(1, policyType = 'embedded' AND is_climate) AS has_embedded_climate,
        maxIf(1, policyType = 'optin' AND is_climate) AS has_optin_climate,
        maxIf(1, is_climate) AS has_climate,
        maxIf(1, status = 'ACTIVE') AS is_active
    FROM policy_detail
    GROUP BY customerId
),
lifetime_counts AS (
    SELECT customerId, count() AS lifetime_policy_count
    FROM successful
    WHERE customerId IN (SELECT customerId FROM cohort_agg)
    GROUP BY customerId
)
SELECT
    ca.customerId AS customer_id,
    cl.firstName AS first_name,
    cl.middleName AS middle_name,
    cl.lastName AS last_name,
    cl.idNumber AS id_number,
    coh.entry_reason AS entry_reason,
    ca.companyRegionId AS company_region_id,
    ca.policy_count_in_month AS policy_count_in_month,
    lt.lifetime_policy_count AS lifetime_policy_count,
    ca.has_optin AS has_optin,
    ca.has_embedded_health AS has_embedded_health,
    ca.has_embedded_climate AS has_embedded_climate,
    ca.has_optin_climate AS has_optin_climate,
    ca.has_climate AS has_climate,
    ca.is_active AS is_active,
    ca.policies_detail AS policies_detail
FROM cust_agg AS ca
LEFT JOIN customers_latest AS cl ON toInt64OrNull(ca.customerId) = cl.id
LEFT JOIN cohort_agg AS coh ON ca.customerId = coh.customerId
LEFT JOIN lifetime_counts AS lt ON ca.customerId = lt.customerId
ORDER BY ca.customerId
LIMIT 200000
SETTINGS max_execution_time = 90,
         max_rows_to_read = 1000000000,
         max_bytes_to_read = 100000000000,
         timeout_before_checking_execution_speed = 0
"""
    result = client.query(sql)
    return result.result_rows, result.column_names


def fetch_account_info(client, id_numbers, year, month):
    """id_number -> (accountType, installment_date, sale_date) from marts.mart_accounts.

    Policies' customerId doesn't line up with mart_accounts.customerId, so the
    join is on the national ID number. mart_accounts fans out to multiple rows
    per account_id (keep the latest), and a customer can hold several
    accounts; pick the one with installment_date in the month first, then a
    PAYG account, then the most recent installment_date.

    sale_date is picked separately across all the customer's accounts:
    a sale_date in the month first, otherwise the most recent sale_date.
    """
    year_month = year * 100 + month
    sql = f"""
SELECT
    idn,
    argMax(account_type, pick_key) AS account_type,
    argMax(installment_date, pick_key) AS installment_date,
    if(countIf(has_sale) > 0, argMaxIf(sale_date, sale_key, has_sale), NULL) AS sale_date
FROM (
    SELECT
        idn,
        account_type,
        installment_date,
        sale_date,
        tuple(
            ifNull(toYYYYMM(installment_date) = {year_month}, 0),
            ifNull(account_type = 'PAYG', 0),
            ifNull(installment_date, toDateTime(0))
        ) AS pick_key,
        sale_date IS NOT NULL AS has_sale,
        tuple(
            ifNull(toYYYYMM(sale_date) = {year_month}, 0),
            ifNull(sale_date, toDateTime(0))
        ) AS sale_key
    FROM (
        SELECT
            account_id,
            argMax(identification_number, last_modified) AS idn,
            argMax(accountType, last_modified) AS account_type,
            argMax(installment_date, last_modified) AS installment_date,
            argMax(sale_date, last_modified) AS sale_date
        FROM marts.mart_accounts
        WHERE identification_number IN {{ids:Array(String)}}
        GROUP BY account_id
    )
)
GROUP BY idn
SETTINGS max_execution_time = 90,
         max_rows_to_read = 1000000000,
         max_bytes_to_read = 100000000000,
         timeout_before_checking_execution_speed = 0
"""
    result = client.query(sql, parameters={"ids": list(id_numbers)})
    return {idn: (acct_type, inst_date, sale_date) for idn, acct_type, inst_date, sale_date in result.result_rows}


# ---------------------------------------------------------------------------
# Output helpers
# ---------------------------------------------------------------------------

def in_target_month(value, year, month):
    return value is not None and (value.year, value.month) == (year, month)


def write_xlsx(records, path):
    wb = Workbook()
    ws = wb.active
    ws.title = "New customers"
    ws.append(OUTPUT_FIELDNAMES)
    for cell in ws[1]:
        cell.font = Font(bold=True)
    for r in records:
        ws.append([r.get(k, "") for k in OUTPUT_FIELDNAMES])

    for col_idx, name in enumerate(OUTPUT_FIELDNAMES, start=1):
        if name.endswith("_date"):
            for (cell,) in ws.iter_rows(min_row=2, min_col=col_idx, max_col=col_idx):
                cell.number_format = "yyyy-mm-dd"
        width = 60 if name == "policies_detail" else max(12, len(name) + 4)
        ws.column_dimensions[get_column_letter(col_idx)].width = width

    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    wb.save(path)
    print(f"Wrote {len(records)} rows to {path}")


def print_summary(records, year, month):
    total = len(records)

    def pct(n):
        return f"{n} ({(100.0 * n / total):.1f}%)" if total else f"{n}"

    print(f"\n=== New insurance customers: {year}-{month:02d} ===")
    print(f"Total unique new customers: {total}\n")

    print("-- Breakdown by category --")
    print(f"  Opt-in (non-climate):      {sum(r['has_optin'] for r in records)}")
    print(f"  Embedded - Health:         {sum(r['has_embedded_health'] for r in records)}")
    print(f"  Embedded - Climate:        {sum(r['has_embedded_climate'] for r in records)}")
    print(f"  Opt-in - Climate:          {sum(r['has_optin_climate'] for r in records)}")
    print(f"  Climate (total):           {sum(r['has_climate'] for r in records)}")

    print("\n-- Breakdown by country --")
    by_country = defaultdict(list)
    for r in records:
        by_country[r["country"]].append(r)
    for country, rows in sorted(by_country.items(), key=lambda kv: -len(kv[1])):
        print(f"  {country}: {len(rows)} total "
              f"(optin={sum(x['has_optin'] for x in rows)}, "
              f"embedded_health={sum(x['has_embedded_health'] for x in rows)}, "
              f"embedded_climate={sum(x['has_embedded_climate'] for x in rows)}, "
              f"climate_total={sum(x['has_climate'] for x in rows)})")

    active = sum(r["is_active"] for r in records)
    print(f"\n-- Currently ACTIVE as of now --")
    print(f"  {pct(active)} of the cohort still have at least one ACTIVE policy")

    in_month = sum(r["installment_in_month"] == "Yes" for r in records)
    print(f"\n-- Installment date in {year}-{month:02d} (mart_accounts) --")
    print(f"  {pct(in_month)} of the cohort")

    sales = sum(r["sale_in_month"] == "Yes" for r in records)
    print(f"\n-- Sales in {year}-{month:02d} (mart_accounts sale_date) --")
    print(f"  {pct(sales)} of the cohort")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="New insurance customers report (SunCulture / ClickHouse)"
    )
    parser.add_argument("--host", default=os.environ.get("CLICKHOUSE_HOST", "localhost"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("CLICKHOUSE_PORT", 8443)))
    parser.add_argument("--username", default=os.environ.get("CLICKHOUSE_USER", "default"))
    parser.add_argument("--password", default=os.environ.get("CLICKHOUSE_PASSWORD", ""))
    parser.add_argument("--no-secure", dest="secure", action="store_false", default=True,
                         help="Disable TLS (default: TLS enabled)")
    parser.add_argument("--year", type=int, required=True, help="Target year, e.g. 2026")
    parser.add_argument("--month", type=int, required=True, help="Target month, 1-12")
    parser.add_argument("--output", default=None, help="Excel (.xlsx) output path")
    parser.add_argument(
        "--climate-product-ids",
        default=",".join(CLIMATE_PRODUCT_IDS),
        help="Comma-separated productId values treated as climate products",
    )
    parser.add_argument(
        "--excluded-statuses",
        default=",".join(EXCLUDED_STATUSES),
        help="Comma-separated policy statuses excluded as unsuccessful",
    )
    args = parser.parse_args()

    if not (1 <= args.month <= 12):
        sys.exit("--month must be between 1 and 12")

    if args.output is None:
        args.output = f"new_insurance_customers_{args.year}{args.month:02d}.xlsx"

    climate_ids = [p.strip() for p in args.climate_product_ids.split(",") if p.strip()]
    excluded_statuses = [s.strip() for s in args.excluded_statuses.split(",") if s.strip()]

    client = get_client(args)

    print(f"Fetching region map ...")
    region_map = fetch_region_map(client)

    print(f"Fetching cohort for {args.year}-{args.month:02d} ...")
    rows, columns = fetch_customer_detail(client, args.year, args.month, climate_ids, excluded_statuses)

    records = [dict(zip(columns, row)) for row in rows]
    for r in records:
        r["country"] = region_map.get(r.get("company_region_id"), "Other/Unknown")
        r["month_policy_count"] = r.get("policy_count_in_month", 0)

    print(f"Fetching account type / installment date from mart_accounts ...")
    id_numbers = {r["id_number"] for r in records if r.get("id_number")}
    account_info = fetch_account_info(client, id_numbers, args.year, args.month)
    for r in records:
        acct_type, inst_date, sale_date = account_info.get(r.get("id_number"), (None, None, None))
        r["account_type"] = acct_type or ""
        r["installment_date"] = inst_date.date() if inst_date else None
        r["installment_in_month"] = "Yes" if in_target_month(inst_date, args.year, args.month) else "No"
        r["sale_date"] = sale_date.date() if sale_date else None
        r["sale_in_month"] = "Yes" if in_target_month(sale_date, args.year, args.month) else "No"

    write_xlsx(records, args.output)
    print_summary(records, args.year, args.month)


if __name__ == "__main__":
    main()
#python new_insurance_report.py --year 2026 --month 10