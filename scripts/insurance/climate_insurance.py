#!/usr/bin/env python3
"""
climate_insurance.py

Finds new PAYG customers in marts.mart_accounts (ClickHouse Cloud):
accountType='PAYG', engineer_recommendation='Installed', jsf_date within the
given month, sale_date >= --sale-from (default 2025-10-01).

Notes:
- "relationship" is joined from "sales-service".next_of_kin_details on leadId
  (~99.8% filled for a recent PAYG/Installed cohort).
- "constituency" is populated from mart_accounts.District as the closest
  proxy (450/450 filled vs. 11/450 for subcounty); set
  DISTRICT_AS_CONSTITUENCY = False below to drop the column instead.
- "Dob" was dropped: <10% fill rate across every source.
- mart_accounts fans out to multiple rows per account_id, so results are
  de-duped to the most recently modified row per account_id.

Usage:   python climate_insurance.py --year 2026 --month 8 [--output FILE]
Install: pip install -r requirements.txt
Setup:   copy .env.example to .env and fill in CLICKHOUSE_* credentials.
"""

import argparse
import csv
import os
import sys
from datetime import date, datetime

import clickhouse_connect
from dotenv import load_dotenv

load_dotenv()

# Set to False to drop the constituency column instead of populating it
# from District.
DISTRICT_AS_CONSTITUENCY = True

CONSTITUENCY_COLUMN = "    m.District                     AS `constituency`,\n"

QUERY_TEMPLATE = """
SELECT
    m.identification_number       AS `Identification Number`,
    m.accountRef                  AS `Account Ref`,
    m.customer_name                AS `Customer Names`,
    m.phoneNumber                  AS `Phone Number`,
    m.Next_of_Kin_Name__c          AS `NextOfKinName`,
    m.Next_of_Kin_Phone_Number__c  AS `Next of Kin phoneNumber`,
    nok.relationship                AS `relationship`,
    m.County                       AS `County`,
    m.town                         AS `Town`,
    m.gps                          AS `gps`,
{constituency_column}    m.gender                       AS `Gender`,
    m.jsf_date                     AS `jsf_date`,
    m.sale_date                    AS `sale_date`
FROM marts.mart_accounts AS m
LEFT JOIN (
    SELECT
        leadId,
        relationship,
        row_number() OVER (PARTITION BY leadId ORDER BY sync_at DESC) AS rn
    FROM "sales-service".next_of_kin_details
) AS nok ON nok.leadId = m.leadId AND nok.rn = 1
WHERE m.accountType = 'PAYG'
  AND m.engineer_recommendation = 'Installed'
  AND m.jsf_date  >= {{jsf_start:DateTime}}
  AND m.jsf_date  <  {{jsf_end:DateTime}}
  AND m.sale_date >= {{sale_from:DateTime}}
ORDER BY m.account_id, m.last_modified DESC
LIMIT 1 BY m.account_id
LIMIT 10000
SETTINGS max_execution_time = 30,
         max_rows_to_read = 1000000000,
         max_bytes_to_read = 100000000000,
         timeout_before_checking_execution_speed = 0
""".format(constituency_column=CONSTITUENCY_COLUMN if DISTRICT_AS_CONSTITUENCY else "")


def month_bounds(year: int, month: int):
    """Return (start_date, exclusive_end_date) for the given calendar month."""
    start = date(year, month, 1)
    end = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    return start, end


def get_client():
    host = os.environ.get("CLICKHOUSE_HOST")
    if not host:
        sys.exit(
            "CLICKHOUSE_HOST is not set. Copy .env.example to .env and fill in "
            "your ClickHouse Cloud credentials."
        )
    return clickhouse_connect.get_client(
        host=host,
        port=int(os.environ.get("CLICKHOUSE_PORT", 8443)),
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", ""),
        database=os.environ.get("CLICKHOUSE_DATABASE", "marts"),
        secure=True,
    )


def main():
    parser = argparse.ArgumentParser(
        description=(
            "List new PAYG customers whose engineer recommendation is 'Installed' "
            "and whose JSF (job site form) date falls in a given month, restricted "
            "to sales made from October 2025 onward."
        )
    )
    parser.add_argument("--year", type=int, required=True, help="Year of the jsf_date window, e.g. 2026")
    parser.add_argument("--month", type=int, required=True, help="Month number of the jsf_date window, 1-12")
    parser.add_argument(
        "--sale-from",
        type=str,
        default="2025-10-01",
        help="Inclusive lower bound for sale_date (default: 2025-10-01, open-ended, no upper bound)",
    )
    parser.add_argument("--output", type=str, default=None, help="CSV output path (default: climate_insurance_YYYY_MM.csv)")
    args = parser.parse_args()

    if not (1 <= args.month <= 12):
        sys.exit("--month must be between 1 and 12")

    if args.output is None:
        args.output = f"climate_insurance_{args.year}_{args.month:02d}.csv"

    try:
        datetime.strptime(args.sale_from, "%Y-%m-%d")
    except ValueError:
        sys.exit(f"--sale-from must be in YYYY-MM-DD format, got: {args.sale_from!r}")

    jsf_start, jsf_end = month_bounds(args.year, args.month)

    client = get_client()

    result = client.query(
        QUERY_TEMPLATE,
        parameters={
            "jsf_start": jsf_start,
            "jsf_end": jsf_end,
            "sale_from": args.sale_from,
        },
    )

    rows = result.result_rows
    columns = result.column_names

    print(f"jsf_date window : {jsf_start} (inclusive) -> {jsf_end} (exclusive)")
    print(f"sale_date       : >= {args.sale_from} (open-ended)")
    print(f"Matching accounts: {len(rows)}\n")

    with open(args.output, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(rows)
    print(f"Saved {len(rows)} rows to {args.output}")


if __name__ == "__main__":
    main()
#python climate_insurance.py --year 2026 --month 9