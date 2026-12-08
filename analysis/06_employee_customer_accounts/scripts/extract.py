"""
06 Employee-customers — data extraction: run the queries in ../queries/ against ClickHouse and save / load CSV
snapshots.

Each pull saves one CSV per dataset under the same timestamp in ../output/data/ (git-ignored, contains customer PII):
    employees                    one row per hashed ID number: employee id, role, status
    customer_accounts            every account with the customer's ID number hashed
    employee_customer_accounts   the list itself (names and ID numbers)
No analysis here: builder.py takes the loaded DataFrames and does the rest.

Usage (from the repo root):
    python analysis/06_employee_customer_accounts/scripts/extract.py            # pull a new snapshot
    python analysis/06_employee_customer_accounts/scripts/extract.py --list     # list complete snapshots, no database call
"""
import argparse
import glob
import logging
import os
import re
from datetime import datetime

import pandas as pd
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO_ROOT = os.path.abspath(os.path.join(PROJECT_DIR, "..", ".."))
QUERY_DIR = os.path.join(PROJECT_DIR, "queries")
DATA_DIR = os.path.join(PROJECT_DIR, "output", "data")

# dataset name -> query file
DATASETS = {
    "employees": "employees.sql",
    "customer_accounts": "customer_accounts.sql",
    "employee_customer_accounts": "employee_customer_accounts.sql",
}
# Parsed on load in whichever dataset has them
DATE_COLS = ["sale_date", "employee_createdAt", "employee_endDate", "Sale Date", "JSF Date"]
# Identifiers kept as text, so they match and keep leading zeros
TEXT_COLS = {"id_key": str, "Id Number": str, "Account Ref": str}


def _client():
    import clickhouse_connect

    load_dotenv(os.path.join(REPO_ROOT, ".env"))
    return clickhouse_connect.get_client(
        host=os.environ["SC_CH_DB_HOST"], port=int(os.environ["SC_CH_DB_PORT"]),
        username=os.environ["SC_CH_DB_USER"], password=os.environ["SC_CH_DB_PASSWORD"], secure=True)


def _path(name, stamp):
    return os.path.join(DATA_DIR, f"{name}_{stamp}.csv")


def pull_snapshot():
    """Run every query and save the results under one new timestamp; returns the timestamp."""
    client = _client()
    os.makedirs(DATA_DIR, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d%H%M")
    for name, query_file in DATASETS.items():
        with open(os.path.join(QUERY_DIR, query_file), encoding="utf-8") as fh:
            df = client.query_df(fh.read())
        df.to_csv(_path(name, stamp), index=False)
        logger.info("Pulled %s rows from %s -> %s", len(df), query_file, _path(name, stamp))
    return stamp


def list_snapshots():
    """Timestamps for which every dataset exists, oldest first."""
    found = [{m.group(1) for p in glob.glob(_path(name, "*")) if (m := re.search(r"_(\d{12})\.csv$", p))}
             for name in DATASETS]
    return sorted(set.intersection(*found))


def load_snapshot(stamp):
    """{dataset name: DataFrame} for one snapshot; dates that can't be parsed become NaT."""
    data = {}
    for name in DATASETS:
        df = pd.read_csv(_path(name, stamp), low_memory=False, dtype=TEXT_COLS)
        for col in DATE_COLS:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors="coerce")
        data[name] = df
    return data


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--list", action="store_true", help="list complete snapshots instead of pulling a new one")
    args = ap.parse_args()
    if args.list:
        print("\n".join(list_snapshots()) or "no snapshots")
    else:
        pull_snapshot()


if __name__ == "__main__":
    main()
