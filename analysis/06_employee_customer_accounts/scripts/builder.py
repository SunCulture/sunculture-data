"""
Employees who are also customers — repayment behaviour, one report per country (Kenya, Uganda), plus the list.

A customer is an employee-customer when the account's identification_number matches an employee's
identificationNumber in amt.employees (latest record; one employee per ID number; IDs of 5 characters or
fewer left out). Role = the employee's primary role (amt.view_types). Most "employees" in AMT are commission
sales agents (FieldSales, POP), not office staff.

Data comes from extract.py (queries, snapshots); this file cleans it, computes every table used in the report, then
hands them to generator.py which writes the report into ../output/ with a YYYYMMDDHHMM suffix. Each run also writes
the list of employee-customer accounts to ../output/employee_customer_accounts_<stamp>.csv (names and ID numbers:
git-ignored, share with care).

Usage (from the repo root):
    python analysis/06_employee_customer_accounts/scripts/builder.py                 # both countries, latest snapshot
    python analysis/06_employee_customer_accounts/scripts/builder.py --country kenya
    python analysis/06_employee_customer_accounts/scripts/builder.py --docx          # also a Word version
    python analysis/06_employee_customer_accounts/scripts/builder.py --fresh         # pull fresh first (or --refresh)
    python analysis/06_employee_customer_accounts/scripts/builder.py --snapshot 202611181000
    python analysis/06_employee_customer_accounts/scripts/builder.py --list-snapshots
"""
import argparse
import logging
import os
import re
from datetime import datetime

import numpy as np
import pandas as pd

import extract  # same folder
import generator

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

OUTPUT_DIR = os.path.join(extract.PROJECT_DIR, "output")

# ---------------------------------------------------------------------------
# Analysis configuration
# ---------------------------------------------------------------------------
COUNTRIES = ["kenya", "uganda"]
PAYG = "PAYG"
REPO, WRITE_OFF = "Repossession", "Write Off"
PENDING = ["Pending Repossession", "Repossession On Hold"]
COMPLETE = ["Complete", "Complete - Over Paid"]
NOT_RECORDED = "Not recorded"
EMP, NON_EMP, SELF_SOLD = "Employee-customers", "Other customers", "Sold to themselves"
MIN_EMP_YEAR = 20          # employee-customer accounts a sale year needs to be compared
MIN_EMP_ROLE = 20          # ... and a role to get its own row (smaller roles are grouped)


# ---------------------------------------------------------------------------
# Cleaning
# ---------------------------------------------------------------------------
def prepare_employees(employees):
    """One row per hashed ID number: employee id, role and status (spelling variants of Inactive combined)."""
    emp = employees.dropna(subset=["id_key"]).drop_duplicates("id_key").copy()
    emp["employee_status"] = emp["employee_status"].astype("string").str.strip().str.capitalize().fillna(NOT_RECORDED)
    emp["employee_role"] = emp["employee_role"].astype("string").str.strip().replace("", pd.NA).fillna(NOT_RECORDED)
    return emp


def prepare_accounts(accounts, emp, country):
    """Installed PAYG accounts sold in `country`, flagged when the customer's ID number belongs to an employee."""
    pay = accounts[(accounts["companyRegion"] == country) & (accounts["accountType"] == PAYG)
                   & accounts["sale_date"].notna() & (accounts["installed"] == 1)].copy()
    pay["status"] = pay["status"].replace({"REPOSSESSION": REPO})
    pay = pay.merge(emp, on="id_key", how="left")
    pay["is_employee"] = pay["employee_id"].notna()
    pay["group"] = np.where(pay["is_employee"], EMP, NON_EMP)
    pay["self_sold"] = pay["is_employee"] & (pay["salesAgents"] == pay["employee_id"])
    pay["paid_ratio"] = pay["Total_Paid"] / pay["Total_Price"].where(pay["Total_Price"] > 0)
    pay["sale_year"] = pay["sale_date"].dt.year
    return pay


# ---------------------------------------------------------------------------
# Analysis tables
# ---------------------------------------------------------------------------
def _outcomes(df, key):
    """Accounts sold per `key` and where they are today: repossessed, written off, pending repossession, in arrears,
    complete (counts and shares), plus the median / average share of the price paid on the repossessed ones."""
    s = df["status"]
    g = df.assign(repossessed=s.eq(REPO), written_off=s.eq(WRITE_OFF), pending=s.isin(PENDING),
                  arrears=s.eq("Arrears"), complete=s.isin(COMPLETE)).groupby(key)
    out = g[["repossessed", "written_off", "pending", "arrears", "complete"]].sum()
    out.insert(0, "sold", g.size())
    out["repo_wo"] = out["repossessed"] + out["written_off"]
    for col, rate in (("repossessed", "repo_rate"), ("written_off", "wo_rate"), ("repo_wo", "rate"),
                      ("pending", "pending_rate"), ("arrears", "arrears_rate"), ("complete", "complete_rate")):
        out[rate] = out[col] / out["sold"]
    paid = df[s.eq(REPO)].groupby(key)["paid_ratio"].agg(median_paid="median", avg_paid="mean")
    return out.join(paid)


def build_tables(pay, listing):
    """pay: installed PAYG accounts sold in the country; listing: every employee-customer account in the country."""
    t = {}
    em = pay[pay["is_employee"]]

    # 1. Who they are — all their accounts (any type / status), by the employee's role
    lst = listing.assign(role=listing["Employee Role"].fillna(NOT_RECORDED),
                         sold=listing["Sale Date"].notna(),
                         payg_sold=listing["Sale Date"].notna() & listing["Account Type"].eq(PAYG))
    who = lst.groupby("role").agg(employees=("Employee Id", "nunique"), accounts=("Account Id", "size"),
                                  sold=("sold", "sum"), payg_sold=("payg_sold", "sum"))
    who = who.sort_values("employees", ascending=False)
    small = who["employees"] < MIN_EMP_ROLE
    if small.sum() > 1:
        who = pd.concat([who[~small], who[small].sum().to_frame("Other roles").T])
    who.loc["All employee-customers"] = [lst["Employee Id"].nunique(), len(lst), int(lst["sold"].sum()),
                                         int(lst["payg_sold"].sum())]
    t["who"] = who.rename_axis("Employee role").reset_index()
    t["listing_stats"] = {"employees": int(lst["Employee Id"].nunique()), "accounts": len(lst),
                          "sold": int(lst["sold"].sum()), "by_type": lst["Account Type"].value_counts().to_dict()}

    # 2. Repayment against other customers, overall and within each sale year
    overall = _outcomes(pay, "group").reindex([EMP, NON_EMP])
    if em["self_sold"].any():
        overall = pd.concat([overall, _outcomes(em[em["self_sold"]].assign(group=SELF_SOLD), "group")])
    t["overall"] = overall.rename_axis("Customers").reset_index()
    yr = _outcomes(pay, ["sale_year", "group"])
    wide = yr[["sold", "repo_wo", "rate"]].unstack("group")
    t["by_year"] = wide[wide[("sold", EMP)].fillna(0) >= MIN_EMP_YEAR] if ("sold", EMP) in wide.columns else wide.iloc[0:0]

    # 3. By the employee's role and whether they are still with the company
    em = em.assign(role=em["employee_role"].where(
        em["employee_role"].map(em["employee_role"].value_counts()) >= MIN_EMP_ROLE, "Other roles"))
    t["by_role"] = _outcomes(em, "role").sort_values("sold", ascending=False).rename_axis("Employee role").reset_index()
    t["by_status"] = (_outcomes(em, "employee_status").sort_values("sold", ascending=False)
                      .rename_axis("Employee status").reset_index())
    t["stats"] = {"accounts": len(em), "customers": int(em["id_key"].nunique()),
                  "self_sold": int(em["self_sold"].sum()), "all_accounts": len(pay)}
    return t


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def _new_path(base_name, ext):
    """A new file in OUTPUT_DIR; never overwrite an earlier one."""
    path, n = os.path.join(OUTPUT_DIR, f"{base_name}.{ext}"), 2
    while os.path.exists(path):
        path, n = os.path.join(OUTPUT_DIR, f"{base_name}_{n}.{ext}"), n + 1
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--refresh", "--fresh", action="store_true",
                        help="pull fresh data from ClickHouse (saved as a new snapshot) before analysing")
    parser.add_argument("--snapshot", help="snapshot to analyse: its stamp (YYYYMMDDHHMM) or one of its file names; "
                                           "default: the latest")
    parser.add_argument("--list-snapshots", action="store_true", help="list saved snapshots and exit")
    parser.add_argument("--country", choices=COUNTRIES,
                        help="country to report on (default: one report for each country)")
    parser.add_argument("--docx", action="store_true",
                        help="also write a Word version (same content) next to each Markdown report")
    args = parser.parse_args()

    if args.list_snapshots:
        for s in extract.list_snapshots():
            print(s)
        return

    if args.refresh:
        stamp = extract.pull_snapshot()
    elif args.snapshot:
        found = re.search(r"\d{12}", os.path.basename(args.snapshot))
        if not found or found.group() not in extract.list_snapshots():
            parser.error(f"snapshot {args.snapshot} not found in {extract.DATA_DIR} (see --list-snapshots)")
        stamp = found.group()
    else:
        snaps = extract.list_snapshots()
        if snaps:
            stamp = snaps[-1]
        else:
            logger.info("No complete snapshot in %s yet — pulling from ClickHouse", extract.DATA_DIR)
            stamp = extract.pull_snapshot()

    data = extract.load_snapshot(stamp)
    snapshot_at = datetime.strptime(stamp, "%Y%m%d%H%M")
    generated_at = datetime.now()
    emp = prepare_employees(data["employees"])
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # The list, as sent to the business: every employee-customer account, both countries
    listing = data["employee_customer_accounts"]
    list_path = _new_path(f"employee_customer_accounts_{generated_at:%Y%m%d%H%M}", "csv")
    listing.to_csv(list_path, index=False, encoding="utf-8-sig", date_format="%Y-%m-%d")  # utf-8-sig: Excel
    logger.info("List written to %s (%s accounts)", list_path, len(listing))

    for country in ([args.country] if args.country else COUNTRIES):
        pay = prepare_accounts(data["customer_accounts"], emp, country)
        tables = build_tables(pay, listing[listing["Company Region"] == country])
        logger.info("Using snapshot %s: %s, %s employee-customer accounts", stamp, country, tables["stats"]["accounts"])
        meta = {
            "snapshot": stamp,
            "snapshot_at": snapshot_at,
            "generated_at": generated_at,
            "country": country.title(),
            "period": (pay["sale_date"].min(), snapshot_at),
            "min_emp_year": MIN_EMP_YEAR, "min_emp_role": MIN_EMP_ROLE,
            "list_file": os.path.basename(list_path),
        }
        out_path = _new_path(f"employee_customers_review_{country}_{generated_at:%Y%m%d%H%M}", "md")
        generator.generate(tables, meta, out_path)
        logger.info("Report written to %s", out_path)
        if args.docx:
            docx_path = os.path.splitext(out_path)[0] + ".docx"
            generator.generate(tables, meta, docx_path, fmt="docx")
            logger.info("Word version written to %s", docx_path)


if __name__ == "__main__":
    main()
