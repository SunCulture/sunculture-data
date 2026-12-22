"""
Repossessions & Write-offs review — one report per country (Kenya, Uganda).

Data comes from extract.py (queries, snapshots); this file cleans it, computes every table used in the report, then
hands them to generator.py which writes the report into ../output/ with a YYYYMMDDHHMM suffix.

Usage (from the repo root):
    python analysis/02_repossesions_and_writeoffs/scripts/builder.py                    # both countries, latest snapshot
    python analysis/02_repossesions_and_writeoffs/scripts/builder.py --country kenya
    python analysis/02_repossesions_and_writeoffs/scripts/builder.py --docx             # also a Word version
    python analysis/02_repossesions_and_writeoffs/scripts/builder.py --fresh            # pull fresh first (or --refresh)
    python analysis/02_repossesions_and_writeoffs/scripts/builder.py --snapshot 202611091500
    python analysis/02_repossesions_and_writeoffs/scripts/builder.py --list-snapshots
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
CURRENCY = {"kenya": "KES", "uganda": "UGX"}
REPO = "Repossession"
WRITE_OFF = "Write Off"
STATUSES = [REPO, WRITE_OFF]

QUARTER_FROM = 2022        # quarter tables (of sale and of the event) start here; earlier ones are one row
MIN_DATE_COVERAGE = 0.2    # below this share of cases with an event date, the trend tables are not shown
# Rate tables only rank groups with enough sold accounts for a rate to be meaningful
MIN_AGENT_SOLD = 50
MIN_STL_SOLD = 200
MIN_RSM_SOLD = 200
SALE_AGE_MAX = 4           # write-offs by years since sale: 0 (same year) ... 4+
MIN_PRODUCT_SOLD = 200
TOP_N = 15
NOT_RECORDED = "Not recorded"
CASH, PAYG = "CASH", "PAYG"
AFTER, BEFORE = "After installation", "Before installation"
# Credit-score ranges (creditScore runs 0-1); 0 exactly is kept apart as it may be a placeholder
CREDIT_EDGES = [0.1, 0.2, 0.3, 0.4, 0.5]
CREDIT_RANGES = ["0 (exactly)", "0 - 0.1", "0.1 - 0.2", "0.2 - 0.3", "0.3 - 0.4", "0.4 - 0.5", "> 0.5", "Missing"]


# ---------------------------------------------------------------------------
# Cleaning
# ---------------------------------------------------------------------------
def _norm(text):
    return re.sub(r"\s+", " ", re.sub(r"[-_]", " ", str(text))).strip().lower()


def repo_reason_group(reason):
    if pd.isna(reason) or not str(reason).strip():
        return NOT_RECORDED
    r = _norm(reason)
    if "auto created" in r:
        return "Auto-created from arrears status"
    if "arrears" in r:
        return "Customer in arrears"
    return r.capitalize()


def write_off_reason_group(reason):
    if pd.isna(reason) or not str(reason).strip():
        return NOT_RECORDED
    r = _norm(reason)
    for key, label in [("unco", "Uncooperative client"), ("untraceable", "Client untraceable"),
                       ("rechable", "Client unreachable"), ("reachable", "Client unreachable"),
                       ("relocated", "Client relocated"), ("insecure", "Insecure area")]:
        if key in r:
            return label
    return r.capitalize()


def credit_band(score):
    if pd.isna(score):
        return "Missing"
    return "Zero" if score == 0 else "Scored"


def credit_range(score):
    """Same ranges as accounts_sold_base.sql: (lower, upper], with 0 exactly and missing kept apart."""
    if pd.isna(score):
        return "Missing"
    if score == 0:
        return "0 (exactly)"
    lower = 0
    for edge in CREDIT_EDGES:
        if score <= edge:
            return f"{lower:g} - {edge:g}"
        lower = edge
    return f"> {CREDIT_EDGES[-1]:g}"


def _quarter_label(dates, year_from):
    q = dates.dt.year.astype("Int64").astype(str) + " Q" + dates.dt.quarter.astype("Int64").astype(str)
    return q.where(dates.dt.year >= year_from, f"Before {year_from}").where(dates.notna())


def _event_date(df):
    """When the account was repossessed (repossessionDate, else when the repossession record was created) or
    written off (writeOffDate)."""
    repo_date = df["repossessionDate"].fillna(df["Repossession_created_at"])
    return repo_date.where(df["status"] == REPO, df["writeOffDate"])


def prepare(accounts, base, customers, country):
    """PAYG accounts only: cash sales are not repossessed or written off in the normal course."""
    df = accounts[(accounts["companyRegion"] == country) & (accounts["accountType"] == PAYG)].copy()
    df["status"] = df["status"].replace({"REPOSSESSION": REPO})
    df["sale_year"] = df["sale_date"].dt.year.astype("Int64")
    df["quarter"] = _quarter_label(df["sale_date"], QUARTER_FROM)
    df["event_date"] = _event_date(df)
    df["repo_reason"] = df["repossessions_reason"].map(repo_reason_group)
    df["wo_reason"] = df["writeOffReason"].map(write_off_reason_group)
    df["credit_band"] = df["creditScore"].map(credit_band)
    df["credit_range"] = df["creditScore"].map(credit_range)
    df["employeePrimaryRole"] = df["employeePrimaryRole"].replace("", pd.NA)
    # Share of the price paid when the account was repossessed / written off
    df["paid_ratio"] = df["Total_Paid"] / df["Total_Price"].where(df["Total_Price"] > 0)
    # Installed = a completed installation job sheet (same rule as accounts_sold_base.sql)
    df["installed"] = (df["jsf_date"].notna() & df["jsf_type"].eq("INSTALLATION")
                       & df["engineer_recommendation"].eq("Installed"))
    df["stage"] = np.where(df["installed"], AFTER, BEFORE)
    for col in ("region", "supervisor_name", "RSM"):
        df[col] = df[col].astype("string").str.strip().replace("", pd.NA).fillna(NOT_RECORDED)

    base = base[base["companyRegion"] == country].copy()
    base["stage"] = np.where(base["installed"] == 1, AFTER, BEFORE)
    base["sale_year"] = base["sale_year"].astype("Int64")
    base["repo_wo"] = base["repossessed"] + base["written_off"]
    base["credit_score_band"] = base["credit_range"].map(
        lambda r: "Missing" if r == "Missing" else "Zero" if r == "0 (exactly)" else "Scored")
    for col in ("region", "supervisor_name", "rsm", "role"):
        base[col] = base[col].astype("string").str.strip().replace("", pd.NA).fillna(NOT_RECORDED)
    df["role"] = df["employeePrimaryRole"].fillna(NOT_RECORDED)

    cust =customers[customers["companyRegion"] == country].copy()
    cust["status"] = cust["status"].replace({"REPOSSESSION": REPO})
    cust["event_date"] = _event_date(cust)
    cust["is_refurb"] = cust["isRefurb"].eq(1)
    return df, base, cust


# ---------------------------------------------------------------------------
# Analysis tables
# ---------------------------------------------------------------------------
# Each report section covers one kind of case: repossessions (Section 1) or write-offs (Section 2).
# key = column prefix, count / rate = columns in the sold base (see _rates)
KINDS = {REPO: {"key": "repo", "count": "repossessed", "rate": "repo_rate"},
         WRITE_OFF: {"key": "wo", "count": "written_off", "rate": "wo_rate"}}


def _status_counts(df, keys):
    """Repossession / write-off counts per group (from the account-level data)."""
    g = pd.crosstab([df[k] for k in keys] if len(keys) > 1 else df[keys[0]], df["status"])
    g = g.reindex(columns=STATUSES, fill_value=0)
    g["Total"] = g.sum(axis=1)
    return g


def _rates(base, keys, paid=None, paid_key=None):
    """Sold accounts and repossession / write-off / pending rates per group (from the sold base). With `paid`
    (the repossessed / written-off accounts), adds the median and average share of the price paid at repossession
    (repo_median / repo_avg) and at write-off (wo_median / wo_avg) per group, grouping the accounts on `paid_key`
    (default: the same keys)."""
    g = base.groupby(keys)[["sold", "repossessed", "written_off", "repo_wo", "pending", "complete", "active"]].sum()
    g["repo_rate"] = g["repossessed"] / g["sold"]
    g["wo_rate"] = g["written_off"] / g["sold"]
    g["rate"] = g["repo_wo"] / g["sold"]
    g["pending_rate"] = g["pending"] / g["sold"]
    g["active_share"] = g["active"] / g["sold"]
    g["complete_share"] = g["complete"] / g["sold"]
    if paid is not None:
        for status, spec in KINDS.items():
            g = g.join(_paid_stats(paid, paid_key or keys[0], status, spec["key"]))
    return g


def _paid_stats(df, key, status=REPO, prefix="repo"):
    """Median and average Total_Paid ÷ Total_Price of the accounts with `status` per `key` value."""
    r = df[df["status"] == status]
    return r.groupby(key)["paid_ratio"].agg(**{f"{prefix}_median": "median", f"{prefix}_avg": "mean"})


def _quarter_text(period, current):
    return f"{period.year} Q{period.quarter}" + (" (to date)" if period == current else "")


def _trend(df, key, index):
    """Repossessions and write-offs per `key` value, with their amounts, the change on the row before and the
    share of the price paid."""
    g = _status_counts(df, [key]).reindex(index, fill_value=0)
    g["amount_repo"] = df[df["status"] == REPO].groupby(key)["repossession_amount"].sum().reindex(index).fillna(0)
    g["amount_wo"] = df[df["status"] == WRITE_OFF].groupby(key)["writeoffs_amount"].sum().reindex(index).fillna(0)
    for status, spec in KINDS.items():
        g[f"{spec['key']}_change"] = g[status].pct_change().replace([np.inf, -np.inf], np.nan)
        g = g.join(_paid_stats(df, key, status, spec["key"]))
    return g


def _buy_back(cust, case_ids):
    """Repossessed / written-off customers (the accounts in `case_ids`) who opened another account after the event,
    matched on customerId, phone number or ID number (any one)."""
    bad = cust[cust["account_id"].isin(case_ids) & cust["event_date"].notna()]
    hits = []
    for key in ("customerId", "phone_key", "id_key"):
        a = cust[cust[key].notna()]
        m = bad[bad[key].notna()][["account_id", key, "event_date", "status", "device_id"]].merge(
            a[["account_id", key, "accountType", "status", "category", "is_refurb", "createdAt", "sale_date",
               "device_id"]], on=key, suffixes=("", "_new"))
        hits.append(m[(m["account_id"] != m["account_id_new"]) & (m["createdAt"] > m["event_date"])]
                    .assign(matched_on=key))
    h = pd.concat(hits).drop_duplicates(["account_id", "account_id_new"])
    # One row per later account, kept against the most recent repossession / write-off before it
    later = h.sort_values("event_date").groupby("account_id_new").tail(1).copy()
    later["days"] = (later["createdAt"] - later["event_date"]).dt.days
    later["sold"] = later["sale_date"].notna()
    later["unit"] = np.where(later["is_refurb"], "Refurb", "New")
    return bad, h, later


def _ranked(g, spec, min_sold, label):
    """Top groups by number of cases and, among groups with `min_sold`+ accounts sold, by rate."""
    c, r = spec["count"], spec["rate"]
    g = g[g.index != NOT_RECORDED]
    with_cases = g[g[c] > 0]
    eligible = g[g["sold"] >= min_sold]
    return {"volume": with_cases.sort_values(c, ascending=False).head(TOP_N).rename_axis(label).reset_index(),
            "rate": (eligible[eligible[c] > 0].sort_values([r, c], ascending=False).head(TOP_N)
                     .rename_axis(label).reset_index()),
            "median_rate": eligible[r].median(), "eligible": len(eligible),
            "top5_share": with_cases[c].nlargest(5).sum() / with_cases[c].sum() if len(with_cases) else np.nan}


def _kind_tables(status, df, groups, current):
    """The tables that rank or count one kind of case (repossessions or write-offs)."""
    spec = KINDS[status]
    c, r = spec["count"], spec["rate"]
    cases = df[df["status"] == status]
    k = {"cases": len(cases)}

    k["region"] = groups["region"].sort_values(c, ascending=False).rename_axis("Region").reset_index()
    k["rsm"] = _ranked(groups["rsm"], spec, MIN_RSM_SOLD, "RSM")
    k["stl"] = _ranked(groups["stl"], spec, MIN_STL_SOLD, "STL")
    k["agents"] = _ranked(groups["agents"], spec, MIN_AGENT_SOLD, "salesAgents")
    roles = groups["roles"].copy()
    roles["share_of_cases"] = roles[c] / roles[c].sum()
    roles["share_of_sales"] = roles["sold"] / roles["sold"].sum()
    k["roles"] = roles[roles[c] > 0].sort_values(c, ascending=False).head(8).rename_axis("Role").reset_index()
    prod = groups["product"]
    k["product"] = _ranked(prod, spec, MIN_PRODUCT_SOLD, "Product")
    k["product_share_top"] = prod[c].nlargest(3).sum() / prod[c].sum() if prod[c].sum() else np.nan

    # Reasons
    col = "repo_reason" if status == REPO else "wo_reason"
    k["reasons"] = _reason_table(cases, col)
    k["reason_coverage"] = (cases[col] != NOT_RECORDED).mean() if len(cases) else np.nan

    # Repeat purchases — customers repossessed / written off (this kind) who came back
    bad, hits, later = groups["buy_back"]
    bad, hits, later = bad[bad["status"] == status], hits[hits["status"] == status], later[later["status"] == status]
    rows = []
    for acc_type in (CASH, PAYG):
        for unit in ("New", "Refurb"):
            g = later[(later["accountType"] == acc_type) & (later["unit"] == unit)]
            rows.append({"Account type": acc_type.title() if acc_type == CASH else acc_type, "Unit": unit,
                         "later": len(g), "sold": int(g["sold"].sum())})
    bb = pd.DataFrame(rows)
    other = later[~later["accountType"].isin([CASH, PAYG])]
    if len(other):
        bb.loc[len(bb)] = ["Other", "–", len(other), int(other["sold"].sum())]
    bb["sold_share"] = bb["sold"] / bb["sold"].sum() if bb["sold"].sum() else np.nan
    k["buy_back"] = {"customers": int(bad["account_id"].nunique()), "came_back": int(hits["account_id"].nunique()),
                     "later_accounts": len(later), "later_sold": int(later["sold"].sum()),
                     "median_days": later["days"].median()}
    k["buy_back_table"] = bb

    # Credit score — rate by band within each sale year, as the score mix differs a lot by year
    bands = ["Scored", "Zero", "Missing"]
    years = groups["years"]
    big_years = years.index[years["sold"] >= 1000]
    k["credit_rate_by_year"] = (groups["credit_year"][r].unstack("credit_score_band")
                                .reindex(index=big_years, columns=bands).rename_axis("Sale year").reset_index())

    # Months of the last 12 (full months) with at least one case — write-offs are booked in batches
    dated = cases[cases["event_date"].notna()]
    months = pd.period_range(current - 12, current - 1, freq="M")
    per_month = dated["event_date"].dt.to_period("M").value_counts().reindex(months, fill_value=0)
    k["active_months"] = [p.strftime("%b %Y") for p in per_month.index[per_month > 0]]
    return k


def build_tables(df, base, cust, current):
    t = {}

    # Stage — before vs after installation, on all PAYG accounts
    stage = _rates(base, ["stage"], paid=df).reindex([AFTER, BEFORE])
    total = _rates(base.assign(stage="All PAYG accounts"), ["stage"], paid=df.assign(stage="All PAYG accounts"))
    stage = pd.concat([stage, total])
    amounts = df.assign(repo_amt=df["repossession_amount"].where(df["status"] == REPO),
                        wo_amt=df["writeoffs_amount"].where(df["status"] == WRITE_OFF))
    amt = amounts.groupby("stage")[["repo_amt", "wo_amt"]].sum()
    amt.loc["All PAYG accounts"] = amt.sum()
    stage = stage.join(amt)
    for spec in KINDS.values():
        stage[f"{spec['key']}_share"] = stage[spec["count"]] / stage.loc["All PAYG accounts", spec["count"]]
    t["stage"] = stage.rename_axis("Stage").reset_index()
    t["stage_no_sale_date"] = int(df["sale_date"].isna().sum())
    t["stage_before_undated"] = {}
    for s in STATUSES:
        before = df[(df["stage"] == BEFORE) & (df["status"] == s)]
        t["stage_before_undated"][s] = before["event_date"].isna().mean() if len(before) else np.nan

    # Every table from here on: accounts repossessed / written off after installation, against installed sales.
    # The trend's "% of that year's sales" keeps all PAYG sales: recent sales are often not installed yet.
    sold_by_year = base.groupby("sale_year")["sold"].sum()
    df = df[df["installed"]].copy()
    base = base[base["installed"] == 1].copy()

    # Overview of the after-installation picture (used by the takeaways)
    t["overview"] = _rates(base.assign(all="all"), ["all"], paid=df.assign(all="all")).iloc[0].copy()
    t["counts"] = {"accounts": len(df), "repo": int((df["status"] == REPO).sum()),
                   "wo": int((df["status"] == WRITE_OFF).sum()), "no_sale_date": int(df["sale_date"].isna().sum())}

    # Trend — by when the account was repossessed / written off: by year and by quarter
    t["date_coverage"] = {s: df.loc[df["status"] == s, "event_date"].notna().mean() if (df["status"] == s).any()
                          else np.nan for s in STATUSES}
    dated = df[df["event_date"].notna()].copy()
    dated["year"] = dated["event_date"].dt.year
    years = list(range(int(dated["year"].min()), current.year + 1)) if len(dated) else []
    yt = _trend(dated, "year", years)
    # Cases in the year against the PAYG accounts sold in that same year (a ratio, not a cohort rate: the cases
    # come from sales of any year; the sale-year tables have the rate per cohort)
    yt["sold"] = sold_by_year.reindex(yt.index).astype(float)
    yt["repo_vs_sales"] = yt[REPO] / yt["sold"]
    yt["wo_vs_sales"] = yt[WRITE_OFF] / yt["sold"]
    if len(dated):
        first = dated["event_date"].min()
        full_from = first.year if first.month == 1 else first.year + 1
        full = (yt.index > full_from) & (yt.index < current.year)
        for spec in KINDS.values():
            yt[f"{spec['key']}_change"] = yt[f"{spec['key']}_change"].where(full)
    t["yearly"] = yt.rename(index=lambda y: f"{y} (to date)" if y == current.year else str(y))
    # When the accounts behind each year's cases were sold: years between sale and the event (0 = same year, 4 = 4+)
    t["sale_age"] = {}
    for s in STATUSES:
        d = dated[(dated["status"] == s) & dated["sale_year"].notna()]
        gap = (d["year"] - d["sale_year"]).astype(int)
        ct = pd.crosstab(d["year"], gap.clip(lower=0, upper=SALE_AGE_MAX)).reindex(
            columns=range(SALE_AGE_MAX + 1), fill_value=0)
        ct.index = [f"{y} (to date)" if y == current.year else str(y) for y in ct.index]
        t["sale_age"][s] = {"table": ct, "median_years": gap.median() if len(d) else np.nan}
    cur_q = current.asfreq("Q")
    dated["q"] = dated["event_date"].dt.to_period("Q")
    quarters = pd.period_range(pd.Period(f"{QUARTER_FROM}Q1", "Q") - 1, cur_q, freq="Q")  # extra one for the change
    qt = _trend(dated, "q", quarters).iloc[1:]
    for spec in KINDS.values():
        qt.loc[cur_q, f"{spec['key']}_change"] = np.nan  # the current quarter is only part-way through
    qt.index = [_quarter_text(p, cur_q) for p in qt.index]
    t["quarterly"] = qt

    # Cohorts — accounts sold each year / quarter and what has happened to them since
    q = base.copy()
    q["quarter"] = np.where(q["sale_year"] < QUARTER_FROM, f"Before {QUARTER_FROM}",
                            q["sale_year"].astype(str) + " Q" + q["sale_quarter"].astype(str))
    qr = _rates(q, ["quarter"], paid=df)
    order = ([f"Before {QUARTER_FROM}"] if f"Before {QUARTER_FROM}" in qr.index else []) + \
        sorted(i for i in qr.index if not i.startswith("Before"))
    t["by_quarter"] = qr.reindex(order).rename_axis("Sale quarter").reset_index()
    by_year = _rates(base, ["sale_year"], paid=df)
    by_year = by_year[by_year["sold"] > 0]
    by_year.index = [f"{y} (to date)" if y == current.year else str(y) for y in by_year.index]
    t["by_year"] = by_year.rename_axis("Sale year").reset_index()

    # Groups shared by both kinds of case; each kind ranks them on its own count / rate (_kind_tables)
    names = df.groupby("salesAgents").agg(
        name=("employee_name", lambda s: s.mode().iat[0] if s.notna().any() else "Unknown"),
        role=("employeePrimaryRole", lambda s: s.mode().iat[0] if s.notna().any() else NOT_RECORDED))
    df["rsm"] = df["RSM"]
    groups = {
        "region": _rates(base, ["region"], paid=df),
        "rsm": _rates(base, ["rsm"], paid=df),
        "stl": _rates(base, ["supervisor_name"], paid=df),
        "agents": _rates(base, ["salesAgents"], paid=df).join(names, how="inner"),
        "roles": _rates(base, ["role"], paid=df),
        "product": _rates(base, ["product"], paid=df),
        "buy_back": _buy_back(cust, set(df["account_id"])),
        "credit_year": _rates(base, ["sale_year", "credit_score_band"]),
        "years": _rates(base, ["sale_year"]),
    }
    t["show_region"] = bool((groups["region"].index != NOT_RECORDED).any())

    # Credit score — where accounts in each score range have ended up (status today), as a share of sold
    cr = _rates(base, ["credit_range"], paid=df).reindex(CREDIT_RANGES).dropna(subset=["sold"])
    t["credit_summary"] = cr.rename_axis("Score (range)").reset_index()

    t["kinds"] = {s: _kind_tables(s, df, groups, current) for s in STATUSES}
    return t


def _reason_table(sub, col, top=10):
    """Accounts per recorded reason, their share and the median share of the price paid on those accounts."""
    counts = sub[col].value_counts()
    recorded = counts.drop(NOT_RECORDED, errors="ignore")
    paid = sub.groupby(col)["paid_ratio"]
    out = pd.DataFrame({"Accounts": recorded, "Share of recorded": recorded / recorded.sum(),
                        "Median % paid": paid.median().reindex(recorded.index),
                        "Avg. % paid": paid.mean().reindex(recorded.index)})
    head = out.head(top).copy()
    if len(out) > top:
        rest = out.iloc[top:]
        rest_paid = sub.loc[sub[col].isin(rest.index), "paid_ratio"]
        head.loc["All others"] = [rest["Accounts"].sum(), rest["Share of recorded"].sum(), rest_paid.median(),
                                  rest_paid.mean()]
    return head.rename_axis("Reason").reset_index()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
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
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    for country in ([args.country] if args.country else COUNTRIES):
        df, base, cust = prepare(data["repossesion_and_writeoffs"], data["accounts_sold_base"],
                                 data["customer_accounts"], country)
        logger.info("Using snapshot %s: %s, %s accounts repossessed / written off", stamp, country, len(df))
        tables = build_tables(df, base, cust, pd.Period(snapshot_at, "M"))
        meta = {
            "snapshot": stamp,
            "snapshot_at": snapshot_at,
            "generated_at": generated_at,
            "country": country.title(),
            "currency": CURRENCY[country],
            "period": (datetime(int(base.loc[base["sold"] > 0, "sale_year"].min()), 1, 1), snapshot_at),
            "quarter_from": QUARTER_FROM, "min_date_coverage": MIN_DATE_COVERAGE,
            "min_agent_sold": MIN_AGENT_SOLD, "min_stl_sold": MIN_STL_SOLD, "min_rsm_sold": MIN_RSM_SOLD,
            "min_product_sold": MIN_PRODUCT_SOLD,
        }
        # Every run is a new file so drafts can be compared; never overwrite an earlier one
        base_name = f"repossessions_and_writeoffs_review_{country}_{generated_at:%Y%m%d%H%M}"
        out_path = os.path.join(OUTPUT_DIR, f"{base_name}.md")
        n = 2
        while os.path.exists(out_path):
            out_path = os.path.join(OUTPUT_DIR, f"{base_name}_{n}.md")
            n += 1
        generator.generate(tables, meta, out_path)
        logger.info("Report written to %s", out_path)
        if args.docx:
            docx_path = os.path.splitext(out_path)[0] + ".docx"
            generator.generate(tables, meta, docx_path, fmt="docx")
            logger.info("Word version written to %s", docx_path)


if __name__ == "__main__":
    main()
