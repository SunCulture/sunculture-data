"""
Renders the tables computed by builder.py into the employee-customers review (one per country).

Reuses the content blocks and the Markdown / Word renderers of ../../02_repossesions_and_writeoffs/scripts/
generator.py (loaded under another name, read-only), so the report looks like the repossessions review:
'count (rate)' columns, heatmaps on the rate columns in Word, fonts from analysis/_templates/docx_styles.py.
Narrative sentences are generated from the numbers; review the wording before sharing.
"""
import importlib.util
import os

import pandas as pd

_RWO = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "02_repossesions_and_writeoffs",
                    "scripts", "generator.py")
_spec = importlib.util.spec_from_file_location("rwo_generator", _RWO)
rwo = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rwo)

report_sections = rwo.report_sections
title, h2, bullet, para, table = rwo.title, rwo.h2, rwo.bullet, rwo.para, rwo.table
F0, PCT, PCT1 = rwo.F0, rwo.PCT, rwo.PCT1
_rate_table, _pair_col, _np, _n_pct = rwo._rate_table, rwo._pair_col, rwo._np, rwo._n_pct

EMP, NON_EMP, SELF_SOLD = "Employee-customers", "Other customers", "Sold to themselves"
NOT_RECORDED = "Not recorded"
HEAT = ["Repossessed (% of sold)", "Written off (% of sold)", "Repo + WO (% of sold)",
        "Pending repossession (% of sold)", "In arrears (% of sold)"]


def _years(ys):
    return f"{ys[0]}–{ys[-1]}" if len(ys) > 1 else str(ys[0])


def _outcome_table(df, first, **kw):
    """Accounts sold, repossessed / written off / repo + WO / pending as 'count (rate)', % paid, arrears, complete."""
    return _rate_table(df, first, pending=True,
                       tail={"In arrears (% of sold)": _pair_col(df, "arrears", "arrears_rate"),
                             "Complete (% of sold)": _pair_col(df, "complete", "complete_rate")},
                       heat=HEAT, **kw)


# ---------------------------------------------------------------------------
# Takeaways — interpret the table, don't restate it
# ---------------------------------------------------------------------------
def _who_takeaway(t):
    ls = t["listing_stats"]
    w = t["who"].set_index("Employee role").drop(index="All employee-customers")
    top = w["employees"].idxmax()
    return (f"{F0(ls['employees'])} employees hold {F0(ls['accounts'])} accounts as customers, of which "
            f"{F0(ls['sold'])} became a sale; the rest are leads or orders that never closed. "
            f"{_n_pct(w.loc[top, 'employees'], ls['employees'])} of these employees are {top}s, so they are mostly "
            "commission sales agents buying for themselves rather than office staff.")


def _repayment_takeaway(t):
    o = t["overall"].set_index("Customers")
    e, n = o.loc[EMP], o.loc[NON_EMP]
    es = t["stats"]
    out = (f"{PCT1(e['rate'])} of employee-customers' {F0(es['accounts'])} installed PAYG accounts are repossessed or "
           f"written off, against {PCT1(n['rate'])} for other customers"
           + (" (small numbers, so read the rates with care)" if es["accounts"] < 100 else "")
           + f", with {PCT1(e['arrears_rate'])} in arrears against {PCT1(n['arrears_rate'])}. ")
    w = t["by_year"]
    if len(w) >= 2:
        gap = w[("rate", EMP)] - w[("rate", NON_EMP)]
        worse = [int(y) for y in gap.index[gap > 0.02]]  # more than 2 points above other customers
        if not worse:
            out += "Within each sale year, employee-customers are at or below other customers. "
        else:
            out += (f"Within each sale year, they are more than 2 points above other customers in only {len(worse)} of "
                    f"{len(w)} years ({', '.join(map(str, worse))}) and within 2 points or below in the rest, so much "
                    "of the overall gap may come from those years' sales. ")
    if SELF_SOLD in o.index and o.loc[SELF_SOLD, "sold"] >= 10:
        s = o.loc[SELF_SOLD]
        out += f"The {F0(s['sold'])} accounts employees sold to themselves are at {PCT1(s['rate'])}."
    return out.strip()


def _role_takeaway(t):
    out = ""
    r = t["by_role"].set_index("Employee role")
    r = r[(r["sold"] >= 20) & ~r.index.isin([NOT_RECORDED, "Other roles"])]
    if len(r) >= 2:
        hi, lo = r["rate"].idxmax(), r["rate"].idxmin()
        out += (f"{hi}s are highest ({PCT1(r.loc[hi, 'rate'])} of {F0(r.loc[hi, 'sold'])} accounts) and {lo}s "
                f"lowest ({PCT1(r.loc[lo, 'rate'])})"
                + (f", though {PCT(r.loc[lo, 'arrears_rate'])} of {lo}s' accounts are in arrears, so their rate may "
                   "rise" if r.loc[lo, "arrears_rate"] >= 0.2 else "") + ". ")
    st = t["by_status"].set_index("Employee status")
    if {"Active", "Inactive"} <= set(st.index):
        out += (f"Employees who have left are the clearest risk: {PCT1(st.loc['Inactive', 'rate'])} of their accounts "
                f"are repossessed or written off, against {PCT1(st.loc['Active', 'rate'])} for active employees, which "
                "may suggest that collection weakens once an employee leaves.")
    return out.strip() or "Too few employee-customer accounts to compare roles."


# ---------------------------------------------------------------------------
# Highlights — the bold lead is the message, the line after it the evidence
# ---------------------------------------------------------------------------
def _highlights(t):
    o = t["overall"].set_index("Customers")
    e, n = o.loc[EMP], o.loc[NON_EMP]
    ls = t["listing_stats"]
    out = [bullet(f"{F0(ls['employees'])} employees are also customers, mostly commission sales agents.",
                  f"They hold {F0(ls['accounts'])} accounts ({F0(ls['sold'])} sold); {F0(t['stats']['accounts'])} are "
                  "installed PAYG sales, the base for the repayment comparison.")]
    out.append(bullet("Employee-customers are repossessed " + ("more" if e["rate"] > n["rate"] else "less")
                      + " often than other customers.",
                      f"{PCT1(e['rate'])} against {PCT1(n['rate'])} of installed PAYG accounts sold."))
    st = t["by_status"].set_index("Employee status")
    if {"Active", "Inactive"} <= set(st.index):
        out.append(bullet("Employees who have left are the highest risk.",
                          f"{PCT1(st.loc['Inactive', 'rate'])} of their accounts repossessed or written off, against "
                          f"{PCT1(st.loc['Active', 'rate'])} for active employees."))
    return out


# ---------------------------------------------------------------------------
# Report content — edit wording / structure here
# ---------------------------------------------------------------------------
def build_report(t, meta):
    country = meta["country"]
    blocks = [title(f"Employees Who Are Also Customers — {country}")]
    if not t["stats"]["accounts"]:
        blocks += [h2("Key Highlights"),
                   bullet("No employee-customers.", f"No {country} customers match an employee's ID number.")]
    else:
        who = t["who"].rename(columns={"employees": "Employee-customers", "accounts": "Accounts (any status)",
                                       "sold": "Sold", "payg_sold": "PAYG sold"})
        w = t["by_year"]
        by_year = pd.DataFrame({
            "Sale year": [str(int(y)) for y in w.index],
            "Employee-customer accounts sold": w[("sold", EMP)].values,
            "Employee-customers: Repo + WO (% of sold)": [_np(n, r) for n, r in zip(w[("repo_wo", EMP)], w[("rate", EMP)])],
            "Other customers: Repo + WO (% of sold)": [_np(n, r) for n, r in
                                                       zip(w[("repo_wo", NON_EMP)], w[("rate", NON_EMP)])]})
        blocks += [h2("Key Highlights"), *_highlights(t)]
        blocks += [
            h2("Section 1: Who They Are"),
            table(who, formats={c: F0 for c in who.columns if c != "Employee role"},
                  title="Employee-customers and their accounts by the employee's role",
                  note=f"Every account they hold, any type or status; the full list is {meta['list_file']}."),
            para("Takeaway:", _who_takeaway(t)),
            h2("Section 2: Repayment Against Other Customers"),
            _outcome_table(t["overall"], "Customers", title="Employee-customers against other customers",
                           note="Installed PAYG accounts sold."),
        ]
        if len(by_year):
            blocks.append(table(by_year, formats={"Employee-customer accounts sold": F0},
                                title="Repo + WO rate by year of sale — employee-customers against other customers",
                                note=f"Sale years with {meta['min_emp_year']}+ employee-customer accounts."))
        blocks += [
            para("Takeaway:", _repayment_takeaway(t)),
            h2("Section 3: By Role and Employee Status"),
            _outcome_table(t["by_role"], "Employee role", title="Employee-customers by the employee's role"),
            _outcome_table(t["by_status"], "Employee status", title="Employee-customers by employee status"),
            para("Takeaway:", _role_takeaway(t)),
        ]

    blocks += report_sections.methodology([
        ("Employee-customers", "accounts whose identification_number matches an employee's identificationNumber in "
                               "amt.employees (latest record; one employee per ID number, the most recently created; "
                               "IDs of 5 characters or fewer left out). Employees include commission sales agents"),
        ("Role / status", "the employee's primary role (amt.view_types) and status (Active / Inactive) in AMT"),
        ("Repayment comparison", "installed PAYG accounts with a sale date (a completed installation job sheet: "
                                 "jsf_date, jsf_type INSTALLATION, engineer_recommendation Installed), against all "
                                 "other installed PAYG accounts in the country"),
        ("Outcomes", "status today: Repossession, Write Off, Pending (Pending Repossession / Repossession On Hold), "
                     "Arrears, Complete (Complete / Over Paid); shares of accounts sold"),
        ("% paid at repossession", "Total_Paid ÷ Total_Price on the repossessed accounts; median / average"),
        ("Sold to themselves", "the employee is also the selling agent (salesAgents) on the account"),
        ("List", f"{meta['list_file']}: every employee-customer account with names and ID numbers (git-ignored; "
                 "share with care)"),
        ("Data", f"ClickHouse snapshot {meta['snapshot_at']:%d %b %Y %H:%M} ({meta['snapshot']}); ID numbers hashed "
                 "for the comparison"),
    ])
    blocks += report_sections.report_details(date=meta["generated_at"], period=meta["period"])
    return blocks


def generate(t, meta, out_path, fmt="md"):
    blocks = rwo._number_tables(build_report(t, meta))
    return rwo.render_docx(blocks, out_path) if fmt == "docx" else rwo.render_markdown(blocks, out_path)
