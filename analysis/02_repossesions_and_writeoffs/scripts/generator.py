"""
Renders the tables computed by builder.py into the review (one per country).

The report content (headings, bullets, tables, wording) is assembled once by
build_report(); render_markdown() only lays it out, so a Word renderer can be
added once the content is agreed. Definitions live in the Methodology section;
table notes stay short and the takeaways carry the interpretation.

Narrative sentences are generated from the numbers, so re-running on a newer
snapshot updates the text as well as the tables. Review the wording before sharing.
"""
import os
import re
import sys

import pandas as pd
from docx import Document
from docx.enum.section import WD_ORIENT
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

# Shared report sections (methodology, report details) and Word fonts — analysis/_templates/
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "_templates"))
import docx_styles  # noqa: E402
import report_sections  # noqa: E402

# Word styling (same palette as the other analysis reports); landscape, as several tables are wide
HEADER_FILL = "1F3864"
ALT_FILL = "F5F8FC"
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
HEAT_LOW, HEAT_HIGH = (0xFF, 0xFF, 0xFF), (0xF8, 0x69, 0x6B)  # heatmap: white (lowest) -> red (highest)
MARGIN_CM = 1.5
PAGE_WIDTH_CM = 29.7 - 2 * MARGIN_CM  # A4 landscape

F0 = "{:,.0f}".format
PCT = "{:.0%}".format
PCT1 = "{:.1%}".format
CHANGE = "{:+.0%}".format
REPO, WRITE_OFF = "Repossession", "Write Off"
AFTER, BEFORE, ALL = "After installation", "Before installation", "All PAYG accounts"
MIN_QUARTER_SOLD = 500   # quarters compared in the takeaway need this many accounts sold
MATURE_MONTHS = 12       # ... and this many months since the quarter ended
MIN_REPEAT_SALES = 10    # fewer repeat sales than this are described, not interpreted


def MILLIONS(v):
    return f"{v / 1e6:,.1f}m"


# ---------------------------------------------------------------------------
# Content blocks
# ---------------------------------------------------------------------------
def _fmt(value, fmt):
    if value is None or (isinstance(value, float) and pd.isna(value)) or value is pd.NA:
        return "–"
    return fmt(value) if fmt else str(value)


def title(text):
    return {"type": "title", "text": text}


def h2(text):
    return {"type": "h2", "text": text}


def h3(text):
    return {"type": "h3", "text": text}


def label(text):
    """A bold line on its own, e.g. to group the highlights."""
    return {"type": "label", "text": text}


def bullet(lead, text):
    return {"type": "bullet", "lead": lead, "text": text}


def para(lead, text):
    return {"type": "para", "lead": lead, "text": text}


def table(df, formats=None, note=None, header=True, text_cols=1, title=None, heat=None):
    """A table with every value already formatted as text; the first `text_cols` columns are left-aligned.
    Titled tables are numbered by section ('Table 3.2' = the second titled table in Section 3).
    `heat` = the columns to shade as a heatmap in Word (default: rate-type columns, see _is_heat_col)."""
    formats = formats or {}
    cells = [[_fmt(row[c], formats.get(c)) for c in df.columns] for _, row in df.iterrows()]
    return {"type": "table", "columns": [str(c) for c in df.columns], "rows": cells,
            "note": note, "header": header, "text_cols": text_cols, "title": title, "heat": heat}




SOLD_COL = "Accounts sold"
PAID_COMBO = "Median / avg. % paid at repossession"
# (count, rate, column) — shown as one column, '2,179 (23.1%)'
RATE_PAIRS = [("repossessed", "repo_rate", "Repossessed (% of sold)"),
              ("written_off", "wo_rate", "Written off (% of sold)"),
              ("repo_wo", "rate", "Repo + WO (% of sold)")]
PENDING_PAIR = ("pending", "pending_rate", "Pending repossession (% of sold)")


def _np(n, p, pfmt=PCT1):
    """'2,179 (23.1%)': the count with its rate in brackets."""
    if n is None or pd.isna(n):
        return "–"
    return f"{F0(n)} ({pfmt(p)})" if p is not None and pd.notna(p) else F0(n)


def _pair_col(df, n, p, pfmt=PCT1):
    return [_np(a, b, pfmt) for a, b in zip(df[n], df[p])]


def _paid_col(df, med="median_paid", avg="avg_paid"):
    """'17% / 21%': median and average share of the price paid at repossession (or write-off)."""
    return [f"{PCT(m)} / {PCT(a)}" if pd.notna(m) else "–" for m, a in zip(df[med], df[avg])]


def _rate_table(df, first, extra=(), pending=False, lead=None, tail=None, **kw):
    """Accounts sold, then repossessed / written off / repo + WO (/ pending) as 'count (rate)', then % paid.
    `lead` / `tail` = extra already-formatted columns placed right after the labels / at the end."""
    out = df[[first, *extra]].copy()
    for name, values in (lead or {}).items():
        out[name] = values
    out[SOLD_COL] = df["sold"]
    for n, p, label in RATE_PAIRS + ([PENDING_PAIR] if pending else []):
        out[label] = _pair_col(df, n, p)
    if "median_paid" in df.columns:
        out[PAID_COMBO] = _paid_col(df)
    for name, values in (tail or {}).items():
        out[name] = values
    return table(out, formats={SOLD_COL: F0}, text_cols=1 + len(extra), **kw)


def _span(lo, hi, fmt=PCT1):
    """'17.3%–22.4%', or just '17.3%' when both ends round the same."""
    return fmt(lo) if fmt(lo) == fmt(hi) else f"{fmt(lo)}–{fmt(hi)}"


def _n_pct(n, total):
    """'53 (2.4%)' — the count first, the share of `total` in brackets."""
    return f"{F0(n)} ({PCT1(n / total) if total else '–'})"


# ---------------------------------------------------------------------------
# One spec per kind of case: Section 1 = repossessions, Section 2 = write-offs
# ---------------------------------------------------------------------------
SPEC = {
    REPO: {"status": REPO, "key": "repo", "count": "repossessed", "rate": "repo_rate", "num": 1,
           "title": "Repossessions", "noun": "Repossession", "nouns": "repossessions", "done": "repossessed",
           "who": "Repossessed", "col": "Repossessed (% of sold)", "paid_col": "Median / avg. % paid at repossession",
           "amount": "amount_repo", "amount_col": "Amount repossessed", "stage_amt": "repo_amt", "pending": True,
           "stage": True, "vs_sales": True},
    WRITE_OFF: {"status": WRITE_OFF, "key": "wo", "count": "written_off", "rate": "wo_rate", "num": 2,
                "title": "Write-offs", "noun": "Write-off", "nouns": "write-offs", "done": "written off",
                "who": "Written-off", "col": "Written off (% of sold)", "paid_col": "Median / avg. % paid at write-off",
                "amount": "amount_wo", "amount_col": "Amount written off", "stage_amt": "wo_amt", "pending": False,
                # Write-offs happen after installation: no before / after table, and each year's write-offs are
                # broken down by when the accounts were sold rather than set against that year's sales
                "stage": False, "vs_sales": False},
}
MIN_CASES = 10           # fewer cases of a kind than this: its section is not broken down
MIN_REGION_SOLD = 1000   # regions compared in the takeaways need this many installed accounts sold
REACH_REASONS = {"Uncooperative client", "Wrong coordinates", "Client untraceable", "Client unreachable",
                 "Client relocated"}


def _med(k):
    return f"{k['key']}_median", f"{k['key']}_avg"


def _paid(row, k):
    """'a median 17% (average 21%) of the price' — empty when unknown."""
    med, avg = _med(k)
    if pd.isna(row.get(med)):
        return ""
    tail = f" (average {PCT(row[avg])})" if pd.notna(row.get(avg)) else ""
    return f"a median {PCT(row[med])}{tail} of the price"


def _kind_table(df, first, k, extra=(), lead=None, tail=None, pending=False, **kw):
    """Accounts sold, then this kind's 'count (rate)' (and pending repossession), then % paid."""
    out = df[[first, *extra]].copy()
    for name, values in (lead or {}).items():
        out[name] = values
    out[SOLD_COL] = df["sold"]
    out[k["col"]] = _pair_col(df, k["count"], k["rate"])
    if pending:
        out[PENDING_PAIR[2]] = _pair_col(df, "pending", "pending_rate")
    med, avg = _med(k)
    if med in df.columns:
        out[k["paid_col"]] = _paid_col(df, med, avg)
    for name, values in (tail or {}).items():
        out[name] = values
    return table(out, formats={SOLD_COL: F0}, text_cols=1 + len(extra), **kw)


def _change(df, k):
    """Change on the period before, left out when that period had fewer than MIN_CASES cases."""
    return df[f"{k['key']}_change"].where(df[k["status"]].shift(1) >= MIN_CASES)


def _year_table(y, k, cur, **kw):
    share = "% of that year's PAYG sales"
    y = y[y[k["status"]].cumsum() > 0]  # from the first year with a case
    out = pd.DataFrame(index=y.index)
    if k["vs_sales"]:
        out["PAYG accounts sold that year"] = y["sold"]
        out[f"{k['done'].capitalize()} ({share})"] = _pair_col(y, k["status"], f"{k['key']}_vs_sales")
    else:
        out[k["done"].capitalize()] = y[k["status"]].map(F0)
    out["Change on previous year"] = _change(y, k).where(y[f"{k['key']}_change"].notna())
    out[f"{k['amount_col']} ({cur})"] = y[k["amount"]]
    out[k["paid_col"]] = _paid_col(y, *_med(k))
    out = out.rename_axis(f"Year of {k['noun'].lower()}").reset_index()
    return table(out, formats={"PAYG accounts sold that year": F0, "Change on previous year": CHANGE,
                               f"{k['amount_col']} ({cur})": F0}, **kw)


def _quarter_table(q, k, cur, **kw):
    out = pd.DataFrame(index=q.index)
    out[k["done"].capitalize()] = q[k["status"]]
    out["Change on previous quarter"] = _change(q, k).where(q[f"{k['key']}_change"].notna())
    out[f"{k['amount_col']} ({cur})"] = q[k["amount"]]
    out[k["paid_col"]] = _paid_col(q, *_med(k))
    out = out.rename_axis(f"Quarter of {k['noun'].lower()}").reset_index()
    return table(out, formats={k["done"].capitalize(): F0, "Change on previous quarter": CHANGE,
                               f"{k['amount_col']} ({cur})": F0}, heat=[], **kw)


AGE_COLS = ["Sold the same year", "1 year before", "2 years before", "3 years before", "4+ years before"]


def _sale_age_table(sa, k, **kw):
    """Each year's cases split by how many years before the account was sold: 'count (% of the year's cases)'."""
    ct = sa["table"]
    ct = ct[ct.sum(axis=1) > 0]
    total = ct.sum(axis=1)
    out = pd.DataFrame({f"Year of {k['noun'].lower()}": ct.index, k["done"].capitalize(): total.map(F0).values})
    for i, name in enumerate(AGE_COLS):
        out[name] = [_np(n, n / tot) for n, tot in zip(ct[i], total)]
    return table(out, title=f"{k['title']} by year — when the accounts were sold", heat=AGE_COLS, **kw)


def _sale_age_takeaway(sa, k, this_year):
    ct = sa["table"]
    ct = ct[ct.sum(axis=1) > 0]
    if not len(ct):
        return ""
    share = ct.sum() / ct.values.sum()
    top = int(share.idxmax())
    out = (f"Most {k['nouns']} come well after the sale: {PCT(share[1:4].sum())} were of accounts sold 1–3 years "
           f"earlier, most often {AGE_COLS[top].lower()} ({PCT(share[top])}), and only {PCT(share[0])} in the same "
           f"year (median {F0(sa['median_years'])} years). ")
    last = str(this_year - 1)
    if last in ct.index:
        row = ct.loc[last]
        g = int(row.idxmax())
        sold_in = f"in {this_year - 1 - g}" if g < SALE_AGE_MAX_COL else f"in {this_year - 1 - g} or earlier"
        out += f"Of {last}'s {k['nouns']}, the largest group, {_n_pct(row[g], row.sum())}, was sold {sold_in}."
    return out.strip()


SALE_AGE_MAX_COL = len(AGE_COLS) - 1


def _rising_streak(q, status):
    """Full quarters in a row (up to the last full one) in which the count rose on the quarter before."""
    vals, n = q[status].tolist(), 0
    for a, b in zip(vals[::-1][1:], vals[::-1][:-1]):
        if b > a:
            n += 1
        else:
            break
    return n


# ---------------------------------------------------------------------------
# Takeaways — interpret the table, don't restate it; two or three sentences
# ---------------------------------------------------------------------------
def _stage_takeaway(t, k):
    s = t["stage"].set_index("Stage")
    a, b = s.loc[AFTER], s.loc[BEFORE]
    out = (f"{PCT(a[k['key'] + '_share'])} of {k['nouns']} were done after installation, at {PCT1(a[k['rate']])} of "
           "installed accounts sold. ")
    if b[k["count"]] > 0:
        undated = t["stage_before_undated"][k["status"]]
        out += (f"The {F0(b[k['count']])} before installation may be historical records with missing installation "
                "details, or customers who changed their mind at installation"
                + (f" ({PCT(undated)} of them have no {k['noun'].lower()} date)" if pd.notna(undated) and undated >= 0.05
                   else "") + ". ")
    med = _med(k)[0]
    if pd.notna(a.get(med)) and pd.notna(b.get(med)):
        out += (f"Installed customers had paid {_paid(a, k)} when {k['done']}, against {PCT(b[med])} before "
                "installation. ")
    return out + f"The rest of this section covers {k['nouns']} after installation only."


def _trend_takeaway(t, k, this_year):
    y, q, st = t["yearly"], t["quarterly"].iloc[:-1], k["status"]  # full quarters only
    cur_label, prev_label = f"{this_year} (to date)", str(this_year - 1)
    out = ""
    if cur_label in y.index and prev_label in y.index:
        cur, prev = y.loc[cur_label], y.loc[prev_label]
        more = cur[st] > prev[st]
        verb = "already passed" if more else f"so far fewer {k['nouns']} than"
        out += f"{this_year} has {verb} {this_year - 1} ({F0(cur[st])} against {F0(prev[st])})"
        r_cur, r_prev = cur.get(f"{k['key']}_vs_sales"), prev.get(f"{k['key']}_vs_sales")
        if more and k["vs_sales"] and pd.notna(r_cur) and pd.notna(r_prev):
            out += f", equal to {PCT1(r_cur)} of the year's PAYG sales against {PCT1(r_prev)}"
            if k["pending"]:
                out += f", so {k['nouns']} are {'growing faster than' if r_cur > r_prev else 'not outpacing'} sales"
        out += ". "
    if len(q) and q[st].max() > 0:
        streak = _rising_streak(q, st)
        out += f"By quarter, {k['nouns']} peaked in {q[st].idxmax()} ({F0(q[st].max())})"
        out += (f" and have risen for {streak} quarters in a row. " if streak >= 3 else ". ")
    months = t["kinds"][st]["active_months"]
    if 0 < len(months) <= 4:
        out += (f"They appear in only {len(months)} of the last 12 months ({', '.join(months)}), which suggests they "
                "are booked in batches.")
    return out.strip()


def _quarter_end(label):
    year, q = label.split(" Q")
    return pd.Period(f"{year}Q{q[0]}", "Q").end_time


def _cohort_compare(mature, k, unit):
    """Highest / lowest of the mature cohorts — or, when the rate falls steadily with newer cohorts, say so."""
    r = mature[k["rate"]]
    trend = pd.Series(range(len(r)), dtype=float).corr(pd.Series(r.values), method="spearman")
    if len(r) >= 4 and trend <= -0.7:
        return (f"{k['noun']} rates fall steadily with newer {unit}s, from {PCT1(r.iloc[0])} ({r.index[0]}) to "
                f"{PCT1(r.iloc[-1])} ({r.index[-1]}), which may suggest {k['nouns']} come long after the sale, so newer "
                f"{unit}s will catch up as they age. ")
    hi, lo = r.idxmax(), r.idxmin()
    return (f"Among {unit}s at least {MATURE_MONTHS} months old, {hi} has the highest rate ({PCT1(r[hi])}) and {lo} "
            f"the lowest ({PCT1(r[lo])}). ")


def _sale_year_takeaway(y, k, snapshot_at, min_sold=MIN_QUARTER_SOLD):
    s = y.set_index("Sale year")
    s = s[s["sold"] >= min_sold]
    cutoff = snapshot_at - pd.DateOffset(months=MATURE_MONTHS)
    mature = s[[pd.Timestamp(int(str(i)[:4]), 12, 31) <= cutoff for i in s.index]]
    if len(mature) < 2:
        return "Too few sale years are old enough to compare; recent years' rates are expected to rise as they age."
    out = _cohort_compare(mature, k, "sale year")
    young = [i for i in s.index if i not in mature.index]
    if k["pending"]:
        for n in young:
            r, p = s.loc[n, k["rate"]], s.loc[n, "pending_rate"]
            if r + p >= mature[k["rate"]].min():
                out += (f"{n} sales, although less than a year old, are already at {PCT1(r)} with another "
                        f"{_n_pct(s.loc[n, 'pending'], s.loc[n, 'sold'])} pending repossession, which may suggest they "
                        "will end above earlier years. ")
            else:
                out += (f"{n} sales look low ({PCT1(r)}) because they are young, though "
                        f"{_n_pct(s.loc[n, 'pending'], s.loc[n, 'sold'])} are already pending repossession. ")
    elif young:
        out += (f"{', '.join(young)} sales have almost no {k['nouns']} yet "
                f"({', '.join(PCT1(s.loc[n, k['rate']]) for n in young)}). ")
    return out.strip()


def _quarter_takeaway(q, k, snapshot_at, min_sold=MIN_QUARTER_SOLD):
    s = q.set_index("Sale quarter")
    s = s[(s["sold"] >= min_sold) & ~s.index.str.startswith("Before")]
    cutoff = snapshot_at - pd.DateOffset(months=MATURE_MONTHS)
    mature = s[[_quarter_end(i) <= cutoff for i in s.index]]
    if len(mature) < 2:
        return "Too few quarters are old enough to compare; recent quarters' rates are expected to rise as they age."
    out = _cohort_compare(mature, k, "sale quarter")
    if k["pending"]:
        pend = s[s["pending"] > 0]
        if len(pend):
            top = pend["pending_rate"].idxmax()
            out += (f"{F0(q['pending'].sum())} accounts are pending repossession, most of all in {top} "
                    f"({_n_pct(pend.loc[top, 'pending'], pend.loc[top, 'sold'])} of its sales), so its rate may rise "
                    "further.")
    return out.strip()


def _region_takeaway(r, k, overall_rate):
    s = r[(r["Region"] != "Not recorded") & (r["sold"] >= MIN_REGION_SOLD)].set_index("Region")
    if len(s) < 2:
        return f"Too few regions with {F0(MIN_REGION_SOLD)}+ installed accounts sold to compare."
    hi = s.sort_values(k["rate"], ascending=False)
    top = s[k["count"]].idxmax()
    return (f"{top} has the most {k['nouns']} because it sells the most; by rate, {hi.index[0]} "
            f"({PCT1(hi[k['rate']].iloc[0])}) and {hi.index[1]} ({PCT1(hi[k['rate']].iloc[1])}) stand out against "
            f"{PCT1(overall_rate)} overall. Region differences may also reflect product mix and sale period.")


def _rsm_takeaway(rk, k, overall_rate, total, min_sold):
    v = rk["volume"]
    if not len(v):
        return f"No {k['nouns']} are recorded against an RSM."
    top = v.iloc[0]
    gap = top[k["rate"]] - overall_rate
    out = (f"{top['RSM']}'s area holds the most {k['nouns']}, {_n_pct(top[k['count']], total)} of them, at "
           f"{PCT1(top[k['rate']])} against {PCT1(overall_rate)} overall, so "
           + ("its volume mostly reflects its size. " if abs(gap) < 0.03 else
              f"it is {'above' if gap > 0 else 'below'} the overall rate as well as the largest. "))
    big = v[v["sold"] >= min_sold].sort_values(k["rate"], ascending=False)
    if len(big) >= 3:
        out += (f"Among RSMs with {F0(min_sold)}+ installed accounts sold, {big.iloc[0]['RSM']} has the highest rate "
                f"({PCT1(big.iloc[0][k['rate']])}) and {big.iloc[-1]['RSM']} the lowest "
                f"({PCT1(big.iloc[-1][k['rate']])}).")
    return out.strip()


def _stl_takeaway(sk, k, overall_paid):
    v = sk["volume"]
    if not len(v):
        return f"No {k['nouns']} are recorded against an STL."
    top, top5 = v.iloc[0], v.head(5)
    paid = _paid(top, k)
    out = f"The five STLs with the most {k['nouns']} hold {PCT(sk['top5_share'])} of them"
    if pd.isna(sk["median_rate"]):
        out += " (no team sold enough installed accounts to compare rates). "
    else:
        in_line = (top5[k["rate"]] <= sk["median_rate"]).sum() >= 3
        out += (f", at {_span(top5[k['rate']].min(), top5[k['rate']].max())} against a {PCT1(sk['median_rate'])} STL "
                "median, so " + ("their volume mostly reflects team size. " if in_line else
                                 "volume alone does not explain them. "))
    return (out
            + f"{top['STL']}'s team leads ({F0(top[k['count']])}, {PCT1(top[k['rate']])})"
            + (f", {k['done']} once customers had paid {paid}, against {PCT(overall_paid)} overall." if paid else "."))


def _role_takeaway(roles, k, overall_rate):
    main = [r for r in ["FieldSales Agent", "TeleSales Agent", "Service Center Associate"] if r in roles.index]
    if not main:
        return f"Most {k['nouns']} sit with agents whose role is not one of the main sales roles."
    lead = max(main, key=lambda r: roles.loc[r, k["rate"]])
    r = roles.loc[lead]
    others = [x for x in main if x != lead]
    return (f"{lead}s have the highest rate of the main roles, at {PCT1(r[k['rate']])} against {PCT1(overall_rate)} "
            f"overall, holding {PCT(r['share_of_cases'])} of {k['nouns']} from {PCT(r['share_of_sales'])} of installed "
            "sales" + ("; " + " and ".join(f"{x}s are at {PCT1(roles.loc[x, k['rate']])}" for x in others) if others
                       else "")
            + ". This may also reflect the customers and regions each channel sells to.")


def _agent_takeaway(ak, k, overall_paid):
    v, r = ak["volume"], ak["rate"]
    if not len(v):
        return f"No {k['nouns']} are recorded against a selling agent."
    top, top5 = v.iloc[0], v.head(5)
    paid = _paid(top, k)
    if pd.isna(ak["median_rate"]):
        return (f"{top['name']} has the most {k['nouns']} ({F0(top[k['count']])}); too few agents sold "
                "enough installed accounts to compare rates.")
    in_line = top5[k["rate"]].median() <= 1.25 * ak["median_rate"]
    out = (f"The five agents with the most {k['nouns']} sit at {_span(top5[k['rate']].min(), top5[k['rate']].max())} "
           f"against a {PCT1(ak['median_rate'])} agent median, so "
           + ("their volume mostly reflects how much they sold; " if in_line else
              "they are above the median as well as high-volume; ")
           + f"{top['name']} has the most ({F0(top[k['count']])}"
           + (f", {k['done']} once customers had paid {paid}, against {PCT(overall_paid)} overall" if paid else "")
           + "). ")
    if len(r) >= 5:
        role = r["role"].mode().iat[0]
        out += f"The highest rates sit mostly with smaller-volume {role}s, which may be worth a closer look."
    return out.strip()


def _reason_takeaway(reasons, k):
    if not len(reasons):
        return f"No {k['noun'].lower()} reasons are recorded."
    if k["status"] == REPO:
        arrears = reasons.loc[reasons["Reason"].str.contains("arrears", case=False), "Share of recorded"].sum()
        if reasons["Accounts"].sum() < 30:
            return (f"Only {F0(reasons['Accounts'].sum())} repossessions have a reason recorded, too few to read "
                    "much into.")
        if arrears >= 0.7:
            return (f"Arrears makes up {PCT(arrears)} of recorded repossession reasons, so the field says little about "
                    "why customers fell behind.")
        return f"Arrears makes up {PCT(arrears)} of recorded repossession reasons; the rest are spread across others."
    reach = reasons.loc[reasons["Reason"].isin(REACH_REASONS), "Share of recorded"].sum()
    return (f"{PCT(reach)} of recorded write-off reasons are about reaching the customer (uncooperative, wrong "
            "coordinates, untraceable, relocated), which may point to the contact and location details captured at "
            "sale.")


def _buy_back_takeaway(bb, tbl, k):
    if not bb["later_accounts"]:
        return f"None of the {k['who'].lower()} customers has opened a later account."
    sold = tbl["sold"].sum()
    out = (f"Coming back is rare: {_n_pct(bb['came_back'], bb['customers'])} of {k['who'].lower()} customers opened another "
           f"account, and {F0(sold)} became a sale. ")
    if sold >= MIN_REPEAT_SALES:
        cash = tbl.loc[tbl["Account type"] == "Cash", "sold"].sum()
        cash_ref = tbl.loc[(tbl["Account type"] == "Cash") & (tbl["Unit"] == "Refurb"), "sold"].sum()
        if k["status"] == REPO and cash / sold > 0.5:
            out += (f"Those who return mostly buy Cash ({_n_pct(cash, sold)}, {F0(cash_ref)} of them refurb), so the "
                    "claim holds in direction but not in scale. ")
        else:
            out += (f"Cash makes up {_n_pct(cash, sold)} of their repeat sales"
                    + (", none of them refurb. " if cash and not cash_ref else
                       f", {F0(cash_ref)} of them refurb. " if cash else ". "))
    if pd.notna(bb["median_days"]):
        out += f"Those who came back did so a median {F0(bb['median_days'])} days later. "
    return out + "Customers who came back under different details are not counted, so the true number may be higher."


def _product_takeaway(pk, share_top, k):
    r = pk["rate"]
    return (f"The three products with the most {k['nouns']} make up {PCT(share_top)} of them, as the best sellers"
            + (f"; by rate, {r.iloc[0]['Product']} is highest ({PCT1(r.iloc[0][k['rate']])})." if len(r) else "."))


def _credit_takeaway(cs, k, overall_rate):
    s = cs.set_index("Score (range)")
    scored = s.drop(index=["0 (exactly)", "Missing"], errors="ignore")
    scored = scored[scored["sold"] >= 200]
    if len(scored) < 2:
        return "Too few scored accounts to compare score ranges."
    hi, lo = scored[k["rate"]].idxmax(), scored[k["rate"]].idxmin()
    out = (f"The {k['noun'].lower()} rate runs from {PCT1(scored.loc[hi, k['rate']])} ({hi}) to "
           f"{PCT1(scored.loc[lo, k['rate']])} ({lo}), against {PCT1(overall_rate)} overall. ")
    young = scored[scored["active_share"] >= 0.4]
    if len(young):
        out += (f"The higher ranges are mostly still-active, recent sales ({', '.join(young.index)}), so their rates "
                "are expected to rise. ")
    if "0 (exactly)" in s.index:
        out += (f"Accounts scored exactly 0 ({PCT1(s.loc['0 (exactly)', k['rate']])}) may not have been scored "
                "(to confirm).")
    return out.strip()


# ---------------------------------------------------------------------------
# Highlights — the bold lead is the message, the line after it the evidence
# ---------------------------------------------------------------------------
def _repo_highlights(t, meta, show_trend):
    k, ov, this_year = SPEC[REPO], t["overview"], meta["snapshot_at"].year
    kt = t["kinds"][REPO]
    s = t["stage"].set_index("Stage")
    out = [bullet(f"Around 1 in {round(1 / ov['repo_rate'])} installed PAYG accounts sold has been repossessed.",
                  f"{_n_pct(ov['repossessed'], ov['sold'])}; {PCT(s.loc[AFTER, 'repo_share'])} of all repossessions "
                  "were after installation.")]
    if show_trend:
        y, q = t["yearly"], t["quarterly"].iloc[:-1]
        cur, prev = f"{this_year} (to date)", str(this_year - 1)
        if cur in y.index and prev in y.index and y.loc[cur, REPO] > y.loc[prev, REPO]:
            streak = _rising_streak(q, REPO)
            out.append(bullet(f"Repossessions are rising: {this_year} has already passed {this_year - 1}.",
                              f"{F0(y.loc[cur, REPO])} so far against {F0(y.loc[prev, REPO])} in all of {this_year - 1}"
                              + (f", up for {streak} quarters in a row." if streak >= 3 else ".")))
    if pd.notna(ov.get("repo_median")):
        out.append(bullet("Accounts are repossessed early in the loan.",
                          f"Customers had paid {_paid(ov, k)} when repossessed."))
    if t["show_region"]:
        r = kt["region"]
        r = r[(r["Region"] != "Not recorded") & (r["sold"] >= MIN_REGION_SOLD)].sort_values("repo_rate", ascending=False)
        if len(r):
            out.append(bullet(f"{r.iloc[0]['Region']} has the highest repossession rate among the larger regions.",
                              f"{PCT1(r.iloc[0]['repo_rate'])} against {PCT1(ov['repo_rate'])} overall."))
    roles = kt["roles"].set_index("Role")
    if "FieldSales Agent" in roles.index and roles["repo_rate"].idxmax() == "FieldSales Agent":
        out.append(bullet("Field sales lead repossessions.",
                          f"{PCT1(roles.loc['FieldSales Agent', 'repo_rate'])} of FieldSales Agent sales, against "
                          f"{PCT1(ov['repo_rate'])} overall."))
    pr = kt["product"]["rate"]
    if len(pr):
        out.append(bullet(f"{pr.iloc[0]['Product']} has the highest repossession rate among the larger products.",
                          f"{PCT1(pr.iloc[0]['repo_rate'])} against {PCT1(ov['repo_rate'])} overall."))
    bb, tbl = kt["buy_back"], kt["buy_back_table"]
    sold = tbl["sold"].sum()
    if sold >= MIN_REPEAT_SALES:
        cash = tbl.loc[tbl["Account type"] == "Cash", "sold"].sum()
        if cash / sold > 0.5:
            out.append(bullet("Few repossessed customers come back, but those who do mostly buy Cash.",
                              f"{_n_pct(bb['came_back'], bb['customers'])} came back; {_n_pct(cash, sold)} of their "
                              f"{F0(sold)} repeat sales were Cash."))
    return out


def _wo_highlights(t):
    k, ov = SPEC[WRITE_OFF], t["overview"]
    kt = t["kinds"][WRITE_OFF]
    out = []
    y = t["by_year"].set_index("Sale year")
    y = y[(y["sold"] >= MIN_QUARTER_SOLD) & ~y.index.str.contains("to date")]
    if len(y) >= 4:
        old, new = y.iloc[:3]["wo_rate"].idxmax(), y.index[-2]
        out.append(bullet("Write-offs mostly sit with older sales.",
                          f"{_n_pct(ov['written_off'], ov['sold'])} of installed accounts sold are written off; "
                          f"{old} sales are at {PCT1(y.loc[old, 'wo_rate'])}, against {PCT1(y.loc[new, 'wo_rate'])} for "
                          f"{new}."))
    else:
        out.append(bullet(f"{_n_pct(ov['written_off'], ov['sold'])} of installed PAYG accounts sold are written off.",
                          ""))
    months = kt["active_months"]
    if 0 < len(months) <= 4:
        out.append(bullet("Write-offs are booked in batches.",
                          f"They appear in only {len(months)} of the last 12 months ({', '.join(months)})."))
    if pd.notna(ov.get("wo_median")) and pd.notna(ov.get("repo_median")) and ov["wo_median"] > ov["repo_median"]:
        out.append(bullet("Accounts are written off later in the loan than they are repossessed.",
                          f"Customers had paid {_paid(ov, k)} when written off, against {PCT(ov['repo_median'])} at "
                          "repossession."))
    reasons = kt["reasons"]
    reach = reasons.loc[reasons["Reason"].isin(REACH_REASONS), "Share of recorded"].sum()
    if reach >= 0.5:
        out.append(bullet("Most write-offs are about reaching the customer.",
                          f"{PCT(reach)} of recorded reasons (uncooperative, wrong coordinates, untraceable, "
                          "relocated)."))
    pr = kt["product"]["rate"]
    if len(pr):
        out.append(bullet(f"{pr.iloc[0]['Product']} has the highest write-off rate among the larger products.",
                          f"{PCT1(pr.iloc[0]['wo_rate'])} against {PCT1(ov['wo_rate'])} overall."))
    missing, total = _wo_missing_install(t)
    if missing:
        out.append(bullet("Some written-off accounts are missing installation details.",
                          f"{_n_pct(missing, total)} have no completed installation record and are left out of "
                          "Section 2; to be investigated."))
    return out


def _wo_missing_install(t):
    """Written-off PAYG accounts with no completed installation record, and all written-off PAYG accounts."""
    s = t["stage"].set_index("Stage")
    return int(s.loc[BEFORE, "written_off"]), int(s.loc["All PAYG accounts", "written_off"])


# ---------------------------------------------------------------------------
# Report content — edit wording / structure here
# ---------------------------------------------------------------------------
def _kind_section(t, meta, status):
    """Section 1 (repossessions) or Section 2 (write-offs): the same eight subsections for each."""
    k, kt = SPEC[status], t["kinds"][status]
    n, cur, country = k["num"], meta["currency"], meta["country"]
    ov, this_year = t["overview"], meta["snapshot_at"].year
    nouns, noun = k["nouns"], k["noun"]
    blocks = [h2(f"Section {n}: {k['title']}")]
    if kt["cases"] < MIN_CASES:
        return blocks + [para("Not available:", f"only {F0(kt['cases'])} {nouns} after installation in {country}, too "
                                                "few to break down.")]

    subs = iter(range(1, 20))

    def sub(name):  # subsections are numbered in order, so a kind without a stage table starts at .1 Trend
        return h3(f"Section {n}.{next(subs)}: {name}")

    # Stage (repossessions only) -------------------------------------------------------
    st = t["stage"]
    if k["stage"]:
        blocks += [
            sub(f"{noun} Stage"),
            _kind_table(st, "Stage", k, pending=k["pending"],
                        lead={f"% of {nouns}": [PCT(v) for v in st[f"{k['key']}_share"]]},
                        tail={f"{k['amount_col']} ({cur})": [MILLIONS(v) for v in st[k["stage_amt"]]]},
                        title=f"{k['title']} before vs after installation",
                        note="Accounts sold before installation = sold but never installed."),
            para("Takeaway:", _stage_takeaway(t, k)),
        ]
    else:
        missing, total = _wo_missing_install(t)
        if missing:
            blocks.append(para("Note:", f"write-offs happen after installation, yet {_n_pct(missing, total)} written-off "
                                        "accounts have no completed installation record (job sheet). They are left out "
                                        "of this section and should be investigated further."))

    # Trend: by year / quarter of the event, then by year / quarter of sale --------------
    blocks.append(sub(f"{noun} Trend"))
    if t["date_coverage"][status] >= meta["min_date_coverage"] and len(t["yearly"]):
        blocks.append(_year_table(t["yearly"], k, cur, title=f"{k['title']} by year",
                                  note=f"Change shown between full years only. Dated on "
                                       f"{PCT(t['date_coverage'][status])} of {nouns}."))
        if not k["vs_sales"]:
            blocks += [_sale_age_table(t["sale_age"][status], k,
                                       note="Each row adds up to 100% of that year's write-offs."),
                       para("Takeaway:", _sale_age_takeaway(t["sale_age"][status], k, this_year))]
        blocks += [
            _quarter_table(t["quarterly"], k, cur, title=f"{k['title']} by quarter, since {meta['quarter_from']}"),
            para("Takeaway:", _trend_takeaway(t, k, this_year)),
        ]
    else:
        blocks.append(para("Not available:", f"only {PCT(t['date_coverage'][status])} of {country} {nouns} have a date, "
                                              "too few for a trend; the tables below use the year of sale."))
    blocks += [
        _kind_table(t["by_year"], "Sale year", k, pending=k["pending"], title=f"{noun} rate by year of sale",
                    note="Accounts sold each year and what has happened to them since."),
        para("Takeaway:", _sale_year_takeaway(t["by_year"], k, meta["snapshot_at"])),
        _kind_table(t["by_quarter"], "Sale quarter", k, pending=k["pending"], title=f"{noun} rate by quarter of sale",
                    note="Recent quarters are young, so their rates will rise."),
        para("Takeaway:", _quarter_takeaway(t["by_quarter"], k, meta["snapshot_at"])),
    ]

    # .3 Region -----------------------------------------------------------------------
    blocks.append(sub(f"{k['title']} by Region"))
    if t["show_region"]:
        blocks += [_kind_table(kt["region"], "Region", k, title=f"{noun} rate by region"),
                   para("Takeaway:", _region_takeaway(kt["region"], k, ov[k["rate"]]))]
    else:
        blocks.append(para("Not available:", f"region is not recorded on {country} accounts."))

    # .4 Team: RSM, STL, selling agent ---------------------------------------------------
    av = kt["agents"]["volume"].rename(columns={"name": "Agent", "role": "Role"})
    ar = kt["agents"]["rate"].rename(columns={"name": "Agent", "role": "Role"})
    roles = kt["roles"]
    blocks += [
        sub(f"{k['title']} by Team"),
        _kind_table(kt["rsm"]["volume"], "RSM", k, title=f"Top {len(kt['rsm']['volume'])} RSMs by number of {nouns}",
                    note="RSM = Regional Sales Manager, as recorded on the account."),
        para("Takeaway:", _rsm_takeaway(kt["rsm"], k, ov[k["rate"]], kt["cases"], meta["min_rsm_sold"])),
        _kind_table(kt["stl"]["volume"], "STL", k, title=f"Top {len(kt['stl']['volume'])} STLs by number of {nouns}"),
        _kind_table(kt["stl"]["rate"], "STL", k, title=f"Top {len(kt['stl']['rate'])} STLs by {noun.lower()} rate",
                    note=f"Ranked by rate, among STLs whose teams sold {meta['min_stl_sold']}+ installed accounts."),
        para("Takeaway:", _stl_takeaway(kt["stl"], k, ov[_med(k)[0]])),
        _kind_table(roles, "Role", k, lead={"% of installed sales": [PCT(v) for v in roles["share_of_sales"]],
                                            f"% of {nouns}": [PCT(v) for v in roles["share_of_cases"]]},
                    title=f"{noun} rate by agent role — field sales vs telesales"),
        para("Takeaway:", _role_takeaway(roles.set_index("Role"), k, ov[k["rate"]])),
        _kind_table(av, "Agent", k, extra=("Role",), title=f"Top {len(av)} selling agents by number of {nouns}",
                    note="Names and roles as recorded, including placeholder accounts."),
        _kind_table(ar, "Agent", k, extra=("Role",), title=f"Top {len(ar)} selling agents by {noun.lower()} rate",
                    note=f"Ranked by rate, among agents with {meta['min_agent_sold']}+ installed accounts sold."),
        para("Takeaway:", _agent_takeaway(kt["agents"], k, ov[_med(k)[0]])),
    ]

    # .5 Reasons ----------------------------------------------------------------------
    r = kt["reasons"]
    reasons = pd.DataFrame({"Reason": r["Reason"],
                            "Accounts (% of recorded)": _pair_col(r, "Accounts", "Share of recorded", PCT),
                            k["paid_col"]: _paid_col(r, "Median % paid", "Avg. % paid")})
    note = f"Reason recorded on {PCT(kt['reason_coverage'])} of {nouns}" + (
        f", mostly from {this_year}." if status == REPO else ".")
    blocks += [sub(f"{noun} Reasons"),
               table(reasons, title=f"{noun} reasons", note=note),
               para("Takeaway:", _reason_takeaway(r, k))]

    # .6 Repeat purchases -------------------------------------------------------------
    bb, bt = kt["buy_back"], kt["buy_back_table"]
    tbl = pd.DataFrame({"Account type": bt["Account type"], "Unit": bt["Unit"], "Later accounts": bt["later"],
                        "Sold (% of repeat sales)": _pair_col(bt, "sold", "sold_share", PCT)})
    blocks += [
        sub(f"Do {k['who']} Customers Come Back?"),
        table(tbl, formats={"Later accounts": F0}, text_cols=2,
              title=f"Accounts opened after a {noun.lower()}",
              note=f"{_n_pct(bb['came_back'], bb['customers'])} of {k['who'].lower()} customers opened "
                   f"{F0(bb['later_accounts'])} later accounts."),
        para("Takeaway:", _buy_back_takeaway(bb, bt, k)),
    ]

    # .7 Product ----------------------------------------------------------------------
    pk = kt["product"]
    blocks += [
        sub(f"{k['title']} by Product"),
        _kind_table(pk["volume"].head(10), "Product", k, title=f"Top 10 products by number of {nouns}"),
        _kind_table(pk["rate"].head(10), "Product", k, title=f"Top 10 products by {noun.lower()} rate",
                    note=f"Ranked by rate, among products with {meta['min_product_sold']}+ installed accounts sold."),
        para("Takeaway:", _product_takeaway(pk, kt["product_share_top"], k)),
    ]

    # .8 Credit score -----------------------------------------------------------------
    c = t["credit_summary"]
    cs = pd.DataFrame({"Score (range)": c["Score (range)"], "# Accounts": c["sold"],
                       "Complete (%)": c["complete_share"], "Active (%)": c["active_share"],
                       k["col"]: _pair_col(c, k["count"], k["rate"])})
    if k["pending"]:
        cs[PENDING_PAIR[2]] = _pair_col(c, "pending", "pending_rate")
    cs[k["paid_col"]] = _paid_col(c, *_med(k))
    heat = [k["col"]] + ([PENDING_PAIR[2]] if k["pending"] else [])
    blocks += [
        sub(f"{k['title']} and Credit Score"),
        table(cs, formats={"# Accounts": F0, "Complete (%)": PCT1, "Active (%)": PCT1},
              title=f"{noun} rate by credit score", note="Installed accounts sold, by status today.", heat=heat),
        para("Takeaway:", _credit_takeaway(c, k, ov[k["rate"]])),
    ]
    cy = kt["credit_rate_by_year"]
    if len(cy):
        blocks.append(table(cy.astype({"Sale year": str}), formats={b: PCT1 for b in ["Scored", "Zero", "Missing"]},
                            title=f"{noun} rate by credit score within each year of sale",
                            note="Years with 1,000+ installed accounts sold.", heat=["Scored", "Zero", "Missing"]))
    return blocks


def build_report(t, meta):
    country, cur = meta["country"], meta["currency"]
    show_trend = t["date_coverage"][REPO] >= meta["min_date_coverage"] and len(t["yearly"])
    blocks = [title(f"Repossessions & Write-offs Review — {country}"), h2("Key Highlights")]
    blocks += [label("Repossessions"), *_repo_highlights(t, meta, show_trend)]
    if t["kinds"][WRITE_OFF]["cases"] >= MIN_CASES:
        blocks += [label("Write-offs"), *_wo_highlights(t)]
    else:
        blocks += [label("Write-offs"),
                   bullet("Write-offs are rare.", f"Only {F0(t['kinds'][WRITE_OFF]['cases'])} installed accounts have "
                                                  "been written off, too few to break down (Section 2).")]
    blocks += _kind_section(t, meta, REPO)
    blocks += _kind_section(t, meta, WRITE_OFF)

    blocks += report_sections.methodology([
        ("Scope", f"PAYG accounts, {country} (latest marts.mart_accounts record per account; test customers "
                  "excluded). Section 1 covers repossessions and Section 2 write-offs. Section 1.1 covers all PAYG "
                  "accounts; everything else covers cases after installation (written-off accounts with no "
                  "installation record are left out, see the note under Section 2)"),
        ("Installed", "a completed installation job sheet on the account: jsf_date recorded, jsf_type INSTALLATION "
                      "and engineer_recommendation Installed"),
        ("Rates", "accounts now repossessed (or written off) ÷ accounts sold (with a sale date); after Section 1.1, "
                  f"÷ installed accounts sold. {F0(t['stage_no_sale_date'])} cases have no sale date and are not "
                  "in the rates"),
        ("Pending repossession", "status Pending Repossession or Repossession On Hold today"),
        ("% paid", "Total_Paid ÷ Total_Price on the repossessed (or written-off) account; median and average per "
                   "group. An average above the median means some accounts were repossessed (or written off) late in the "
                   "loan"),
        ("Amounts", f"repossession_amount and writeoffs_amount ({cur}), the balance outstanding"),
        ("Dates", "trend: repossessionDate (else Repossession_created_at) and writeOffDate, by year and quarter of "
                  "the event; changes between full years / quarters only. '% of that year's PAYG sales' compares the "
                  "year's repossessions with all PAYG accounts sold that year (most were sold earlier); write-offs are "
                  "instead split by years between sale and write-off (sale_date year vs writeOffDate year). Sale-year and "
                  "sale-quarter tables: sale_date"),
        ("Team / region", "RSM, supervisor_name (STL), salesAgents (named from employee_name), employeePrimaryRole and "
                          "region on the account"),
        ("Reasons", "repossessions_reason and writeOffReason, grouped for spelling variants"),
        ("Repeat purchases", "a later account (created after the repossession / write-off) for the same customer, "
                             "matched on customerId, phone (last 9 digits) or ID number, hashed in the data pull; each "
                             "later account counts against the customer's most recent case before it; refurb = "
                             "isRefurb = 1; sold = has a sale date"),
        ("Credit score", "creditScore 0–1, ranges include their upper bound; 0 (exactly) shown apart as a possible "
                         "placeholder. Complete = Complete / Over Paid; Active = Current, Advance, Arrears"),
        ("Data", f"ClickHouse snapshot {meta['snapshot_at']:%d %b %Y %H:%M} ({meta['snapshot']})"),
    ])
    blocks += report_sections.report_details(date=meta["generated_at"], period=meta["period"])
    return blocks


def _number_tables(blocks):
    """'Table 1.2.3' = the third titled table in Section 1.2; 'Table 3.2' = the second in Section 3 (sections are
    'Section N: …' / 'Section N.M: …' headings)."""
    section, n = None, 0
    for b in blocks:
        if b["type"] in ("h2", "h3"):
            found = re.match(r"Section\s+(\d+(?:\.\d+)*)\s*:", b["text"])
            section, n = (found.group(1) if found else None), 0
        elif b["type"] == "table" and b.get("title"):
            n += 1
            b["number"] = f"{section}.{n}" if section else str(n)
    return blocks


# ---------------------------------------------------------------------------
# Markdown renderer (drafting / review)
# ---------------------------------------------------------------------------
def _md_cell(text):
    return str(text).replace("|", "\\|")


def render_markdown(blocks, out_path):
    lines = []
    for b in blocks:
        kind = b["type"]
        if kind != "bullet" and lines and lines[-1] != "":
            lines.append("")  # blank line before anything that isn't continuing a list
        if kind == "title":
            lines += [f"# {b['text']}", ""]
        elif kind == "h2":
            lines += [f"## {b['text']}", ""]
        elif kind == "h3":
            lines += [f"### {b['text']}", ""]
        elif kind == "label":
            lines += [f"**{b['text']}**", ""]
        elif kind == "bullet":
            lines.append(f"- **{b['lead']}** {b['text']}")
        elif kind == "para":
            lines += [f"**{b['lead']}** {b['text']}", ""]
        elif kind == "table" and not b.get("header", True):  # key/value lines -> bold labels
            lines += [f"**{r[0]}:** {' · '.join(r[1:])}  " for r in b["rows"]] + [""]
        elif kind == "table":
            if b.get("title"):
                lines += [f"**Table {b['number']}: {b['title']}**", ""]
            lines.append("| " + " | ".join(_md_cell(c) for c in b["columns"]) + " |")
            lines.append("|" + "|".join(":---" if i < b["text_cols"] else "---:" for i in range(len(b["columns"]))) + "|")
            for r in b["rows"]:
                lines.append("| " + " | ".join(_md_cell(c) for c in r) + " |")
            lines.append("")
            if b["note"]:
                lines += [f"*{b['note']}*", ""]
    with open(out_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines).rstrip() + "\n")
    return out_path


# ---------------------------------------------------------------------------
# Word renderer (for sharing)
# ---------------------------------------------------------------------------
def _shade(cell, fill):
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:color"), "auto")
    shd.set(qn("w:fill"), fill)
    cell._tc.get_or_add_tcPr().append(shd)


def _set_cell(cell, text, bold=False, color=None, align=None, size=docx_styles.TABLE_PT):
    cell.text = ""
    p = cell.paragraphs[0]
    p.paragraph_format.space_after = Pt(0)
    if align is not None:
        p.alignment = align
    run = p.add_run(text)
    run.font.size = Pt(size)
    run.bold = bold
    if color:
        run.font.color.rgb = color


def _is_heat_col(name):
    """Rate-type columns get a heatmap: 'count (rate)' columns ('… (% of …)'), rates and '(%)' status shares."""
    n = name.lower()
    return "(% of" in n or "rate" in n or n.endswith("(%)")


def _pct_value(text):
    """The % in a cell: '23.1%' or the bracketed rate in '2,179 (23.1%)'; None when there is none."""
    found = re.search(r"\(?(-?[\d.,]+)%\)?$", str(text).strip())
    return float(found.group(1).replace(",", "")) if found else None


def _heat_fills(b):
    """{(row, col): hex fill} shading each rate column from white (its lowest) to red (its highest). Total ('All …')
    and 'Not recorded' rows are left out of the scale and unshaded."""
    fills = {}
    rows = b["rows"]
    if len(rows) < 3:
        return fills
    skip = {n for n, r in enumerate(rows) if str(r[0]).startswith("All ") or r[0] == "Not recorded"}
    for i, col in enumerate(b["columns"]):
        wanted = col in b["heat"] if b.get("heat") is not None else _is_heat_col(col)
        if i < b["text_cols"] or not wanted:
            continue
        vals = {n: _pct_value(r[i]) for n, r in enumerate(rows) if n not in skip}
        vals = {n: v for n, v in vals.items() if v is not None}
        if len(vals) < 2 or max(vals.values()) == min(vals.values()):
            continue
        lo, hi = min(vals.values()), max(vals.values())
        for n, v in vals.items():
            f = (v - lo) / (hi - lo)
            fills[(n, i)] = "".join(f"{round(a + (z - a) * f):02X}" for a, z in zip(HEAT_LOW, HEAT_HIGH))
    return fills


def _docx_small(doc, text):
    p = doc.add_paragraph()
    p.paragraph_format.space_after = Pt(4)
    run = p.add_run(text)
    run.italic = True
    run.font.size = Pt(docx_styles.NOTE_PT)
    run.font.color.rgb = docx_styles.TEXT_COLOR


def _docx_lead(doc, lead, text, style=None, before=0):
    p = doc.add_paragraph(style=style)
    p.paragraph_format.space_before = Pt(before)
    p.paragraph_format.space_after = Pt(2 if style else 3)
    p.add_run(lead + " ").bold = True
    p.add_run(text)
    return p


def _docx_table(doc, b):
    if not b["header"]:  # label / detail list (methodology, report details) -> bold-label lines
        for r in b["rows"]:
            p = _docx_lead(doc, f"{r[0]}:", " · ".join(r[1:]))
            p.paragraph_format.space_after = Pt(1)
        return
    if b["title"]:
        cap = doc.add_paragraph()
        cap.paragraph_format.space_before = Pt(6)
        cap.paragraph_format.space_after = Pt(2)
        cap.paragraph_format.keep_with_next = True
        cap.add_run(f"Table {b['number']}: {b['title']}").bold = True
    cols, ncols, text_cols = b["columns"], len(b["columns"]), b["text_cols"]
    tbl = doc.add_table(rows=1, cols=ncols)
    tbl.style = "Table Grid"
    tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    tbl.autofit = False
    # Label column(s) get a fixed share of the page; the number columns share the rest
    text_share = {0: 0.0, 1: 0.18, 2: 0.30}.get(text_cols, 0.35)
    widths = [text_share / text_cols if i < text_cols else (1 - text_share) / (ncols - text_cols)
              for i in range(ncols)]

    def align(i):
        return WD_ALIGN_PARAGRAPH.LEFT if i < text_cols else WD_ALIGN_PARAGRAPH.CENTER

    for i, col in enumerate(cols):
        cell = tbl.rows[0].cells[i]
        _set_cell(cell, col, bold=True, color=WHITE, align=align(i))
        _shade(cell, HEADER_FILL)
    heat = _heat_fills(b)
    for n, r in enumerate(b["rows"]):
        cells = tbl.add_row().cells
        total = str(r[0]).startswith("All ")  # e.g. the 'All PAYG accounts' row
        for i, text in enumerate(r):
            _set_cell(cells[i], text, align=align(i), bold=total)
            if (n, i) in heat:
                _shade(cells[i], heat[(n, i)])
            elif n % 2:
                _shade(cells[i], ALT_FILL)
    for r_idx, tr in enumerate(tbl.rows):
        tr._tr.get_or_add_trPr().append(OxmlElement("w:cantSplit"))
        if r_idx == 0:  # repeat the header row when a table runs onto the next page
            tr._tr.get_or_add_trPr().append(OxmlElement("w:tblHeader"))
        for i, cell in enumerate(tr.cells):
            cell.width = Cm(PAGE_WIDTH_CM * widths[i])
    if b["note"]:
        _docx_small(doc, b["note"])


def render_docx(blocks, out_path):
    doc = Document()
    for section in doc.sections:
        section.orientation = WD_ORIENT.LANDSCAPE
        section.page_width, section.page_height = Cm(29.7), Cm(21.0)
        section.left_margin = section.right_margin = Cm(MARGIN_CM)
        section.top_margin = section.bottom_margin = Cm(1.4)
    docx_styles.apply_defaults(doc)  # Calibri, all black: content 11 pt, section titles 13 pt
    doc.styles["Normal"].paragraph_format.space_after = Pt(3)

    for i, b in enumerate(blocks):
        kind = b["type"]
        if kind == "title":
            doc.add_heading(b["text"], level=1).paragraph_format.space_after = Pt(4)
        elif kind == "h2":
            h = doc.add_heading(b["text"], level=2)
            h.paragraph_format.space_before = Pt(10)
            h.paragraph_format.space_after = Pt(3)
        elif kind == "h3":
            h = doc.add_heading(b["text"], level=3)
            h.paragraph_format.space_before = Pt(8)
            h.paragraph_format.space_after = Pt(2)
        elif kind == "label":
            p = doc.add_paragraph()
            p.paragraph_format.space_before = Pt(4)
            p.paragraph_format.space_after = Pt(1)
            p.paragraph_format.keep_with_next = True
            p.add_run(b["text"]).bold = True
        elif kind == "bullet":
            _docx_lead(doc, b["lead"], b["text"], style="List Bullet")
        elif kind == "para":
            _docx_lead(doc, b["lead"], b["text"], before=3)
        elif kind == "table":
            _docx_table(doc, b)
    doc.save(out_path)
    return out_path


def generate(t, meta, out_path, fmt="md"):
    blocks = _number_tables(build_report(t, meta))
    return render_docx(blocks, out_path) if fmt == "docx" else render_markdown(blocks, out_path)
