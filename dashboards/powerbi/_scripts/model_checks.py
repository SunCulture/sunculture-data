"""Check a dashboard against _templates/STANDARDS.md and print the facts a review needs, as markdown: a Standards
check table (Pass / Fail with detail) plus the lists behind each Fail. Paste-ready for the README's
"Review - <version>" section (Findings, Standards check, Model).

usage:
    python -I model_checks.py <model.bim> <Report/definition> [--usage usage.json] [--out checks.md]

<model.bim>: from convert_model.ps1 (TMDL -> bim) or pbix_to_pbip.ps1 -BimOut.
--usage: model_usage.py --json output (run with --ignore-empty-filters) for the unused-object rows.
Model size needs the running engine: model_size.ps1.
"""
import argparse, json, os, re
from collections import Counter

ap = argparse.ArgumentParser()
ap.add_argument("bim")
ap.add_argument("report_def")
ap.add_argument("--usage")
ap.add_argument("--out")
a = ap.parse_args()

m = json.load(open(a.bim, encoding="utf-8-sig"))["model"]
root = a.report_def
usage = json.load(open(a.usage, encoding="utf-8-sig")) if a.usage else None
out = []
P = out.append


def expr(x):
    e = x.get("expression")
    return "\n".join(e) if isinstance(e, list) else (e or "")


def strip_comments(s):
    s = re.sub(r"/\*.*?\*/", "", s, flags=re.S)
    s = re.sub(r"(//|--)[^\n]*", "", s)
    return re.sub(r'"(?:[^"]|"")*"', '""', s)   # string literals


def names(xs, n=12):
    xs = list(xs)
    return ", ".join(f"`{x}`" for x in xs[:n]) + (f" … (+{len(xs) - n})" if len(xs) > n else "")


def load(p):
    with open(p, encoding="utf-8-sig") as f:
        return json.load(f)


AUTO = re.compile(r"^(LocalDateTable_|DateTableTemplate_)")
tables = m["tables"]
data_tables = [t for t in tables if not AUTO.match(t["name"])]
auto_tables = [t for t in tables if AUTO.match(t["name"])]
rels = m.get("relationships", [])
auto_rels = [r for r in rels if AUTO.match(r.get("toTable", "")) or AUTO.match(r.get("fromTable", ""))]
data_rels = [r for r in rels if r not in auto_rels]
measures = [(t["name"], ms) for t in tables for ms in t.get("measures", [])]
calc_cols = [(t["name"], c) for t in data_tables for c in t.get("columns", []) if c.get("type") == "calculated"]
data_cols = [(t["name"], c) for t in data_tables for c in t.get("columns", []) if c.get("type") not in ("calculated", "rowNumber", "calculatedTableColumn")]
anns = {x["name"]: x.get("value") for x in m.get("annotations", [])}


def part_src(t):
    p = (t.get("partitions") or [{}])[0].get("source", {})
    return p.get("type", ""), (("\n".join(p["expression"]) if isinstance(p.get("expression"), list) else p.get("expression")) or "")


# ------------------------------------------------------------------ model facts
pii_rx = re.compile(r"phone|mobile|msisdn|next.?of.?kin|national.?id|id.?number|identification|passport|dob|birth|"
                    r"gps|latitude|longitude|credit.?score|email|customer.?name|full.?name|referral.?name|id.?front|id.?back|selfie|photo|pic", re.I)
pii = [(t, c["name"]) for t, c in data_cols if pii_rx.search(c["name"])]
hardcoded = [t["name"] for t in data_tables if re.search(r"\bDATATABLE\s*\(|Table\.FromRows\s*\(", part_src(t)[1]) and t["name"] != "_Measures"]  # #table(...) is allowed: refresh-time tables
non_dataflow = [t["name"] for t in data_tables if part_src(t)[0] == "m" and t["name"] != "_Measures"
                and not re.search(r"PowerPlatform\.Dataflows|PowerBI\.Dataflows|Sql\.Database|ClickHouse|Odbc\.|#table\s*\(|Table\.FromRows", part_src(t)[1])
                and not re.search(r"^\s*let\s+Source\s*=\s*#?\"?[\w ]+\"?\s*,", part_src(t)[1])]
pq_logic = [t["name"] for t in data_tables if part_src(t)[0] == "m" and re.search(r"Table\.(SelectRows|NestedJoin|Join|Group|Distinct|ReplaceValue|AddColumn)", part_src(t)[1])]
date_tables = [t["name"] for t in data_tables if t.get("dataCategory") == "Time"]
bidir = [f"{r['fromTable']}[{r['fromColumn']}] ↔ {r['toTable']}[{r['toColumn']}]" for r in data_rels if r.get("crossFilteringBehavior") == "bothDirections"]
m2m = [f"{r['fromTable']}[{r['fromColumn']}] → {r['toTable']}[{r['toColumn']}]" for r in data_rels if r.get("toCardinality") == "many" or r.get("fromCardinality") == "one"]
inactive = [f"{r['fromTable']}[{r['fromColumn']}] → {r['toTable']}[{r['toColumn']}]" for r in data_rels if r.get("isActive") is False]
outside = [f"{t}[{ms['name']}]" for t, ms in measures if t != "_Measures"]
holders = sorted({t for t, _ in measures if t != "_Measures"})
no_desc = [ms["name"] for _, ms in measures if not ms.get("description")]
no_fmt = [ms["name"] for _, ms in measures if not ms.get("formatString") and not ms.get("formatStringDefinition")]
no_folder = [ms["name"] for t, ms in measures if t == "_Measures" and not ms.get("displayFolder")]
slash = [ms["name"] for _, ms in measures if re.search(r"[^/]/[^/*]", strip_comments(expr(ms)))]
fmt_ym = [f"{t}[{x['name']}]" for t, x in measures + calc_cols if re.search(r'FORMAT\s*\([^)]*"y{2,4}\W?m', expr(x), re.I)]
dotdate = [f"{t}[{x['name']}]" for t, x in measures + calc_cols if re.search(r"\]\s*\.\s*\[(Date|Year|Month|Quarter|Day)\]", expr(x))]
rowlookup = [f"{t}[{c['name']}]" for t, c in calc_cols if re.search(r"LOOKUPVALUE|\bCALCULATE\s*\(|FILTER\s*\(\s*ALL", expr(c), re.I)]
visible_keys = [f"{t}[{c['name']}]" for t, c in data_cols if not c.get("isHidden") and re.search(r"(^|_)(id|key|sk)$|Id$|_sort$|sort_?order|index$", c["name"])]
roles = m.get("roles", [])

# ------------------------------------------------------------------ report facts
pages_dir = os.path.join(root, "pages")
order = load(os.path.join(pages_dir, "pages.json"))["pageOrder"]
rep = load(os.path.join(root, "report.json"))
pages = []
for p in order:
    pg = load(os.path.join(pages_dir, p, "page.json"))
    vd = os.path.join(pages_dir, p, "visuals")
    vis = [load(os.path.join(vd, n, "visual.json")) for n in (os.listdir(vd) if os.path.isdir(vd) else [])]
    pages.append((pg, vis))
names_of = lambda vis: [v["name"] for v in vis]
sizes = Counter(f"{pg.get('width')}×{pg.get('height')}" for pg, _ in pages)
hidden_pages = [pg["displayName"] for pg, _ in pages if pg.get("visibility") == "HiddenInViewMode"]
slicers = {pg["displayName"]: sum(1 for v in vis if v.get("visual", {}).get("visualType") == "slicer") for pg, vis in pages}
nonnav = {pg["displayName"]: sum(1 for v in vis if not v["name"].startswith("nav") and "visualGroup" not in v) for pg, vis in pages}
has_sidebar = all("navBackground" in names_of(vis) for _, vis in pages) if pages else False
nav_buttons = sum(1 for _, vis in pages for v in vis if not v["name"].startswith("nav") and
                  any((l.get("properties", {}).get("type", {}).get("expr", {}).get("Literal", {}).get("Value")) in ("'PageNavigation'", "'Bookmark'")
                      for l in v.get("visual", {}).get("visualContainerObjects", {}).get("visualLink", [])))
bdir = os.path.join(root, "bookmarks")
bookmarks = [f for f in os.listdir(bdir) if f.endswith(".bookmark.json")] if os.path.isdir(bdir) else []
theme = rep.get("themeCollection", {}).get("customTheme", {}).get("name")
custom_visuals = rep.get("publicCustomVisuals", [])
custom_used = {v.get("visual", {}).get("visualType") for _, vis in pages for v in vis}
unused_cv = [c for c in custom_visuals if c not in custom_used]
report_text = "".join(open(os.path.join(dp, f), encoding="utf-8-sig").read() for dp, _, fs in os.walk(root) for f in fs if f.endswith(".json"))
hier_refs = report_text.count('"HierarchyLevel"')
ext_urls = sorted(set(re.findall(r"'(https?://[^']+\.(?:png|jpe?g|gif|svg))'", report_text)))
refreshed = re.search(r'"Property":\s*"[^"]*(refresh|as of|updated)[^"]*"', report_text, re.I) is not None
chart_types = {"lineChart", "columnChart", "clusteredColumnChart", "barChart", "clusteredBarChart", "areaChart", "pieChart", "donutChart", "lineClusteredColumnComboChart", "lineStackedColumnComboChart"}
dual_axis = [v.get("visual", {}).get("visualType") for _, vis in pages for v in vis if v.get("visual", {}).get("visualType", "").startswith("line") and "Combo" in v.get("visual", {}).get("visualType", "")]
titles = []
for pg, vis in pages:
    for v in vis:
        t = v.get("visual", {}).get("visualType")
        tt = v.get("visual", {}).get("visualContainerObjects", {}).get("title", [{}])
        txt = (tt[0].get("properties", {}).get("text", {}).get("expr", {}).get("Literal", {}).get("Value") or "").strip("'") if tt else ""
        if t in chart_types and not re.match(r"chart\s*\d+\s*:", txt, re.I):
            titles.append(f"{pg['displayName']}: {txt}")
        if t in ("pivotTable", "tableEx") and txt and not re.match(r"Table \d+: ", txt):
            titles.append(f"{pg['displayName']}: {txt}")

# ------------------------------------------------------------------ output
P(f"# Checks against STANDARDS.md\n\nModel `{os.path.basename(a.bim)}` · report `{os.path.abspath(root)}`\n")
P("## Model\n")
P(f"- Tables: {len(tables)} ({len(data_tables)} data, {len(auto_tables)} auto date/time)")
P(f"- Relationships: {len(rels)} ({len(data_rels)} between data tables, {len(auto_rels)} to auto date/time tables)")
P(f"- Measures: {len(measures)} ({', '.join(f'{t} {n}' for t, n in Counter(t for t, _ in measures).most_common())})")
P(f"- Calculated columns: {len(calc_cols)} ({', '.join(f'{t} {n}' for t, n in Counter(t for t, _ in calc_cols).most_common())})")
P(f"- Data columns: {len(data_cols)}")
P(f"- Pages: {len(pages)} ({len(hidden_pages)} hidden); sizes {dict(sizes)}; bookmarks {len(bookmarks)}")
if usage:
    P(f"- Unused (model_usage.py): {len(usage['unused_tables'])} tables, {len(usage['unused_measures'])} measures, "
      f"{len(usage['unused_calc_columns'])} calc columns, {len(usage['unused_data_columns'])} data columns; "
      f"{len(usage['broken_refs'])} broken DAX refs; {len(usage['report_unresolved'])} report refs to missing fields")
P("\n| Table | Source | Columns | Calc columns | Measures | Notes |\n|---|---|---|---|---|---|")
for t in data_tables:
    kind, src = part_src(t)
    srcname = ("calculated" if kind == "calculated" else
               "dataflow" if re.search(r"Dataflows", src) else
               "hard-coded" if t["name"] in hardcoded else kind or "?")
    ent = re.search(r'entity="([^"]+)"|\[entity="([^"]+)"\]|entity\s*=\s*"([^"]+)"', src)
    notes = []
    if ent:
        notes.append(f"entity `{next(g for g in ent.groups() if g)}`")
    if t.get("dataCategory") == "Time":
        notes.append("marked Date table")
    if t["name"] in pq_logic:
        notes.append("filters/joins in Power Query")
    P(f"| `{t['name']}` | {srcname} | {sum(1 for c in t.get('columns', []) if c.get('type') not in ('calculated', 'rowNumber'))} | "
      f"{sum(1 for c in t.get('columns', []) if c.get('type') == 'calculated')} | {len(t.get('measures', []))} | {'; '.join(notes)} |")

checks = [
    ("All tables from dataflows (or a governed view)", not non_dataflow, names(non_dataflow)),
    ("No hard-coded data (`DATATABLE`, `Table.FromRows`)", not hardcoded, names(hardcoded)),
    ("Business logic upstream (no filters/joins in Power Query)", not pq_logic, names(pq_logic)),
    ("Only needed columns; no unneeded personal data", (usage is None or not usage["unused_data_columns"]) and not pii,
     (f"{len(usage['unused_data_columns'])} unused data columns; " if usage else "") + (f"personal data: {names(f'{t}[{c}]' for t, c in pii)}" if pii else "")),
    ("Auto date/time off", anns.get("__PBI_TimeIntelligenceEnabled") == "0" and not auto_tables, f"{len(auto_tables)} auto-date tables, {hier_refs} date-hierarchy refs in the report"),
    ("One marked Date table", len(date_tables) == 1, names(date_tables) or "none marked"),
    ("Single-direction, many-to-one relationships", not bidir and not m2m, "; ".join(filter(None, [f"both directions: {names(bidir)}" if bidir else "", f"many-to-many: {names(m2m)}" if m2m else ""]))),
    ("No row-by-row lookups in calculated columns", not rowlookup, names(rowlookup)),
    ("All measures in `_Measures`, with display folders", not outside and not no_folder,
     (f"{len(outside)} measures on {names(holders)}" if outside else "") + (f"; {len(no_folder)} without a folder" if no_folder else "")),
    ("Every measure has a description", not no_desc, f"{len(no_desc)} of {len(measures)} without"),
    ("Every measure has a format string", not no_fmt, f"{len(no_fmt)}: {names(no_fmt)}" if no_fmt else ""),
    ("No unused tables, measures or calculated columns", usage is not None and not (usage["unused_tables"] or usage["unused_measures"] or usage["unused_calc_columns"]),
     "run model_usage.py and pass --usage" if usage is None else f"{len(usage['unused_tables'])} tables, {len(usage['unused_measures'])} measures, {len(usage['unused_calc_columns'])} calc columns"),
    ("`DIVIDE()` for division", not slash, names(slash)),
    ('No `FORMAT(date, "yyyymm")` time logic', not fmt_ym, names(fmt_ym)),
    ("No `.[Date]` auto-date references in DAX", not dotdate, names(dotdate)),
    ("Technical columns hidden", not visible_keys, names(visible_keys)),
    ("RLS roles where the audience goes beyond the team", bool(roles), f"{len(roles)} roles"),
    ("Theme from `_templates`", (theme or "").lower().startswith("sunculture.json"), f"`{theme}`"),
    ("Canvas 1280 × 720 on every page", set(sizes) == {"1280×720"}, ", ".join(f"{k} ({v})" for k, v in sizes.items())),
    ("Sidebar navigation, no old page buttons or navigation bookmarks", has_sidebar and not nav_buttons,
     ("sidebar " + ("on every page" if has_sidebar else "missing")) + f"; {nav_buttons} other page/bookmark buttons; {len(bookmarks)} bookmarks"),
    ("≤ 6 slicers per page", all(n <= 6 for n in slicers.values()), names(f"{k} ({v})" for k, v in slicers.items() if v > 6)),
    ("≤ ~20 visuals per page (sidebar not counted)", all(n <= 20 for n in nonnav.values()), names(f"{k} ({v})" for k, v in nonnav.items() if v > 20)),
    ('"Last refreshed" card', refreshed, ""),
    ("Titles: charts and tables numbered per page", not titles, names(titles, 6)),
    ("No dual-axis charts", not dual_axis, names(dual_axis)),
    ("No images from external URLs", not ext_urls, names(ext_urls, 4)),
    ("No unused custom visuals", not unused_cv, names(unused_cv)),
    ("No visuals or filters on missing fields", usage is not None and not usage["report_unresolved"],
     "run model_usage.py" if usage is None else f"{len(usage['report_unresolved'])} refs to missing fields"),
]
P("\n## Standards check\n\n| # | Item | Result | Detail |\n|---|---|---|---|")
for i, (item, ok, detail) in enumerate(checks, 1):
    P(f"| {i} | {item} | {'Pass' if ok else 'Fail'} | {detail if not ok or detail else ''} |")

P("\n## Details\n")
P(f"- Hidden pages: {names(hidden_pages) or 'none'}")
P(f"- Slicers per page: {', '.join(f'{k} {v}' for k, v in slicers.items())}")
P(f"- Visuals per page (sidebar not counted): {', '.join(f'{k} {v}' for k, v in nonnav.items())}")
P(f"- Inactive relationships: {names(inactive) or 'none'}")
P(f"- Measures without a format string: {names(no_fmt, 40) or 'none'}")
P(f"- Divisions with `/`: {names(slash, 40) or 'none'}")
P(f"- Personal-data columns: {names((f'{t}[{c}]' for t, c in pii), 40) or 'none'}")
if usage:
    by_t = Counter(t for t, _ in usage["unused_data_columns"])
    tot = Counter(t["name"] for t in data_tables for c in t.get("columns", []) if c.get("type") not in ("calculated", "rowNumber"))
    P(f"- Unused data columns by table: {', '.join(f'`{t}` {n} of {tot.get(t)}' for t, n in by_t.most_common())}")
    P(f"- Unused measures: {names(('.'.join(x) for x in usage['unused_measures']), 40) or 'none'}")
    P(f"- Unused calculated columns: {names(('.'.join(x) for x in usage['unused_calc_columns'] if not AUTO.match(x[0])), 40) or 'none'}")

text = "\n".join(out) + "\n"
if a.out:
    open(a.out, "w", encoding="utf-8").write(text)
    print(f"wrote {a.out}")
else:
    print(text)
