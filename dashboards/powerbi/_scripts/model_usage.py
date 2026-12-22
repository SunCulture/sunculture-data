"""Model usage analyser for a Power BI report + semantic model.

Finds which tables / columns / measures are reachable from the report
(visuals, filters, sort, conditional formatting) by closing over DAX
dependencies, relationships, sort-by columns and hierarchies.  Everything
else is a candidate for deletion.

Usage:
    python -I model_usage.py <model.bim> <report_definition_dir> [--skip-page NAME ...] [--ignore-empty-filters] [--json out.json]

    <model.bim>               TOM JSON (JsonSerializer.SerializeDatabase output, or model.bim)
    <report_definition_dir>   PBIR folder holding report.json + pages/
    --skip-page               page displayName (or id) to treat as deleted; repeatable

Notes:
  * DAX names are case-insensitive, so every key is lower-cased.
  * PBIR field refs are matched on SourceRef Entity, or a Source alias
    resolved through the query's From list.
  * A DAX column ref followed by .[Date] etc. marks the column's auto-date
    variation (LocalDateTable) as used.
"""
import argparse
import json
import os
import re
import sys
from collections import defaultdict


def lc(s):
    return (s or "").lower()


# ---------------------------------------------------------------- report refs
def walk(o, fn, ctx):
    if isinstance(o, dict):
        if "From" in o and isinstance(o["From"], list):
            ctx = dict(ctx)
            for f in o["From"]:
                if isinstance(f, dict) and "Name" in f and "Entity" in f:
                    ctx[f["Name"]] = f["Entity"]
        fn(o, ctx)
        for v in o.values():
            walk(v, fn, ctx)
    elif isinstance(o, list):
        for v in o:
            walk(v, fn, ctx)


def entity_of(expr, ctx):
    sr = (expr or {}).get("SourceRef") or {}
    if "Entity" in sr:
        return sr["Entity"]
    if "Source" in sr:
        return ctx.get(sr["Source"])
    return None


def report_refs(def_dir, skip_pages, ignore_empty_filters=False, empty_out=None):
    """Return {page_label: set((table, name))} for every file in the report.

    With ignore_empty_filters, visual-level filter entries that have no condition (no "filter" key) do not count as use
    (page- and report-level ones still do: they are filter-pane options);
    their fields are listed in empty_out so the entries can be removed together with the objects.
    """
    refs = defaultdict(set)
    pages_dir = os.path.join(def_dir, "pages")
    page_names = {}
    if os.path.isdir(pages_dir):
        for pid in os.listdir(pages_dir):
            pj = os.path.join(pages_dir, pid, "page.json")
            if os.path.isfile(pj):
                with open(pj, encoding="utf-8") as fh:
                    page_names[pid] = json.load(fh).get("displayName", pid)

    def collector(bucket):
        def fn(o, ctx):
            # date hierarchy at any depth, e.g. HierarchyLevel > Hierarchy > Expression > PropertyVariationSource
            if isinstance(o.get("PropertyVariationSource"), dict):
                pv = o["PropertyVariationSource"]
                t = entity_of(pv.get("Expression"), ctx)
                if t:
                    bucket.add((t, pv.get("Property")))
                    bucket.add((t, "@variation:" + pv.get("Property", "")))
            if "Property" in o and isinstance(o.get("Expression"), dict):
                ex = o["Expression"]
                if "PropertyVariationSource" in ex:  # date hierarchy on column
                    pv = ex["PropertyVariationSource"]
                    t = entity_of(pv.get("Expression"), ctx)
                    if t:
                        bucket.add((t, pv.get("Property")))
                        bucket.add((t, "@variation:" + pv.get("Property", "")))
                t = entity_of(ex, ctx)
                if t:
                    bucket.add((t, o["Property"]))
            if "Hierarchy" in o and isinstance(o.get("Expression"), dict):
                t = entity_of(o["Expression"], ctx)
                if t:
                    bucket.add((t, "@hierarchy:" + o["Hierarchy"]))
            # bare entity references (e.g. filters on a table)
            if "Entity" in o and "Name" not in o and len(o) <= 2:
                bucket.add((o["Entity"], None))
        return fn

    for root, _dirs, files in os.walk(def_dir):
        for f in files:
            if not f.endswith(".json"):
                continue
            path = os.path.join(root, f)
            rel = os.path.relpath(path, def_dir).replace("\\", "/")
            label = "(report)"
            parts = rel.split("/")
            if parts[0] == "pages" and len(parts) > 2:
                pid = parts[1]
                label = page_names.get(pid, pid)
                if pid in skip_pages or label in skip_pages:
                    continue
            elif parts[0] == "bookmarks":
                label = "(bookmarks)"
            with open(path, encoding="utf-8") as fh:
                try:
                    data = json.load(fh)
                except ValueError:
                    continue
            fc = data.get("filterConfig") if isinstance(data, dict) else None
            # only visual-level cards: an empty page/report filter is a filter-pane option users can still pick
            if ignore_empty_filters and f == "visual.json" and fc and fc.get("filters"):
                empty = [f for f in fc["filters"] if "filter" not in f]
                if empty:
                    data = dict(data)
                    data["filterConfig"] = dict(fc, filters=[f for f in fc["filters"] if "filter" in f])
                    if empty_out is not None:
                        for f in empty:
                            fld = f.get("field", {})
                            kind = next(iter(fld), "?")
                            ent = (fld.get(kind, {}).get("Expression", {}).get("SourceRef", {}) or {}).get("Entity")
                            empty_out.append([rel, kind, ent, fld.get(kind, {}).get("Property")])
            walk(data, collector(refs[label]), {})
    return refs, page_names


# ------------------------------------------------------------------ DAX refs
STR_RE = re.compile(r'"(?:[^"]|"")*"')
COMMENT_RE = re.compile(r"//[^\n]*|--[^\n]*|/\*.*?\*/", re.S)
QUAL_RE = re.compile(r"('(?:[^']|'')+'|[A-Za-z_][\w\.]*)\s*\[([^\]]+)\](\s*\.\s*\[[^\]]+\])?")
UNQUAL_RE = re.compile(r"\[([^\]]+)\]")
TABLE_QUOTED_RE = re.compile(r"'((?:[^']|'')+)'")


def dax_refs(expr, table_names):
    """Return (qualified {(t,c,variation)}, unqualified {name}, tables {t})."""
    if not expr:
        return set(), set(), set()
    if isinstance(expr, list):
        expr = "\n".join(expr)
    s = COMMENT_RE.sub(" ", STR_RE.sub('""', expr))
    qual, tabs = set(), set()

    def q(m):
        t = m.group(1)
        t = t[1:-1].replace("''", "'") if t.startswith("'") else t
        qual.add((lc(t), lc(m.group(2)), bool(m.group(3))))
        tabs.add(lc(t))
        return " "

    s = QUAL_RE.sub(q, s)
    unq = {lc(x) for x in UNQUAL_RE.findall(s)}
    s2 = UNQUAL_RE.sub(" ", s)
    for m in TABLE_QUOTED_RE.findall(s2):
        tabs.add(lc(m.replace("''", "'")))
    words = {lc(w) for w in re.findall(r"[A-Za-z_][\w\.]*", s2)}
    tabs |= words & table_names
    return qual, unq, tabs


# ------------------------------------------------------------------- closure
def analyse(model, refs):
    m = model["model"]
    tables = {lc(t["name"]): t for t in m["tables"]}
    tnames = set(tables)
    measure_home = {}
    for t in m["tables"]:
        for ms in t.get("measures", []):
            measure_home[lc(ms["name"])] = lc(t["name"])
    cols = {(lc(t["name"]), lc(c["name"])): c for t in m["tables"] for c in t.get("columns", [])}

    # node ids: ("t", table) ("c", table, col) ("m", measure)
    edges = defaultdict(set)

    def add_dax(src, expr, home):
        qual, unq, tabs = dax_refs(expr, tnames)
        for t, c, var in qual:
            if (t, c) in cols:
                edges[src].add(("c", t, c))
                if var:
                    edges[src].add(("v", t, c))
            elif c in measure_home:
                edges[src].add(("m", c))
            else:
                edges[src].add(("missing", t, c))
        for n in unq:
            if home and (home, n) in cols:
                edges[src].add(("c", home, n))
            elif n in measure_home:
                edges[src].add(("m", n))
        for t in tabs:
            if t in tnames:
                edges[src].add(("t", t))

    for t in m["tables"]:
        tn = lc(t["name"])
        for c in t.get("columns", []):
            cid = ("c", tn, lc(c["name"]))
            edges[cid].add(("t", tn))
            if c.get("type") == "calculated":
                add_dax(cid, c.get("expression"), tn)
            if c.get("sortByColumn"):
                edges[cid].add(("c", tn, lc(c["sortByColumn"])))
            if c.get("variations"):
                for v in c["variations"]:
                    edges[("v", tn, lc(c["name"]))].add(("t", lc(v.get("defaultHierarchy", {}).get("table", ""))))
                    edges[("v", tn, lc(c["name"]))].add(("t", lc(v.get("relationship", "")) and "@rel:" + v["relationship"]))
        for ms in t.get("measures", []):
            mid = ("m", lc(ms["name"]))
            add_dax(mid, ms.get("expression"), tn)
            fs = (ms.get("formatStringDefinition") or {}).get("expression")
            if fs:
                add_dax(mid, fs, tn)
        for p in t.get("partitions", []):
            if p["source"].get("type") == "calculated":
                add_dax(("t", tn), p["source"].get("expression"), None)
        for h in t.get("hierarchies", []):
            hid = ("h", tn, lc(h["name"]))
            for lv in h.get("levels", []):
                edges[hid].add(("c", tn, lc(lv["column"])))
        for r in t.get("calculationGroup", {}).get("calculationItems", []) if t.get("calculationGroup") else []:
            add_dax(("t", tn), r.get("expression"), tn)
    rel_by_name = {r["name"]: r for r in m.get("relationships", [])}
    for tn, t in tables.items():
        for c in t.get("columns", []):
            for v in c.get("variations", []) or []:
                vid = ("v", tn, lc(c["name"]))
                edges[vid] = {("t", lc(v.get("defaultHierarchy", {}).get("table", "")))}
                r = rel_by_name.get(v.get("relationship"))
                if r:
                    edges[vid].add(("c", lc(r["toTable"]), lc(r["toColumn"])))
                    edges[vid].add(("t", lc(r["toTable"])))
    for role in m.get("roles", []):
        for tp in role.get("tablePermissions", []):
            add_dax(("role", role["name"]), tp.get("filterExpression"), lc(tp["name"]))

    # seeds from report
    seeds = set()
    unresolved = set()
    for label, items in refs.items():
        for t, n in items:
            tl = lc(t)
            if n is None:
                seeds.add(("t", tl))
            elif n.startswith("@variation:"):
                seeds.add(("v", tl, lc(n.split(":", 1)[1])))
            elif n.startswith("@hierarchy:"):
                seeds.add(("h", tl, lc(n.split(":", 1)[1])))
            elif (tl, lc(n)) in cols:
                seeds.add(("c", tl, lc(n)))
            elif lc(n) in measure_home:
                seeds.add(("m", lc(n)))
            else:
                unresolved.add((label, t, n))
    for role in m.get("roles", []):
        seeds.add(("role", role["name"]))

    used = set()
    stack = list(seeds)
    while stack:
        n = stack.pop()
        if n in used:
            continue
        used.add(n)
        if n[0] == "m":
            used.add(("t", measure_home[n[1]]))
        stack.extend(edges.get(n, ()))

    # relationships keep both key columns only if both tables used
    used_tables = {n[1] for n in used if n[0] == "t"}
    for r in m.get("relationships", []):
        f, t2 = lc(r["fromTable"]), lc(r["toTable"])
        if f in used_tables and t2 in used_tables:
            used.add(("c", f, lc(r["fromColumn"])))
            used.add(("c", t2, lc(r["toColumn"])))
    return used, unresolved, edges, measure_home, cols, tables


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("bim")
    ap.add_argument("report_def")
    ap.add_argument("--skip-page", action="append", default=[])
    ap.add_argument("--json")
    ap.add_argument("--ignore-empty-filters", action="store_true",
                    help="visual-level filter entries with no condition don't count as use (remove them with the objects)")
    a = ap.parse_args()
    with open(a.bim, encoding="utf-8-sig") as fh:
        model = json.load(fh)
    empty = []
    refs, _pages = report_refs(a.report_def, set(a.skip_page), a.ignore_empty_filters, empty)
    used, unresolved, edges, measure_home, cols, tables = analyse(model, refs)

    out = {"unused_tables": [], "unused_measures": [], "unused_calc_columns": [],
           "unused_data_columns": [], "broken_refs": [], "report_unresolved": sorted(map(list, unresolved)),
           "empty_filters": empty}
    for tn, t in tables.items():
        if ("t", tn) not in used:
            out["unused_tables"].append(t["name"])
            continue
        for c in t.get("columns", []):
            if c.get("type") == "rowNumber":
                continue
            if ("c", tn, lc(c["name"])) not in used:
                key = "unused_calc_columns" if c.get("type") == "calculated" else "unused_data_columns"
                out[key].append([t["name"], c["name"]])
        for ms in t.get("measures", []):
            if ("m", lc(ms["name"])) not in used:
                out["unused_measures"].append([t["name"], ms["name"]])
    for src, tgts in edges.items():
        for tg in tgts:
            if tg[0] == "missing":
                out["broken_refs"].append([list(src), tg[1], tg[2]])
    js = json.dumps(out, indent=1)
    if a.json:
        with open(a.json, "w", encoding="utf-8") as fh:
            fh.write(js)
    for k, v in out.items():
        print(f"{k}: {len(v)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
