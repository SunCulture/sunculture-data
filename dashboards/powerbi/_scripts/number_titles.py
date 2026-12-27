"""Number the chart and table titles on every page of a .pbip report: "Chart 1: …", "Table 1: …".

usage:
    python -I number_titles.py "<path>/<Name>.Report/definition" [--page "Sales Details"] [--dry-run]

Each page counts its charts and its tables separately, in reading order: top to bottom, then left to right
(visuals whose tops are within 8 px count as one row; positions inside groups are made absolute). An old
"Chart n:" / "Table n:" prefix is replaced and a leading "# " / "# of " dropped ("# of refunds by quarter" ->
"Refunds by quarter"), so it is safe to run again after visuals are
added, moved or removed. Hidden visuals, and charts or tables whose title is switched off or empty, are skipped
and listed. Close the report in Desktop first.
"""
import argparse, json, os, re

TABLES = {"tableEx", "pivotTable", "table", "matrix"}
CHARTS = {"barChart", "columnChart", "clusteredBarChart", "clusteredColumnChart", "hundredPercentStackedBarChart",
          "hundredPercentStackedColumnChart", "lineChart", "areaChart", "stackedAreaChart", "lineClusteredColumnComboChart",
          "lineStackedColumnComboChart", "ribbonChart", "waterfallChart", "donutChart", "pieChart", "funnel", "treemap",
          "scatterChart", "map", "filledMap", "shapeMap", "azureMap", "decompositionTreeVisual"}
PREFIX = re.compile(r"^\s*(?:(?:chart|table|figure|fig\.?)\s*\d+\s*[:.\-–]\s*)?", re.I)


def bare(title):
    """title without its number prefix; '# Sales by X' -> 'Sales by X', '# of refunds by X' -> 'Refunds by X'"""
    t = PREFIX.sub("", title, count=1).strip()
    m = re.match(r"#\s*(of\s+)?(.*)", t, re.I | re.S)
    if m:
        t = m.group(2)
        t = t[:1].upper() + t[1:] if m.group(1) else t
    return t
ROW_TOL = 8


def J(p):
    with open(p, encoding="utf-8-sig") as f:
        return json.load(f)


def W(p, d):
    with open(p, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(d, indent=2, ensure_ascii=False) + "\n")


def title_prop(v):
    t = v.get("visual", {}).get("visualContainerObjects", {}).get("title") or []
    return t[0].setdefault("properties", {}) if t else None


def text_of(props):
    val = (props or {}).get("text", {}).get("expr", {}).get("Literal", {}).get("Value") or ""
    return val[1:-1].replace("''", "'") if val.startswith("'") else ""


def shown(props):
    return (props or {}).get("show", {}).get("expr", {}).get("Literal", {}).get("Value") != "false"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("report_def")
    ap.add_argument("--page", action="append", help="page display name (repeatable); default every page")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    pages_dir = os.path.join(a.report_def, "pages")
    order = J(os.path.join(pages_dir, "pages.json")).get("pageOrder") or sorted(os.listdir(pages_dir))
    changed = 0
    for pid in order:
        pdir = os.path.join(pages_dir, pid)
        if not os.path.isdir(pdir):
            continue
        pname = J(os.path.join(pdir, "page.json"))["displayName"]
        if a.page and pname not in a.page:
            continue
        vdir = os.path.join(pdir, "visuals")
        vis = {n: J(os.path.join(vdir, n, "visual.json")) for n in os.listdir(vdir)} if os.path.isdir(vdir) else {}

        def abspos(n):
            p = vis[n].get("position", {}); x, y = p.get("x", 0), p.get("y", 0)
            g = vis[n].get("parentGroupName")
            while g and g in vis:
                x += vis[g]["position"].get("x", 0); y += vis[g]["position"].get("y", 0)
                g = vis[g].get("parentGroupName")
            return x, y

        def hidden(n):
            g, v = n, vis[n]
            while v:
                if v.get("isHidden"):
                    return True
                g = v.get("parentGroupName"); v = vis.get(g) if g else None
            return False

        items, skipped = [], []
        for n, v in vis.items():
            t = v.get("visual", {}).get("visualType")
            kind = "Table" if t in TABLES else "Chart" if t in CHARTS else None
            if not kind:
                continue
            props = title_prop(v)
            if hidden(n) or not shown(props) or not text_of(props).strip():
                why = ("hidden" if hidden(n) else "title off" if not shown(props)
                       else f"title from measure {props['text']['expr']['Measure']['Property']}" if "Measure" in (props or {}).get("text", {}).get("expr", {})
                       else "no title")
                skipped.append(f"{t} {n[:12]} ({why})")
                continue
            items.append((kind, n, *abspos(n)))
        rows = []
        for it in sorted(items, key=lambda i: i[3]):
            if rows and abs(it[3] - rows[-1][0]) <= ROW_TOL:
                rows[-1][1].append(it)
            else:
                rows.append([it[3], [it]])
        count = {"Chart": 0, "Table": 0}
        print(f"## {pname}")
        for _, row in rows:
            for kind, n, x, y in sorted(row, key=lambda i: i[2]):
                count[kind] += 1
                props = title_prop(vis[n])
                old = text_of(props)
                new = f"{kind} {count[kind]}: {bare(old)}"
                mark = "  " if new == old else "* "
                print(f"{mark}{new}" + ("" if new == old else f"    (was: {old})"))
                if new != old:
                    props["text"] = {"expr": {"Literal": {"Value": "'" + new.replace("'", "''") + "'"}}}
                    changed += 1
                    if not a.dry_run:
                        W(os.path.join(vdir, n, "visual.json"), vis[n])
        for s in skipped:
            print(f"  skipped: {s}")
    print(f"{'would change' if a.dry_run else 'changed'}: {changed} titles")


if __name__ == "__main__":
    main()
