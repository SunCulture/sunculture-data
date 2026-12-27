"""Inventory of a PBIR report, as markdown: pages, visuals (type, title, position, fields, visual-level filters that
have a condition), slicers with saved
selections, page filters, bookmarks and what triggers them, resources and theme. The starting point of a review or
a layout pass.

usage:
    python -I inventory.py <Report/definition> [--out inventory.md] [--page "Page name" ...]

Positions are absolute (PBIR stores a grouped visual's position relative to its group).
"""
import argparse, json, os, re
from collections import Counter

ap = argparse.ArgumentParser()
ap.add_argument("report_def")
ap.add_argument("--out")
ap.add_argument("--page", action="append", default=[])
a = ap.parse_args()
root = a.report_def
out = []
P = out.append


def load(p):
    with open(p, encoding="utf-8-sig") as f:
        return json.load(f)


def lit(o):
    v = (o or {}).get("expr", {}).get("Literal", {}).get("Value")
    return v[1:-1].replace("''", "'") if isinstance(v, str) and v.startswith("'") else v


def field_name(f):
    if not isinstance(f, dict):
        return "?"
    for k in ("Column", "Measure"):
        if k in f:
            x = f[k]
            return f"{x['Expression'].get('SourceRef', {}).get('Entity', '?')}[{x.get('Property')}]" + (" (m)" if k == "Measure" else "")
    if "Aggregation" in f:
        return "Agg:" + field_name(f["Aggregation"].get("Expression"))
    if "HierarchyLevel" in f:
        hl = f["HierarchyLevel"]; ex = hl["Expression"]["Hierarchy"]["Expression"]
        pv = ex.get("PropertyVariationSource")
        base = f"{pv['Expression']['SourceRef'].get('Entity')}[{pv['Property']}]" if pv else "hierarchy"
        return f"{base}.{hl['Level']} (date hierarchy)"
    return next(iter(f), "?")


def title_of(v):
    t = v.get("visual", {}).get("visualContainerObjects", {}).get("title", [{}])
    return lit(t[0].get("properties", {}).get("text")) if t else None


def text_of(v):
    paras = v.get("visual", {}).get("objects", {}).get("general", [{}])[0].get("properties", {}).get("paragraphs", [])
    return " ".join(r.get("value", "") for p in paras for r in p.get("textRuns", [])).strip()


def where_text(f):
    s = json.dumps(f.get("filter", {}).get("Where", ""))
    vals = re.findall(r'"Value": "([^"]+)"', s)
    return ("not " if '"Not"' in s else "") + ", ".join(v.strip("'") for v in vals[:6]) + (" …" if len(vals) > 6 else "")


pages_dir = os.path.join(root, "pages")
pmeta = load(os.path.join(pages_dir, "pages.json"))
order = pmeta["pageOrder"]
rep = load(os.path.join(root, "report.json"))
pname = {p: load(os.path.join(pages_dir, p, "page.json"))["displayName"] for p in order}

# bookmark triggers
triggers = Counter()
allvis = {}
for p in order:
    vd = os.path.join(pages_dir, p, "visuals")
    for n in os.listdir(vd) if os.path.isdir(vd) else []:
        v = load(os.path.join(vd, n, "visual.json"))
        allvis[(p, n)] = v
        for l in v.get("visual", {}).get("visualContainerObjects", {}).get("visualLink", []):
            pr = l.get("properties", {})
            if lit(pr.get("type")) == "Bookmark":
                triggers[lit(pr.get("bookmark"))] += 1

P(f"# Report inventory\n\nSource: `{os.path.abspath(root)}`\n")
th = rep.get("themeCollection", {})
P(f"- Theme: base `{th.get('baseTheme', {}).get('name')}`, custom `{th.get('customTheme', {}).get('name')}`")
P(f"- Custom visuals: {rep.get('publicCustomVisuals', []) or 'none'}")
res = [i["name"] for pk in rep.get("resourcePackages", []) if pk["name"] == "RegisteredResources" for i in pk.get("items", [])]
P(f"- Registered resources: {len(res)}")
pane = rep.get("objects", {}).get("outspacePane", [{}])[0].get("properties", {})
P(f"- Filter pane: visible={lit(pane.get('visible'))} expanded={lit(pane.get('expanded'))}")
for f in rep.get("filterConfig", {}).get("filters", []):   # they apply to every page: check them before calling a page unfiltered
    P(f"- Report filter (all pages): {field_name(f.get('field'))}" + (f" = {where_text(f)}" if "filter" in f else " (no condition)"))
P(f"- Landing page: {pname.get(pmeta.get('landingPageName'), pmeta.get('landingPageName'))}\n")

P("## Pages\n\n| # | Page | Size | Hidden | Visuals | Slicers | Page filters | Types |\n|---|---|---|---|---|---|---|---|")
for i, p in enumerate(order, 1):
    pg = load(os.path.join(pages_dir, p, "page.json"))
    vs = [v for (pp, _), v in allvis.items() if pp == p]
    types = Counter(v.get("visual", {}).get("visualType", "group") for v in vs)
    P(f"| {i} | {pg['displayName']} | {pg.get('width')}×{pg.get('height')} | {'yes' if pg.get('visibility') == 'HiddenInViewMode' else ''} | "
      f"{len(vs)} | {types.get('slicer', 0)} | {len(pg.get('filterConfig', {}).get('filters', []))} | "
      f"{', '.join(f'{t} {n}' for t, n in types.most_common(5))} |")

for p in order:
    pg = load(os.path.join(pages_dir, p, "page.json"))
    if a.page and pg["displayName"] not in a.page:
        continue
    vis = {n: v for (pp, n), v in allvis.items() if pp == p}

    def abspos(n):
        q = vis[n]["position"]
        x, y = q.get("x", 0), q.get("y", 0)
        g = vis[n].get("parentGroupName")
        while g and g in vis:
            x += vis[g]["position"].get("x", 0); y += vis[g]["position"].get("y", 0)
            g = vis[g].get("parentGroupName")
        return x, y, q.get("width", 0), q.get("height", 0)

    P(f"\n## {pg['displayName']}\n\n`{p}` · {pg.get('width')}×{pg.get('height')}" + (" · hidden" if pg.get("visibility") == "HiddenInViewMode" else ""))
    for f in pg.get("filterConfig", {}).get("filters", []):
        P(f"- page filter: {field_name(f.get('field'))}" + (f" = {where_text(f)}" if "filter" in f else " (no condition)"))
    P("\n| Visual | Type | x, y, w, h | Group | Title / text | Fields |\n|---|---|---|---|---|---|")
    for n in sorted(vis, key=lambda n: (round(abspos(n)[1] / 20), abspos(n)[0])):
        v = vis[n]
        typ = v.get("visual", {}).get("visualType") or "group: " + v.get("visualGroup", {}).get("displayName", "")
        x, y, w, h = abspos(n)
        qs = v.get("visual", {}).get("query", {}).get("queryState", {})
        flds = "; ".join(f"{r}: " + ", ".join(field_name(pr.get("field")) + (f" as \"{pr['displayName']}\"" if pr.get("displayName") else "")
                                              for pr in st.get("projections", [])) for r, st in qs.items())
        vf = [f"{field_name(f.get('field'))} = {where_text(f)}" for f in v.get("filterConfig", {}).get("filters", []) if "filter" in f]
        if vf:
            flds += "; filters: " + "; ".join(vf)
        extra = title_of(v) or text_of(v)
        if typ == "slicer":
            o = v["visual"].get("objects", {})
            mode = lit(o.get("data", [{}])[0].get("properties", {}).get("mode"))
            sel = o.get("general", [{}])[0].get("properties", {}).get("filter")
            extra = f"slicer {mode}" + (f"; selected: {where_text(sel)}" if sel else "")
        link = v.get("visual", {}).get("visualContainerObjects", {}).get("visualLink", [{}])[0].get("properties", {}) if typ == "actionButton" else {}
        if link:
            tgt = lit(link.get("navigationSection")) or lit(link.get("bookmark"))
            extra = f"{lit(link.get('type'))} → {pname.get(tgt, tgt)}"
        hid = " (hidden)" if v.get("isHidden") else ""
        P(f"| `{n[:12]}` | {typ}{hid} | {x:.0f}, {y:.0f}, {w:.0f}, {h:.0f} | {(v.get('parentGroupName') or '')[:8]} | {(extra or '').replace('|', '/')[:90]} | {flds[:160] + (flds[flds.find('; filters: '):] if '; filters: ' in flds[160:] else '')} |")

bdir = os.path.join(root, "bookmarks")
if os.path.isdir(bdir):
    P("\n## Bookmarks\n\n| Bookmark | Page | Targets | suppressData | Triggered by |\n|---|---|---|---|---|")
    for f in sorted(os.listdir(bdir)):
        if f.endswith(".bookmark.json"):
            b = load(os.path.join(bdir, f))
            o = b.get("options", {})
            sec = b.get("explorationState", {}).get("activeSection")
            P(f"| {b.get('displayName')} | {pname.get(sec, sec)} | {len(o.get('targetVisualNames', [])) or 'all'} | {o.get('suppressData')} | {triggers.get(b['name'], 0)} button(s) |")
else:
    P("\n## Bookmarks\n\nnone")

text = "\n".join(out) + "\n"
if a.out:
    open(a.out, "w", encoding="utf-8").write(text)
    print(f"wrote {a.out}")
else:
    print(text)
