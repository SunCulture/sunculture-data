"""One report page from a config JSON: template header and sidebar chrome, a filter row, a KPI card, and tables.
E.g. ug/sales/v2_20261124/tat_page.json.

usage:
    python -I table_page.py <Report folder> <config.json>

Visuals are cloned from template visuals of one page in the same report (theme, fonts, borders carry over), as in
card_pages.py. Fields: columns are [table, column, label]; measures are ["_Measures", measure, label] (the table
"_Measures" marks a measure). Tables get "Table N: <title>" in config order. Rebuilds the page on each run (same id),
placed after "after"; then rerun sidebar_nav.py.

config keys: page {id, name, after, subtitle}, country, template_page, templates {card, slicer, date_slicer, table},
page_filters_from_template, slicers [{table, column, label, date}], card [[measure, label], ...],
tables [{title, fields, sort: [table, column|measure, "Ascending"|"Descending"], x, y, w, h}], height.
"""
import copy, json, os, shutil, sys

rep, cfg_path = sys.argv[1], sys.argv[2]
C = json.load(open(cfg_path, encoding="utf-8"))
P = os.path.join(rep, "definition", "pages")


def load(p):
    with open(p, encoding="utf-8-sig") as f:
        return json.load(f)


def save(p, o):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(o, f, indent=2, ensure_ascii=False)


pages = load(os.path.join(P, "pages.json"))
pid_by_name = {load(os.path.join(P, p, "page.json"))["displayName"]: p for p in pages["pageOrder"]}
TP = pid_by_name[C["template_page"]]
tv = lambda n: load(os.path.join(P, TP, "visuals", n, "visual.json"))
lit = lambda v: {"expr": {"Literal": {"Value": v}}}


def field(t, n):
    k = "Measure" if t == "_Measures" else "Column"
    return {k: {"Expression": {"SourceRef": {"Entity": t}}, "Property": n}}


def proj(t, n, label=None, active=None):
    p = {"field": field(t, n), "queryRef": f"{t}.{n}", "nativeQueryRef": label or n}
    if active is not None:
        p["active"] = active
    if label:
        p["displayName"] = label
    return p


def place(v, name, x, y, w, h, z):
    v["name"] = name
    v["position"] = {"x": x, "y": y, "z": z, "width": w, "height": h, "tabOrder": z}
    v.pop("filterConfig", None)
    return v


def strip(v):
    o = v["visual"].get("objects", {})
    for k in list(o):
        o[k] = [e for e in o[k] if not ({"metadata", "data"} & set(e.get("selector", {})))]
        if not o[k]:
            del o[k]


def title(v, text):
    vco = v["visual"].setdefault("visualContainerObjects", {})
    vco["title"] = [{"properties": {"show": lit("true" if text else "false")} | ({"text": lit("'" + text.replace("'", "''") + "'")} if text else {})}]


pg = C["page"]
H = C.get("height", 980)
vs = []
for n in os.listdir(os.path.join(P, TP, "visuals")):
    if n.startswith(("nav", "hdr")):
        v = tv(n)
        if n == "hdrTitle":
            v["visual"]["objects"]["general"][0]["properties"]["paragraphs"][1]["textRuns"][0]["value"] = f"{C.get('country', 'Kenya')} \u00b7 {pg['subtitle']}"
        if n in ("navBackground", "navDivider"):
            v["position"]["height"] = H
        vs.append(v)

# filter row
x, n = 224, len(C["slicers"])
dates = sum(1 for s in C["slicers"] if s.get("date"))
w = (1032 - 9 * (n - 1) - 250 * dates) / max(n - dates, 1)
for i, s in enumerate(C["slicers"]):
    t = s.get("table", C.get("table"))
    if s.get("date"):
        v = tv(C["templates"]["date_slicer"]); width = 250
        v["visual"]["query"] = {"queryState": {"Values": {"projections": [proj(t, s["column"], s["label"], True)]}},
                                "sortDefinition": {"sort": [{"field": field(t, s["column"]), "direction": "Ascending"}], "isDefaultSort": True}}
    else:
        v = tv(C["templates"]["slicer"]); width = w
        v["visual"]["query"] = {"queryState": {"Values": {"projections": [proj(t, s["column"], s["label"], True)]}}}
    hdr = v["visual"].setdefault("objects", {}).setdefault("header", [{"properties": {}}])
    hdr[0]["properties"].update({"show": lit("true"), "text": lit(f"'{s['label']}'")})
    vs.append(place(v, f"tpSlicer{i}", round(x, 1), 86, round(width, 1), 60, 4000 + i))
    x += width + 9

# KPI card
if C.get("card"):
    c = tv(C["templates"]["card"])
    c["visual"]["query"] = {"queryState": {"Data": {"projections": [proj("_Measures", m, lab) for m, lab in C["card"]]}}}
    strip(c); title(c, None)
    if "card_border" in C:
        c["visual"].setdefault("objects", {})["border"] = [{"properties": {"show": lit("true" if C["card_border"] else "false")}, "selector": {"id": "default"}}]
    vs.append(place(c, "tpCard", 224, 158, 1032, C.get("card_height", 104), 6000))

# tables
for i, tb in enumerate(C["tables"], 1):
    v = tv(C["templates"]["table"])
    v["visual"]["query"] = {"queryState": {"Values": {"projections": [proj(t, f, lab) for t, f, lab in tb["fields"]]}}}
    if tb.get("sort"):
        st, sf, sd = tb["sort"]
        v["visual"]["query"]["sortDefinition"] = {"sort": [{"field": field(st, sf), "direction": sd}]}
    strip(v); title(v, f"Table {i}: {tb['title']}")
    vs.append(place(v, f"tpTable{i}", tb["x"], tb["y"], tb["w"], tb["h"], 8000 + i))

# page
d = os.path.join(P, pg["id"])
shutil.rmtree(d, ignore_errors=True)
page = load(os.path.join(P, TP, "page.json"))
base = page["filterConfig"]["filters"][:C.get("page_filters_from_template", 0)]
page.update({"name": pg["id"], "displayName": pg["name"], "height": H, "filterConfig": {"filters": copy.deepcopy(base)}})
page.pop("pageBinding", None); page.pop("visibility", None)
save(os.path.join(d, "page.json"), page)
for v in vs:
    save(os.path.join(d, "visuals", v["name"], "visual.json"), v)
order = [p for p in pages["pageOrder"] if p != pg["id"]]
after = pid_by_name.get(pg.get("after"))
order.insert(order.index(after) + 1 if after in order else len(order), pg["id"])
pages["pageOrder"] = order
save(os.path.join(P, "pages.json"), pages)
print(f"page {pg['name']}: card {len(C.get('card', []))} tiles, {len(C['tables'])} tables")
