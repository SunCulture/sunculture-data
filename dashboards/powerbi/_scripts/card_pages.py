"""Card grid page + one hidden detail page per card, from a config JSON (e.g. ke/sales/v2_20261125/funnel_pages.json).

usage:
    python -I card_pages.py <Report folder> <config.json>

Each card shows a measure: its own ("measure"), or the config's stage_card_measure filtered to stage values ("stages").
A "measure" card can name a boolean "flag" column: its detail page is filtered to flag = TRUE, so row-level measures
listed in "detail_tiles" (e.g. # Accounts, # Customers) count exactly that card's rows; stage pages use the stage filter.
A card's optional "short" label is shown on the overview card (long labels overflow); the detail page and tooltip keep "label".
A card with "detail": false is display-only (no button, no detail page).
"country" (header, default Kenya), "region_column" (default region), "sort_column" (detail table, default sale_date).
"card_border": false turns off the tile border on every generated card (omit to keep the template card's).
"detail_page_filters" adds open page filters (Filters pane) to every detail page, e.g. Account Status.
A transparent button over each card opens its detail page: header, Back button, the filter row, a units card, units by
product and by region, and a table whose columns come from "columns" (a column_sets name; default "default"). The table
carries the card's measure (stage pages: stage_measure plus a stage page filter), so it lists only that card's accounts.
Visuals are cloned from template visuals of one page in the same report (theme, fonts, borders carry over).
Rebuilds the overview and every page whose id starts with detail_prefix on each run; then rerun sidebar_nav.py.
"""
import copy, json, os, re, shutil, sys

rep, cfg_path = sys.argv[1], sys.argv[2]
C = json.load(open(cfg_path, encoding="utf-8"))
P = os.path.join(rep, "definition", "pages")
T = C["table"]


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
col = lambda c: {"Column": {"Expression": {"SourceRef": {"Entity": T}}, "Property": c}}
mea = lambda m: {"Measure": {"Expression": {"SourceRef": {"Entity": "_Measures"}}, "Property": m}}


def proj(f, label=None, active=None):
    k = "Measure" if "Measure" in f else "Column"
    p = {"field": f, "queryRef": f"{f[k]['Expression']['SourceRef']['Entity']}.{f[k]['Property']}", "nativeQueryRef": label or f[k]["Property"]}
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


def title(v, text):
    vco = v["visual"].setdefault("visualContainerObjects", {})
    vco["title"] = [{"properties": {"show": lit("true" if text else "false")} | ({"text": lit("'" + text.replace("'", "''") + "'")} if text else {})}]


def strip(v):
    o = v["visual"].get("objects", {})
    for k in list(o):
        o[k] = [e for e in o[k] if not ({"metadata", "data"} & set(e.get("selector", {})))]
        if not o[k]:
            del o[k]


def stage_filter(name, stages):
    return {"name": name, "field": col(C["stage_column"]), "type": "Categorical", "howCreated": "User",
            "filter": {"Version": 2, "From": [{"Name": "a", "Entity": T, "Type": 0}],
                       "Where": [{"Condition": {"In": {"Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": "a"}}, "Property": C["stage_column"]}}],
                                                       "Values": [[{"Literal": {"Value": "'" + s.replace("'", "''") + "'"}}] for s in stages]}}}]}}


def flag_filter(name, column):
    """Page filter column = TRUE (a boolean flag column that defines the card's rows)."""
    return {"name": name, "field": col(column), "type": "Categorical", "howCreated": "User",
            "filter": {"Version": 2, "From": [{"Name": "a", "Entity": T, "Type": 0}],
                       "Where": [{"Condition": {"In": {"Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": "a"}}, "Property": column}}],
                                                       "Values": [[{"Literal": {"Value": "true"}}]]}}}]}}


def slug(s):
    return re.sub(r"[^A-Za-z0-9]+", "_", s).strip("_").lower()[:40]


def chrome(subtitle, height):
    out = []
    for n in os.listdir(os.path.join(P, TP, "visuals")):
        if n.startswith(("nav", "hdr")):
            v = tv(n)
            if n == "hdrTitle":
                v["visual"]["objects"]["general"][0]["properties"]["paragraphs"][1]["textRuns"][0]["value"] = f"{C.get('country', 'Kenya')} \u00b7 {subtitle}"
            if n in ("navBackground", "navDivider"):
                v["position"]["height"] = height
            out.append(v)
    return out


def slicer_row(prefix):
    out, x = [], 224
    n = len(C["slicers"])
    dates = sum(1 for s in C["slicers"] if s.get("date"))
    w = (1032 - 9 * (n - 1) - 250 * dates) / max(n - dates, 1)
    for i, s in enumerate(C["slicers"]):
        if s.get("date"):
            v = tv(C["templates"]["date_slicer"]); width = 250
            v["visual"]["query"] = {"queryState": {"Values": {"projections": [proj(col(s["column"]), s["label"], True)]}},
                                    "sortDefinition": {"sort": [{"field": col(s["column"]), "direction": "Ascending"}], "isDefaultSort": True}}
        else:
            v = tv(C["templates"]["slicer"]); width = w
            v["visual"]["query"] = {"queryState": {"Values": {"projections": [proj(col(s["column"]), s["label"], True)]}}}
        hdr = v["visual"].setdefault("objects", {}).setdefault("header", [{"properties": {}}])
        hdr[0]["properties"].update({"show": lit("true"), "text": lit(f"'{s['label']}'")})
        out.append(place(v, f"{prefix}Slicer{i}", round(x, 1), 86, round(width, 1), 60, 4000 + i))
        x += width + 9
    return out


def card_visual(name, measure, label, x, y, w, h, z, filt=None, show_title=None, extra=()):
    c = tv(C["templates"]["card"])
    c["visual"]["query"] = {"queryState": {"Data": {"projections": [proj(mea(measure), label)] + [proj(mea(m), lab) for m, lab in extra]}}}
    strip(c)
    if "card_border" in C:  # tile border on/off; omitted = as the template card
        c["visual"].setdefault("objects", {})["border"] = [{"properties": {"show": lit("true" if C["card_border"] else "false")}, "selector": {"id": "default"}}]
    title(c, show_title)
    place(c, name, x, y, w, h, z)
    if filt:
        c["filterConfig"] = {"filters": [filt]}
    return c


def bar(name, column, label, measure, ttl, x, y, w, h, z):
    b = tv(C["templates"]["bar"])
    b["visual"]["query"] = {"queryState": {"Category": {"projections": [proj(col(column), label, True)]},
                                           "Y": {"projections": [proj(mea(measure), "Units")]}},
                            "sortDefinition": {"sort": [{"field": mea(measure), "direction": "Descending"}]}}
    strip(b); title(b, ttl)
    return place(b, name, x, y, w, h, z)


def write_page(pid, name, height, visuals, filters, hidden=False):
    d = os.path.join(P, pid)
    pg = load(os.path.join(P, TP, "page.json"))
    pg.update({"name": pid, "displayName": name, "height": height, "filterConfig": {"filters": filters}})
    pg.pop("pageBinding", None); pg.pop("visibility", None)
    if hidden:
        pg["visibility"] = "HiddenInViewMode"
    save(os.path.join(d, "page.json"), pg)
    for v in visuals:
        save(os.path.join(d, "visuals", v["name"], "visual.json"), v)


# ---- clean previous build
ov = C["overview"]
old = [p for p in pages["pageOrder"] if p == ov["id"] or p.startswith(C["detail_prefix"])] + [p for n, p in pid_by_name.items() if n == ov["name"]]
for p in set(old) | {d for d in os.listdir(P) if d.startswith(C["detail_prefix"])}:
    shutil.rmtree(os.path.join(P, p), ignore_errors=True)
order = [p for p in pages["pageOrder"] if p not in old and os.path.isdir(os.path.join(P, p))]

base_filters = load(os.path.join(P, TP, "page.json"))["filterConfig"]["filters"][:C.get("page_filters_from_template", 0)]

# ---- overview
cards, details, y = [], [], 158
for r, row in enumerate(C["rows"]):
    lbl = tv("hdrTitle")
    lbl["visual"]["objects"]["general"][0]["properties"]["paragraphs"] = [{"textRuns": [{"value": row["label"].upper(), "textStyle": {
        "fontFamily": "Segoe UI", "fontSize": "8pt", "color": "#636569", "fontWeight": "bold"}}]}]
    cards.append(place(lbl, f"sfRowLabel{r}", 224, y, 1032, 18, 5000 + r))
    n = len(row["cards"]); w = (1032 - 8 * (n - 1)) / n
    for i, c in enumerate(row["cards"]):
        x = 224 + i * (w + 8)
        did = (C["detail_prefix"] + slug(c["label"]))[:50]
        measure = c.get("measure") or C["stage_card_measure"]
        filt = stage_filter(f"sfF{r}_{i}", c["stages"]) if "stages" in c else None
        cards.append(card_visual(f"sfCard{r}_{i}", measure, c.get("short", c["label"]), round(x, 1), y + 20, round(w, 1), 76, 6000 + r * 10 + i, filt))
        if c.get("detail") is False:
            continue
        btn = tv(C["templates"]["button"])
        o = btn["visual"]["objects"]
        o["fill"] = [{"properties": {"show": lit("false")}}]
        o["outline"] = [{"properties": {"show": lit("false")}}]
        o["text"] = [{"properties": {"show": lit("false")}}]
        btn["visual"]["visualContainerObjects"]["visualLink"] = [{"properties": {"show": lit("true"), "type": lit("'PageNavigation'"),
                                                                                  "navigationSection": lit(f"'{did}'"), "tooltip": lit(f"'Details: {c['label']}'")}}]
        cards.append(place(btn, f"sfBtn{r}_{i}", round(x, 1), y + 20, round(w, 1), 76, 7000 + r * 10 + i))
        details.append((did, c))
    y += 108
H = max(720, y + 10)
write_page(ov["id"], ov["name"], H, chrome(ov["subtitle"], H) + slicer_row("sf") + cards, copy.deepcopy(base_filters))

# ---- detail pages
for did, c in details:
    measure = c.get("measure") or C["stage_measure"]
    H2 = 980
    vs = chrome(f"{C['detail_subtitle']} \u00b7 {c['label']}", H2) + slicer_row("d")
    back = tv(C["templates"]["button"])
    for e in back["visual"]["objects"]["text"]:
        if "text" in e["properties"]:
            e["properties"]["text"] = lit("'< Back'")
    back["visual"]["visualContainerObjects"]["visualLink"] = [{"properties": {"show": lit("true"), "type": lit("'Back'")}}]
    vs.append(place(back, "dBack", 808, 22, 104, 28, 5))
    vs.append(card_visual("dCard", measure, c["label"] + " (units)", 224, 158, 1032, 104, 14000, extra=C.get("detail_tiles", [])))
    vs.append(bar("dByProduct", "product", "Product", measure, "Units by Product", 224, 276, 512, 236, 16000))
    vs.append(bar("dByRegion", C.get("region_column", "region"), "Region", measure, "Units by Region", 744, 276, 512, 236, 16001))
    tb = tv(C["templates"]["table"])
    cols = C["column_sets"][c.get("columns", "default")]
    tb["visual"]["query"] = {"queryState": {"Values": {"projections": [proj(col(k), lab) for k, lab in cols] + [proj(mea(measure), "Units")]}},
                             "sortDefinition": {"sort": [{"field": col(C.get("sort_column", "sale_date")), "direction": "Descending"}]}}
    strip(tb); title(tb, f"Table 1: {c['label']}: accounts")
    vs.append(place(tb, "dTable", 224, 522, 1032, 440, 17000))
    filters = copy.deepcopy(base_filters) + ([stage_filter("dStage", c["stages"])] if "stages" in c else []) \
        + ([flag_filter("dFlag", c["flag"])] if "flag" in c else []) \
        + [{"name": f"dPF{i}", "field": col(f["column"]), "type": "Categorical", "howCreated": "User", "displayName": f["label"]}
           for i, f in enumerate(C.get("detail_page_filters", []))]
    write_page(did, c["label"], H2, vs, filters, hidden=True)

# ---- page order
after = pid_by_name.get(ov.get("after"))
order.insert(order.index(after) + 1 if after in order else len(order), ov["id"])
order += [d for d, _ in details]
pages["pageOrder"] = order
save(os.path.join(P, "pages.json"), pages)
print(f"overview {ov['name']}: {sum(len(r['cards']) for r in C['rows'])} cards; {len(details)} detail pages")
