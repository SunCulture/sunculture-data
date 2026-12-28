"""Lay out report pages to _templates/BRAND.md from a layout.json next to the .pbip.

usage:
    python -I layout.py "<path>/<Name>.Report" "<path>/layout.json"
    then: python -I sidebar_nav.py "<path>/<Name>.Report" "<path>/nav.json"

Per page listed in layout.json (other pages are left alone):
  * canvas 1280 x <height, default 720>, theme page background;
  * brand header: header image, title + "Country · Domain · Page" subtitle, refresh card, Clear filters button;
  * filter row (y = 86): the slicers named in "slicers", in that order, restyled; every other slicer becomes a
    filter-pane filter on the page (its saved selection kept) and the filter pane is switched on;
  * content: tables, charts and cards (not hidden) are scaled from their old bounding box into the content area
    (x 224-1256, y 158-bottom), snapped to it, with 12 px gutters; font/colour overrides removed so the theme
    applies; series colour overrides removed; column widths scaled; titles set from "titles";
  * everything else on the page (old headers, shapes, images, buttons, groups, hidden visuals) is deleted, except
    nav* (the sidebar, redrawn by sidebar_nav.py) and visuals listed in "keep".
Report: custom theme set to _templates/themes/sunculture.json; registered images no visual uses are removed;
bookmarks deleted ("drop_bookmarks": true) or cleaned of deleted visuals; page order from "nav" if given.

Safe to run again on a laid-out report (slicers are matched by field, the header is redrawn, content already in
place stays in place). Close the report in Desktop first.

layout.json:
{
  "title": "Credit History",                 header title
  "subtitle": "Uganda · Credit",             page name is appended
  "refreshed": "_Measures.Last refreshed",   measure for the refresh card (text); omit for no card
  "drop_cards": ["schedule.refresh_time"],   optional: cards showing one of these fields are removed (old refresh-time cards)
  "drop_bookmarks": true,
  "nav": "nav.json",                         optional: page order follows the sidebar, hidden pages last
  "labels": {"schedule.end_month": "Month"}, slicer header text by field (all pages)
  "slicer_settings": {                       optional, by field, on every page that lists the field in "slicers":
    "schedule.snapshot_selection": {"single": true, "default": "Latest (Live)", "sort": "schedule.snapshot_selection", "add": true},
    "schedule.end_month": {"descending": true}
  },                                         single = exactly one value (no "Select all"); default = saved selection;
                                             sort = field the list is sorted by (default: the slicer's own field);
                                             descending = newest first (text columns sort by their sort-by column);
                                             add = create the slicer on pages that do not have one yet
  "table_dates_desc": ["schedule.end_month"],  optional: tables/matrices showing these fields (rows, columns or
                                             table columns) sort them newest first; charts are left alone
  "table_font_size": 6,                      optional: text size in pt of every table and matrix (default: the theme's 8).
                                             Desktop draws sizes under 8, though its format pane does not offer them
  "pages": {
    "Monthly Credit History": {
      "slicers": ["schedule.snapshot_selection", "schedule.end_month", ...],   at most 6, unless:
      "slicer_rows": 2,                      optional: the slicers fill this many rows (1 or more), with no limit of 6
                                             (an agreed exception to STANDARDS.md); content starts lower. A listed field that
                                             sits in the filter pane comes back as a slicer; its pane filter goes if it has no condition
      "tabs": [["< 30 Days", "Retention Rates"], ["< 60 Days", "Retention < 60 Days"]],   optional: buttons at the right
                                             of the filter row, [text, page name]; the current page is highlighted
      "hidden": true,                        optional: hide the page from readers' page list (true) or show it (false)
      "titles": {"7e8359f8": "Table 1: Monthly credit history"},   key: visual name (prefix) or its current title
      "keep": ["a1b2c3"],                    optional: other visuals to keep as content (text boxes keep their own style)
      "grid": {"Table 1": [224, 158, 1032, 550]},   optional: exact x, y, w, h by (new) title or visual name prefix
      "docs": "https://...",                 optional: a Documentation button in the header that opens this link
      "static_total": {"5e2a9c41": 216},     optional: a Total strip fixed under a matrix (visual name prefix: width in px of
                                             its row-header columns), as Power BI scrolls a matrix's own total row away. The
                                             matrix gives up 40 px and its own total row; give all its value columns a width
      "sort_within": {"5e2a9c41": "Sum(CH.amtPaid)"},   optional: after the dates, sort by this value (its queryRef), largest first
      "column_shading": {"field": "payments.group", "colors": {"Advance": "#EAF5E1"}},   optional: light background per column
                                             group (value of the matrix's column field), on every matrix of the page
      "height": 720                          optional; a taller page scrolls (Fit to width)
    }
  }
}
"""
import json, os, re, shutil, sys, uuid

REPORT, CONFIG = sys.argv[1], sys.argv[2]
DEF = os.path.join(REPORT, "definition")
PAGES = os.path.join(DEF, "pages")
TEMPLATES = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "_templates")
VC = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.7.0/schema.json"

X0, X1, Y0, GUTTER = 224, 1256, 158, 12
ROW_Y, ROW_H, GAP = 86, 60, 9.6
KCOL = 0.67                     # column widths when shrinking from a 1920-wide canvas

CONTENT_TYPES = {"pivotTable", "tableEx", "lineChart", "areaChart", "stackedAreaChart", "columnChart", "clusteredColumnChart",
                 "hundredPercentStackedColumnChart", "barChart", "clusteredBarChart", "hundredPercentStackedBarChart",
                 "lineClusteredColumnComboChart", "lineStackedColumnComboChart", "card", "cardVisual", "multiRowCard",
                 "kpi", "gauge", "donutChart", "pieChart", "treemap", "waterfallChart", "funnel", "scatterChart", "map", "filledMap"}
STYLE_PROPS = {"fontSize", "fontFamily", "fontColor", "fontColorPrimary", "fontColorSecondary", "backColor", "backColorPrimary",
               "backColorSecondary", "gridHorizontal", "gridVertical", "gridHorizontalColor", "gridVerticalColor",
               "gridHorizontalWeight", "gridVerticalWeight", "outlineColor", "outlineWeight", "labelColor", "color",
               "titleFontFamily", "titleFontSize", "titleColor", "legendColor", "bold", "italic", "underline"}
STYLED_OBJECTS = {"values", "columnHeaders", "rowHeaders", "total", "subTotals", "grid", "categoryAxis", "valueAxis",
                  "legend", "labels", "title"}

lit = lambda v: {"expr": {"Literal": {"Value": v}}}
col = lambda h: {"solid": {"color": lit(f"'{h}'")}}
off = lambda: [{"properties": {"show": lit("false")}}]
pad = lambda t, b, l, r: [{"properties": {"top": lit(f"{t}D"), "bottom": lit(f"{b}D"), "left": lit(f"{l}D"), "right": lit(f"{r}D")}}]
quote = lambda s: "'" + s.replace("'", "''") + "'"


def J(p):
    with open(p, encoding="utf-8-sig") as f:
        return json.load(f)


def Wr(p, d):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w", encoding="utf-8", newline="\n") as f:
        json.dump(d, f, indent=2, ensure_ascii=False)


def rmtree(p):
    shutil.rmtree("\\\\?\\" + os.path.abspath(p) if os.name == "nt" else p)


cfg = J(CONFIG)
LABELS = cfg.get("labels", {})
SLICER_SETTINGS = cfg.get("slicer_settings", {})


def column_ref(key, source=None):
    t, c = key.split(".", 1)
    return {"Column": {"Expression": {"SourceRef": {"Source": source} if source else {"Entity": t}}, "Property": c}}


def new_slicer(key):
    """a bare dropdown slicer on 'table.column' (positioned and styled later)"""
    t, c = key.split(".", 1)
    name = uuid.uuid4().hex[:20]
    return name, {"$schema": VC, "name": name, "position": {"x": 0, "y": ROW_Y, "z": 7000, "width": 100, "height": ROW_H},
                  "visual": {"visualType": "slicer",
                             "query": {"queryState": {"Values": {"projections": [
                                 {"field": column_ref(key), "queryRef": key, "nativeQueryRef": c, "active": True}]}}},
                             "objects": {"data": [{"properties": {"mode": lit("'Dropdown'")}}],
                                         "general": [{"properties": {"selfFilterEnabled": lit("true")}}],   # search box
                                         "selection": [{"properties": {"selectAllCheckboxEnabled": lit("true"), "singleSelect": lit("false")}}]},
                             "drillFilterOtherVisuals": True}}


def apply_slicer_settings(v, key):
    s = SLICER_SETTINGS.get(key)
    if not s:
        return
    vis, o = v["visual"], v["visual"].setdefault("objects", {})
    t = key.split(".", 1)[0]
    if "single" in s:
        one = "true" if s["single"] else "false"
        o["selection"] = [{"properties": {"strictSingleSelect": lit(one), "singleSelect": lit("true"),
                                          "selectAllCheckboxEnabled": lit("false" if s["single"] else "true")}}]
    if "default" in s:
        vals = s["default"] if isinstance(s["default"], list) else [s["default"]]
        o.setdefault("general", [{"properties": {}}])[0].setdefault("properties", {})["filter"] = {"filter": {
            "Version": 2, "From": [{"Name": "s", "Entity": t, "Type": 0}],
            "Where": [{"Condition": {"In": {"Expressions": [column_ref(key, "s")], "Values": [[{"Literal": {"Value": quote(x)}}] for x in vals]}}}]}}
    if "sort" in s or "descending" in s:
        vis["query"]["sortDefinition"] = {"sort": [{"field": column_ref(s.get("sort", key)), "direction": "Descending" if s.get("descending") else "Ascending"}],
                                          "isDefaultSort": not s.get("descending")}


TABLE_TYPES = {"pivotTable", "tableEx"}
TABLE_FONT_OBJECTS = {"pivotTable": ("columnHeaders", "rowHeaders", "values", "subTotals"), "tableEx": ("columnHeaders", "values", "total")}


def size_table_text(v):
    size = cfg.get("table_font_size")
    if not size or vtype(v) not in TABLE_TYPES:
        return
    o = v["visual"].setdefault("objects", {})
    for key in TABLE_FONT_OBJECTS[vtype(v)]:
        entries = o.setdefault(key, [])
        base = next((e for e in entries if "selector" not in e), None)
        if base is None:
            base = {"properties": {}}
            entries.insert(0, base)
        base.setdefault("properties", {})["fontSize"] = lit(f"{size}D")
        for e in entries:   # sizes set for one column or total only
            if "fontSize" in e.get("properties", {}):
                e["properties"]["fontSize"] = lit(f"{size}D")


def ref_of(f):
    return f"{f['Column']['Expression']['SourceRef'].get('Entity')}.{f['Column']['Property']}" if "Column" in f else None


def sort_dates_desc(v):
    """Tables and matrices: every field listed in "table_dates_desc" that the visual shows (rows, columns or table
    columns) is sorted newest first; other column sorts are kept after them, measure sorts dropped."""
    dates = cfg.get("table_dates_desc", [])
    if not dates or vtype(v) not in TABLE_TYPES:
        return False
    qs = v["visual"].get("query", {}).get("queryState", {})
    ref = lambda f: f"{f['Column']['Expression']['SourceRef'].get('Entity')}.{f['Column']['Property']}" if "Column" in f else None   # the field, not queryRef: that keeps a table's old name
    shown = [ref(p["field"]) for role in ("Rows", "Columns", "Values") for p in qs.get(role, {}).get("projections", []) if ref(p["field"]) in dates]
    if not shown:
        return False
    keep = [s for s in v["visual"]["query"].get("sortDefinition", {}).get("sort", [])
            if "Column" in s["field"] and f"{s['field']['Column']['Expression']['SourceRef'].get('Entity')}.{s['field']['Column']['Property']}" not in dates]
    v["visual"]["query"]["sortDefinition"] = {"sort": [{"field": column_ref(k), "direction": "Descending"} for k in dict.fromkeys(shown)] + keep}
    return True


def vtype(v):
    return v.get("visual", {}).get("visualType")


def field_key(v):
    """'table.column' of a slicer's first field"""
    f = v["visual"]["query"]["queryState"]["Values"]["projections"][0]["field"]
    k = next(iter(f))
    x = f[k] if k != "Aggregation" else f[k]["Expression"]["Column"]
    return f"{x['Expression']['SourceRef'].get('Entity')}.{x['Property']}", f


def shown_fields(v):
    """'table.column' or 'table.measure' of every field a visual shows"""
    out = []
    for st in v["visual"].get("query", {}).get("queryState", {}).values():
        for p in st.get("projections", []):
            f = p["field"].get("Aggregation", {}).get("Expression") or p["field"]
            x = f.get("Column") or f.get("Measure")
            if x:
                out.append(f"{x['Expression']['SourceRef'].get('Entity')}.{x['Property']}")
    return out


def title_of(v):
    t = v.get("visual", {}).get("visualContainerObjects", {}).get("title", [{}])
    val = (t[0].get("properties", {}).get("text", {}).get("expr", {}).get("Literal", {}).get("Value") if t else None) or ""
    return val[1:-1].replace("''", "'") if val.startswith("'") else val


def is_between(v):
    return v["visual"].get("objects", {}).get("data", [{}])[0].get("properties", {}).get("mode", {}).get("expr", {}).get("Literal", {}).get("Value") == "'Between'"


# ---------------------------------------------------------------- header
def bare_vco(lr=0):
    return {"background": off(), "border": off(), "dropShadow": off(), "padding": pad(0, 0, lr, lr), "title": off(), "subTitle": off()}


def tab_buttons(tabs, page_name, by_name):
    """page buttons right-aligned in the filter row (names start with hdr, so a rerun redraws them)"""
    w, gap, out = 96, 8, []
    x = X1 - len(tabs) * w - (len(tabs) - 1) * gap
    for i, (text, target) in enumerate(tabs):
        on = target == page_name
        out.append({"$schema": VC, "name": f"hdrTab{i}", "position": {"x": x + i * (w + gap), "y": ROW_Y + 14, "z": 7100 + i, "width": w, "height": 32, "tabOrder": 1900 + i},
                    "visual": {"visualType": "actionButton",
                               "objects": {"shape": [{"properties": {"tileShape": lit("'rectangleRounded'"), "rectangleRoundedCurve": lit("6L")}, "selector": {"id": "default"}}],
                                           "fill": [{"properties": {"show": lit("true")}},
                                                    {"properties": {"fillColor": col("#EAF5E1" if on else "#FFFFFF"), "transparency": lit("0D")}, "selector": {"id": "default"}},
                                                    {"properties": {"fillColor": col("#EAF5E1" if on else "#F5F6F4")}, "selector": {"id": "hover"}}],
                                           "outline": [{"properties": {"show": lit("true"), "lineColor": col("#49A500" if on else "#DCDFDA"), "weight": lit("1D")}, "selector": {"id": "default"}}],
                                           "text": [{"properties": {"show": lit("true")}},
                                                    {"properties": {"text": lit(quote(text)), "fontColor": col("#2F7D0A" if on else "#1F2326"), "bold": lit("true" if on else "false"),
                                                                    "fontSize": lit("9D"), "fontFamily": lit("'Segoe UI'"), "horizontalAlignment": lit("'center'"),
                                                                    "verticalAlignment": lit("'middle'")}, "selector": {"id": "default"}}],
                                           "icon": off()},
                               "visualContainerObjects": dict(bare_vco(), visualLink=[{"properties": {"show": lit("true"), "type": lit("'PageNavigation'"),
                                                                                                      "navigationSection": lit(f"'{by_name[target]}'")}}]),
                               "drillFilterOtherVisuals": True}})
    return out


def shade_columns(v, spec):
    """light background per column group of a matrix, e.g. Advance green, Arrears amber (rules on the column field)"""
    f = {"Aggregation": {"Expression": column_ref(spec["field"]), "Function": 3}}   # first value = the group of the cell
    rule = {"Conditional": {"Cases": [{"Condition": {"Comparison": {"ComparisonKind": 0, "Left": f, "Right": {"Literal": {"Value": quote(k)}}}},
                                       "Value": {"Literal": {"Value": quote(c)}}} for k, c in spec["colors"].items()]}}
    vals = v["visual"].setdefault("objects", {}).setdefault("values", [])
    vals[:] = [e for e in vals if not ("selector" in e and "backColor" in e.get("properties", {}))]
    for p in v["visual"]["query"]["queryState"]["Values"]["projections"]:
        vals.append({"properties": {"backColor": {"solid": {"color": {"expr": rule}}}},
                     "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}], "metadata": p["queryRef"]}})


TOTAL_H, STUB = 40, 15   # STUB: the empty row-header column Desktop draws in a matrix without rows


def total_strip(v, head_w):
    """The matrix's columns and values with no rows, right under it: one row that never scrolls (names start with hdr, so
    a rerun redraws them). Its column headers are kept as a thin blank band; a text box carries the word Total."""
    p, src = v["position"], json.loads(json.dumps(v["visual"]))
    x, y, w = p["x"], p["y"] + p["height"], p["width"]
    white = [{"properties": {"show": lit("true"), "color": col("#FFFFFF"), "transparency": lit("0D")}}]
    size = lit(f"{cfg.get('table_font_size', 8)}D")
    qs = {k: q for k, q in src["query"]["queryState"].items() if k != "Rows"}
    for pr in qs.get("Columns", {}).get("projections", [])[1:]:   # first column level only
        pr["active"] = False
    rows = {pr["queryRef"] for pr in src["query"]["queryState"].get("Rows", {}).get("projections", [])}
    green = src.get("objects", {}).get("rowTotal", [{"properties": {}}])[0]["properties"].get("fontColor", col("#1F2326"))
    objects = {"columnWidth": [e for e in src.get("objects", {}).get("columnWidth", []) if e["selector"].get("metadata") not in rows],
               "columnHeaders": [{"properties": {"fontSize": lit("1D"), "fontColor": col("#FFFFFF"), "columnAdjustment": lit("'growToFit'")}}],
               "values": [{"properties": {"fontSize": size, "bold": lit("true"), "fontColorPrimary": green, "fontColorSecondary": green}}],
               "subTotals": [{"properties": {"columnSubtotals": lit("true"), "rowSubtotals": lit("false"), "fontSize": size}}],
               "columnTotal": src.get("objects", {}).get("columnTotal", []), "rowTotal": src.get("objects", {}).get("rowTotal", [])}
    if "columnFormatting" in src.get("objects", {}):
        objects["columnFormatting"] = src["objects"]["columnFormatting"]
    n = v["name"][:8]
    strip = {"$schema": VC, "name": f"hdrTotal{n}", "position": {"x": x + 16 + head_w - STUB, "y": y, "z": 6000, "width": w - 16 - head_w + STUB, "height": TOTAL_H, "tabOrder": p.get("tabOrder", 0) + 1},
             "visual": {"visualType": "pivotTable", "query": {"queryState": qs}, "objects": objects,
                        "visualContainerObjects": dict(bare_vco(), background=white, visualHeader=off()), "drillFilterOtherVisuals": True}}
    if v.get("filterConfig"):
        strip["filterConfig"] = json.loads(json.dumps(v["filterConfig"]))
    run = {"value": "Total", "textStyle": {"fontFamily": "Segoe UI", "fontSize": f"{cfg.get('table_font_size', 8)}pt", "color": "#1F2326", "fontWeight": "bold"}}
    word = {"$schema": VC, "name": f"hdrTotalText{n}", "position": {"x": x, "y": y, "z": 5990, "width": 16 + head_w, "height": TOTAL_H, "tabOrder": p.get("tabOrder", 0) + 1},
            "visual": {"visualType": "textbox", "objects": {"general": [{"properties": {"paragraphs": [{"textRuns": [run]}]}}]},
                       "visualContainerObjects": dict(bare_vco(), background=white, padding=pad(8, 0, 36, 0))}}
    return [strip, word]


def header(page_name, docs=None):
    run = lambda t, size, colour, bold=False: {"value": t, "textStyle": dict({"fontFamily": "Segoe UI", "fontSize": size, "color": colour}, **({"fontWeight": "bold"} if bold else {}))}
    vis = [
        {"$schema": VC, "name": "hdrImage", "position": {"x": 208, "y": 0, "z": 1, "width": 1072, "height": 76, "tabOrder": 1},
         "visual": {"visualType": "image",
                    "objects": {"general": [{"properties": {"imageUrl": {"expr": {"ResourcePackageItem": {"PackageName": "RegisteredResources", "PackageType": 1, "ItemName": "header-sidebar.png"}}}}}],
                                "imageScaling": [{"properties": {"imageScalingType": lit("'Fit'")}}]},
                    "visualContainerObjects": bare_vco()}},
        {"$schema": VC, "name": "hdrTitle", "position": {"x": 232, "y": 12, "z": 2, "width": 600, "height": 50, "tabOrder": 2},
         "visual": {"visualType": "textbox",
                    "objects": {"general": [{"properties": {"paragraphs": [
                        {"textRuns": [run(cfg["title"], "15pt", "#1F2326", True)]},
                        {"textRuns": [run(f"{cfg['subtitle']} · {page_name}" if cfg.get("subtitle") else page_name, "9pt", "#636569")]}]}}]},
                    "visualContainerObjects": bare_vco()}},
        {"$schema": VC, "name": "hdrClear", "position": {"x": 860, "y": 22, "z": 4, "width": 104, "height": 28, "tabOrder": 4},
         "visual": {"visualType": "actionButton",
                    "objects": {"shape": [{"properties": {"tileShape": lit("'rectangleRounded'"), "rectangleRoundedCurve": lit("6L")}, "selector": {"id": "default"}}],
                                "fill": [{"properties": {"show": lit("true")}},
                                         {"properties": {"fillColor": col("#FFFFFF"), "transparency": lit("0D")}, "selector": {"id": "default"}},
                                         {"properties": {"fillColor": col("#F5F6F4")}, "selector": {"id": "hover"}}],
                                "outline": [{"properties": {"show": lit("true"), "lineColor": col("#DCDFDA"), "weight": lit("1D")}, "selector": {"id": "default"}}],
                                "text": [{"properties": {"show": lit("true")}},
                                         {"properties": {"text": lit("'Clear filters'"), "fontColor": col("#1F2326"), "fontSize": lit("9D"), "fontFamily": lit("'Segoe UI'"),
                                                         "horizontalAlignment": lit("'center'"), "verticalAlignment": lit("'middle'")}, "selector": {"id": "default"}}],
                                "icon": off()},
                    "visualContainerObjects": dict(bare_vco(), visualLink=[{"properties": {"show": lit("true"), "type": lit("'ClearAllSlicers'")}}]),
                    "drillFilterOtherVisuals": True}}]
    if docs:   # same look as Clear filters, left of it; opens the page's documentation
        b = json.loads(json.dumps(vis[2]))
        b["name"] = "hdrDocs"
        b["position"].update(x=744, z=5, tabOrder=5)
        b["visual"]["objects"]["text"][1]["properties"]["text"] = lit("'Documentation'")
        b["visual"]["visualContainerObjects"]["visualLink"] = [{"properties": {"show": lit("true"), "type": lit("'WebUrl'"), "webUrl": lit(quote(docs))}}]
        vis[1]["position"]["width"] = 500
        vis.append(b)
    if cfg.get("refreshed"):
        t, m = cfg["refreshed"].split(".", 1)
        vis.append({"$schema": VC, "name": "hdrRefreshed", "position": {"x": 976, "y": 22, "z": 3, "width": 280, "height": 28, "tabOrder": 3},   # fits "Data refreshed 17 Dec 2026, 15:56 EAT" at 10 pt
                    "visual": {"visualType": "card",
                               "query": {"queryState": {"Values": {"projections": [{"field": {"Measure": {"Expression": {"SourceRef": {"Entity": t}}, "Property": m}},
                                                                                     "queryRef": f"{t}.{m}", "nativeQueryRef": m}]}}},
                               "objects": {"labels": [{"properties": {"color": col("#636569"), "fontSize": lit("10D"), "fontFamily": lit("'Segoe UI'")}}],
                                           "categoryLabels": off()},
                               "visualContainerObjects": bare_vco(2), "drillFilterOtherVisuals": True}})
    return vis


# ---------------------------------------------------------------- styling
def style_slicer(v, x, w, label, row=0):
    v["position"] = {"x": round(x, 1), "y": ROW_Y + row * (ROW_H + 8), "z": 7000, "width": round(w, 1), "height": ROW_H, "tabOrder": 1000 + 1100 * row + round(x)}
    v.pop("parentGroupName", None)
    v.pop("isHidden", None)
    narrow = w < 140   # 7 or more in a row: smaller label and padding, or labels are cut off
    o = v["visual"].setdefault("objects", {})
    for e in o.get("general", []):   # text left in the search box; on a date column it breaks the slicer
        e.get("properties", {}).pop("selfFilter", None)
    o["header"] = [{"properties": {"show": lit("true"), "text": lit(quote(label)), "textSize": lit("8D" if narrow else "10D")}}]
    items = o.get("items", [{"properties": {}}])[0].get("properties", {})
    o["items"] = [{"properties": dict({k: x for k, x in items.items() if k not in ("fontColor", "fontFamily", "background", "outline", "outlineColor")}, textSize=lit("9D"))}]
    o.pop("dropdown", None)
    if "date" in o:
        o["date"] = [{"properties": {"textSize": lit("10D")}}]
    v["visual"]["visualContainerObjects"] = {
        "background": [{"properties": {"show": lit("true"), "color": col("#FFFFFF"), "transparency": lit("0D")}}],
        "border": [{"properties": {"show": lit("true"), "color": col("#DCDFDA"), "radius": lit("6D")}}],
        "dropShadow": off(), "padding": pad(4, 4, *((6, 6) if narrow else (10, 10))), "subTitle": off(), "title": off()}


def style_content(v, title, kcol):
    v.pop("parentGroupName", None)
    vis = v["visual"]
    for key, entries in list(vis.get("objects", {}).items()):
        if key == "dataPoint":  # series colours follow the theme order (BRAND.md)
            vis["objects"][key] = [e for e in entries if "selector" not in e]
            if not vis["objects"][key]:
                del vis["objects"][key]
        elif key == "columnWidth" and kcol != 1:
            for e in entries:
                lv = e.get("properties", {}).get("value", {}).get("expr", {}).get("Literal")
                if lv:
                    lv["Value"] = f"{round(float(lv['Value'].rstrip('D')) * kcol, 1)}D"
        elif key in STYLED_OBJECTS:
            for e in entries:
                if "selector" not in e:
                    e["properties"] = {k: x for k, x in e.get("properties", {}).items() if k not in STYLE_PROPS}
    vco = vis.setdefault("visualContainerObjects", {})
    for k in ("background", "border", "dropShadow", "padding", "visualHeader", "stylePreset"):
        vco.pop(k, None)
    if title:
        vco["title"] = [{"properties": {"show": lit("true"), "text": lit(quote(title))}}]
    elif vco.get("title"):
        vco["title"] = [{"properties": {k: x for k, x in vco["title"][0].get("properties", {}).items() if k in ("show", "text")}}]


# ---------------------------------------------------------------- geometry
def cluster(vals, tol=4):
    out, reps = {}, []
    for x in sorted(vals):
        r = next((r for r in reps if abs(r - x) <= tol), None)
        if r is None:
            reps.append(x); r = x
        out[x] = r
    return out


def fit(boxes, y1, Y0=Y0):
    """boxes {name: [x, y, w, h]} already in the content area -> snapped, 12 px gutters"""
    L = cluster([b[0] for b in boxes.values()]); T = cluster([b[1] for b in boxes.values()])
    R = cluster([b[0] + b[2] for b in boxes.values()]); B = cluster([b[1] + b[3] for b in boxes.values()])
    e = {}
    for n, (x, y, w, h) in boxes.items():
        l, t, r, b = L[x], T[y], R[x + w], B[y + h]
        e[n] = [X0 if l - X0 <= 4 else l, Y0 if t - Y0 <= 4 else t, X1 if X1 - r <= 4 else r, y1 if y1 - b <= 4 else b]
    ns = list(e)
    for a in ns:          # horizontal neighbours: a left of b, overlapping rows
        for b in ns:
            A, Bx = e[a], e[b]
            if a != b and A[2] <= Bx[0] + 1 and Bx[0] - A[2] < 2 * GUTTER and min(A[3], Bx[3]) - max(A[1], Bx[1]) > 0:
                A[2] = Bx[0] - GUTTER
    for a in ns:          # vertical neighbours: a above b, overlapping columns
        for b in ns:
            A, Bx = e[a], e[b]
            if a != b and A[3] <= Bx[1] + 1 and Bx[1] - A[3] < 2 * GUTTER and min(A[2], Bx[2]) - max(A[0], Bx[0]) > 0:
                A[3] = Bx[1] - GUTTER
    return {n: (round(l, 1), round(t, 1), round(r - l, 1), round(b - t, 1)) for n, (l, t, r, b) in e.items()}


# ---------------------------------------------------------------- per page
def do_page(pid, pc, by_name):
    page_path = os.path.join(PAGES, pid, "page.json")
    page = J(page_path)
    height = pc.get("height", 720)
    y1 = height - 12
    vdir = os.path.join(PAGES, pid, "visuals")
    vis = {n: J(os.path.join(vdir, n, "visual.json")) for n in os.listdir(vdir)}
    prefix_match = lambda n, keys: next((k for k in keys if n.startswith(k)), None)

    def abspos(n):
        p = vis[n]["position"]
        x, y = p.get("x", 0), p.get("y", 0)
        g = vis[n].get("parentGroupName")
        while g and g in vis:
            x += vis[g]["position"].get("x", 0); y += vis[g]["position"].get("y", 0)
            g = vis[g].get("parentGroupName")
        return x, y, p.get("width", 0), p.get("height", 0)

    want = pc.get("slicers", [])
    rows = pc.get("slicer_rows", 1)
    Y0 = globals()["Y0"] + (rows - 1) * (ROW_H + 8)
    if len(want) > 6 and "slicer_rows" not in pc:
        sys.exit(f"{page['displayName']}: {len(want)} slicers listed; at most 6 (STANDARDS.md), or set \"slicer_rows\"")
    titles = pc.get("titles", {})
    keep_extra = pc.get("keep", [])
    pf = page.setdefault("filterConfig", {}).setdefault("filters", [])
    existing = {json.dumps(f["field"], sort_keys=True) for f in pf}
    kept, content, drop, moved = {}, [], [], 0
    for n, v in vis.items():
        t = vtype(v)
        if n.startswith("nav"):
            continue
        if n.startswith("hdr"):
            drop.append(n)
        elif t == "slicer":
            key, fld = field_key(v)
            if key in want and key not in kept:
                kept[key] = n
            else:
                if json.dumps(fld, sort_keys=True) not in existing:
                    f = {"name": uuid.uuid4().hex[:20], "field": fld, "type": "Categorical", "howCreated": "User"}
                    sel = v["visual"].get("objects", {}).get("general", [{}])[0].get("properties", {}).get("filter")
                    if sel:
                        f["filter"] = sel["filter"]
                    pf.append(f)
                    existing.add(json.dumps(fld, sort_keys=True))
                    moved += 1
                drop.append(n)
        elif t in ("card", "cardVisual") and set(shown_fields(v)) & set(cfg.get("drop_cards", [])):   # an old "Last Refresh" card; the header has its own
            drop.append(n)
        elif (t in CONTENT_TYPES and not v.get("isHidden")) or prefix_match(n, keep_extra):
            content.append(n)
        else:
            drop.append(n)
    from_pane = set()
    for k in want:
        in_pane = json.dumps(column_ref(k), sort_keys=True) in existing
        if k not in kept and (SLICER_SETTINGS.get(k, {}).get("add") or in_pane):
            n, vis[n] = new_slicer(k)
            kept[k] = n
            if in_pane:
                from_pane.add(json.dumps(column_ref(k), sort_keys=True))
            print(f"{page['displayName']}: added a {k} slicer")
    # a slicer again: drop its empty pane filter; one with a condition stays, as it changes the page's numbers
    pf[:] = [f for f in pf if f.get("filter") or json.dumps(f.get("field"), sort_keys=True) not in from_pane]
    missing = [k for k in want if k not in kept]
    if missing:
        sys.exit(f"{page['displayName']}: no slicer on {missing}; slicers on the page: "
                 f"{sorted({field_key(v)[0] for v in vis.values() if vtype(v) == 'slicer'})}")

    # content
    strips = []

    def new_title(n):
        k = prefix_match(n, titles) or (title_of(vis[n]) if title_of(vis[n]) in titles else None)
        return titles.get(k) if k else None

    if content:
        boxes = {n: abspos(n) for n in content}
        minx = min(b[0] for b in boxes.values()); miny = min(b[1] for b in boxes.values())
        maxx = max(b[0] + b[2] for b in boxes.values()); maxy = max(b[1] + b[3] for b in boxes.values())
        kx, ky = (X1 - X0) / max(1, maxx - minx), (y1 - Y0) / max(1, maxy - miny)
        mapped = {n: [X0 + (x - minx) * kx, Y0 + (y - miny) * ky, w * kx, h * ky] for n, (x, y, w, h) in boxes.items()}
        placed = fit(mapped, y1, Y0)
        kcol = KCOL if kx < 0.9 else 1
        for n in content:
            t = new_title(n)
            if vtype(vis[n]) == "textbox":
                vis[n].pop("parentGroupName", None)
            else:
                style_content(vis[n], t, kcol)
                size_table_text(vis[n])
            sort_dates_desc(vis[n])
            by = next((q for k, q in pc.get("sort_within", {}).items() if n.startswith(k)), None)
            if by:   # dates first, then the largest value within each date
                dates = [s for s in vis[n]["visual"]["query"]["sortDefinition"]["sort"] if ref_of(s["field"]) in cfg.get("table_dates_desc", [])]
                val = next(p["field"] for p in vis[n]["visual"]["query"]["queryState"]["Values"]["projections"] if p["queryRef"] == by)
                vis[n]["visual"]["query"]["sortDefinition"] = {"sort": dates + [{"field": val, "direction": "Descending"}]}
            final_title = t or title_of(vis[n])
            g = next((pos for k, pos in pc.get("grid", {}).items() if final_title.startswith(k) or n.startswith(k)), None)
            x, y, w, h = g or placed[n]
            head_w = next((hw for k, hw in pc.get("static_total", {}).items() if n.startswith(k)), None)
            if head_w is not None:
                h -= TOTAL_H
                st = [e for e in vis[n]["visual"].setdefault("objects", {}).get("subTotals", []) if "selector" not in e] or [{"properties": {}}]
                st[0]["properties"].pop("perRowLevel", None)
                st[0]["properties"]["rowSubtotals"] = lit("false")
                vis[n]["visual"]["objects"]["subTotals"] = st
            vis[n]["position"].update(x=x, y=y, width=w, height=h)
            shade = pc.get("column_shading")
            if shade and vtype(vis[n]) == "pivotTable":
                shade_columns(vis[n], shade)
            if head_w is not None:
                new = total_strip(vis[n], head_w)
                if shade:
                    shade_columns(new[0], shade)
                strips += new
            Wr(os.path.join(vdir, n, "visual.json"), vis[n])

    # filter row
    per_row = -(-len(want) // rows)
    for row in range(rows):
        line = want[row * per_row:(row + 1) * per_row]
        slots = max(per_row, 6)
        units = sum(1.5 if is_between(vis[kept[k]]) else 1 for k in line)
        slot = (X1 - X0 - (slots - 1) * GAP) / (units + slots - len(line))
        x = X0
        for k in line:
            v = vis[kept[k]]
            w = slot * (1.5 if is_between(v) else 1)
            label = pc.get("labels", {}).get(k) or LABELS.get(k) or k.split(".", 1)[1].replace("_", " ").capitalize()
            style_slicer(v, x, w, label, row)
            apply_slicer_settings(v, k)
            Wr(os.path.join(vdir, kept[k], "visual.json"), v)
            x += w + GAP

    for n in drop:
        rmtree(os.path.join(vdir, n))
    for hv in header(page["displayName"], pc.get("docs")) + tab_buttons(pc.get("tabs", []), page["displayName"], by_name) + strips:
        Wr(os.path.join(vdir, hv["name"], "visual.json"), hv)
    if not os.path.isdir(os.path.join(vdir, "navBackground")):   # tells sidebar_nav.py the content is already placed
        Wr(os.path.join(vdir, "navBackground", "visual.json"),
           {"$schema": VC, "name": "navBackground", "position": {"x": 0, "y": 0, "z": 50, "width": 208, "height": height, "tabOrder": 50}, "visual": {"visualType": "shape"}})
    page.update(width=1280, height=height, displayOption="FitToWidth" if height > 720 else "FitToPage")   # a taller page scrolls instead of shrinking
    page.pop("objects", None)
    if "hidden" in pc:
        page.pop("visibility", None)
        if pc["hidden"]:
            page["visibility"] = "HiddenInViewMode"
    for i, f in enumerate(pf):
        f["ordinal"] = i
    Wr(page_path, page)
    print(f"{page['displayName']}: {len(kept)} slicers in the row, {moved} to the filter pane, {len(content)} content visuals, {len(drop)} removed")
    return {n for n in drop}, moved


def scrub(o, gone):
    if isinstance(o, dict):
        for k in list(o):
            if k in gone:
                del o[k]
            else:
                scrub(o[k], gone)
    elif isinstance(o, list):
        o[:] = [x for x in o if not (isinstance(x, str) and x in gone)]
        for x in o:
            scrub(x, gone)


def main():
    order = J(os.path.join(PAGES, "pages.json"))["pageOrder"]
    by_name = {J(os.path.join(PAGES, p, "page.json"))["displayName"]: p for p in order}
    unknown = set(cfg["pages"]) - set(by_name)
    if unknown:
        sys.exit(f"pages in layout.json but not in the report: {sorted(unknown)}")
    for n in by_name:
        if n not in cfg["pages"]:
            print(f"{n}: not in layout.json, left as is")
    gone, moved = set(), 0
    for name, pc in cfg["pages"].items():
        g, mv = do_page(by_name[name], pc, by_name)
        gone |= g; moved += mv

    rep_path = os.path.join(DEF, "report.json")
    rep = J(rep_path)
    if moved:
        rep.setdefault("objects", {})["outspacePane"] = [{"properties": {"visible": lit("true"), "expanded": lit("false")}}]

    # bookmarks
    bdir = os.path.join(DEF, "bookmarks")
    if os.path.isdir(bdir):
        if cfg.get("drop_bookmarks"):
            rmtree(bdir)
            print("bookmarks: deleted")
        else:
            for f in os.listdir(bdir):
                if f.endswith(".bookmark.json"):
                    b = J(os.path.join(bdir, f)); scrub(b, gone); Wr(os.path.join(bdir, f), b)

    # theme and resources
    res_dir = os.path.join(REPORT, "StaticResources", "RegisteredResources")
    os.makedirs(res_dir, exist_ok=True)
    shutil.copyfile(os.path.join(TEMPLATES, "themes", "sunculture.json"), os.path.join(res_dir, "SunCulture.json"))
    old_theme = rep["themeCollection"].get("customTheme", {}).get("name")
    rep["themeCollection"]["customTheme"] = {"name": "SunCulture.json",
                                             "reportVersionAtImport": rep["themeCollection"].get("customTheme", {}).get("reportVersionAtImport", rep["themeCollection"]["baseTheme"]["reportVersionAtImport"]),
                                             "type": "RegisteredResources"}
    text = "".join(open(os.path.join(dp, f), encoding="utf-8-sig").read() for dp, _, fs in os.walk(DEF) for f in fs if f.endswith(".json") and f != "report.json")
    used = set(re.findall(r'"ItemName":\s*"([^"]+)"', text)) | {"SunCulture.json", "header-sidebar.png", "sunculture-logo-stacked.png"}
    pkg = next((p for p in rep.setdefault("resourcePackages", []) if p["name"] == "RegisteredResources"), None)
    if pkg is None:
        pkg = {"name": "RegisteredResources", "type": "RegisteredResources", "items": []}
        rep["resourcePackages"].append(pkg)
    dropped = [i["name"] for i in pkg["items"] if i["name"] not in used]
    pkg["items"] = [i for i in pkg["items"] if i["name"] in used]
    if not any(i["name"] == "SunCulture.json" for i in pkg["items"]):
        pkg["items"].append({"name": "SunCulture.json", "path": "SunCulture.json", "type": "Image"})
    for fn in os.listdir(res_dir):
        if fn not in used:
            os.remove(os.path.join(res_dir, fn))
    Wr(rep_path, rep)
    print(f"theme: {old_theme} -> SunCulture.json; {len(dropped)} unused resources removed")

    if cfg.get("nav"):
        nav = J(os.path.join(os.path.dirname(CONFIG), cfg["nav"]))
        new = [by_name[n] for s in nav["sections"] for e in s["pages"] for n in [e["page"], *e.get("also", [])] if n in by_name]
        new += [p for p in order if p not in new]
        pj = J(os.path.join(PAGES, "pages.json")); pj["pageOrder"] = new; Wr(os.path.join(PAGES, "pages.json"), pj)
        print("page order: as in", cfg["nav"])


main()
