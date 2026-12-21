"""Find, or replace, report fields that use auto date/time hierarchies (Year > Quarter > Month > Day), so auto
date/time can be turned off (STANDARDS.md, Model) without breaking visuals.

usage:
    python -I fix_date_hierarchies.py <Report/definition>                       # list them
    python -I fix_date_hierarchies.py <Report/definition> --map schedule.installment_date=schedule.month_started [--map ...]

List mode prints each use: file, table.column, level, where it sits. Pick a real column to replace each hierarchy
(usually a month column on the same table, or the Date table) and pass one --map per hierarchy column.

Replace mode, per visual: the hierarchy's projections (Year, Month, ...) become one projection on the mapped column;
sorts point at it; empty filter cards are repointed (filters WITH a condition on a level are dropped and printed);
queryRef/metadata strings and matrix expansion states follow. Bookmarks: data state that reads a hierarchy is
removed, only when the bookmark has suppressData (display-only); otherwise the script stops. Stops if anything is
left over or a hierarchy column has no --map. Close the report in Desktop first.
"""
import argparse, json, os, sys
from collections import Counter

ap = argparse.ArgumentParser()
ap.add_argument("report_def")
ap.add_argument("--map", action="append", default=[], help="table.column=table.column")
a = ap.parse_args()
root = a.report_def


def split(s):
    t, c = s.split(".", 1)
    return t, c


MAP = {split(k): split(v) for k, v in (m.split("=", 1) for m in a.map)}
pages = {}
for pid in os.listdir(os.path.join(root, "pages")):
    pj = os.path.join(root, "pages", pid, "page.json")
    if os.path.isfile(pj):
        pages[pid] = json.load(open(pj, encoding="utf-8-sig"))["displayName"]


def load(p):
    with open(p, encoding="utf-8-sig") as f:
        return json.load(f)


def save(p, d):
    with open(p, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(d, indent=2, ensure_ascii=False) + "\n")


def label(rel):
    parts = rel.split("/")
    if parts[0] == "pages" and len(parts) > 3:
        return f"{pages.get(parts[1], parts[1])} / {parts[3]}"
    return rel


# ------------------------------------------------------------------ list
def list_refs():
    cnt = Counter()

    def walk(o, path, rel, aliases):
        if isinstance(o, dict):
            if isinstance(o.get("From"), list):
                aliases = dict(aliases, **{f["Name"]: f["Entity"] for f in o["From"] if "Name" in f and "Entity" in f})
            hl = o.get("HierarchyLevel")
            if isinstance(hl, dict):
                h = hl["Expression"]["Hierarchy"]
                ex = h["Expression"]
                if "PropertyVariationSource" in ex:
                    pv = ex["PropertyVariationSource"]; sr = pv["Expression"]["SourceRef"]
                    t = sr.get("Entity") or aliases.get(sr.get("Source"), "?")
                    c = pv["Property"]
                else:
                    sr = ex.get("SourceRef", {}); t = sr.get("Entity") or aliases.get(sr.get("Source")); c = "(user hierarchy)"
                where = "/".join(p for p in path if not p.isdigit())[-60:]
                cnt[(label(rel), f"{t}.{c}", hl["Level"], where)] += 1
            for k, v in o.items():
                walk(v, path + [k], rel, aliases)
        elif isinstance(o, list):
            for i, v in enumerate(o):
                walk(v, path + [str(i)], rel, aliases)

    for dp, _d, files in os.walk(root):
        for f in files:
            if f.endswith(".json"):
                p = os.path.join(dp, f)
                walk(load(p), [], os.path.relpath(p, root).replace("\\", "/"), {})
    cols = Counter(k[1] for k in cnt)
    for k, v in sorted(cnt.items()):
        print(v, " | ".join(k))
    print(f"\n{sum(cnt.values())} hierarchy refs; columns: {dict(cols)}")
    if cols:
        print("next: rerun with --map <table.column>=<table.column> for each column above")


# ------------------------------------------------------------------ replace
log = []


def hier_src(field):
    hl = (field or {}).get("HierarchyLevel")
    if not hl:
        return None
    pv = hl["Expression"]["Hierarchy"]["Expression"].get("PropertyVariationSource")
    if not pv:
        return None
    key = (pv["Expression"]["SourceRef"].get("Entity"), pv["Property"])
    if key not in MAP:
        sys.exit(f"no --map for hierarchy column {key[0]}.{key[1]}")
    return key


def col(key):
    t, c = MAP[key]
    return {"Column": {"Expression": {"SourceRef": {"Entity": t}}, "Property": c}}


def qref(key):
    t, c = MAP[key]
    return f"{t}.{c}"


def fix_strings(o, prefixes):
    items = o.items() if isinstance(o, dict) else enumerate(o) if isinstance(o, list) else []
    for k, v in list(items):
        if isinstance(v, str):
            for pre, key in prefixes.items():
                if v.startswith(pre):
                    o[k] = qref(key)
        else:
            fix_strings(v, prefixes)


def fix_visual(p, rel):
    d = load(p)
    if '"HierarchyLevel"' not in json.dumps(d):
        return
    v = d["visual"]
    q = v.get("query", {})
    prefixes = {}
    for role, st in q.get("queryState", {}).items():
        out, seen = [], set()
        for pr in st.get("projections", []):
            key = hier_src(pr["field"])
            if not key:
                out.append(pr); continue
            prefixes[f"{key[0]}.{key[1]}.Variation."] = key
            if key in seen:
                continue
            seen.add(key)
            npr = {"field": col(key), "queryRef": qref(key), "nativeQueryRef": MAP[key][1]}
            if "active" in pr:
                npr["active"] = pr["active"]
            out.append(npr)
            log.append(f"{label(rel)}: {role} {key[0]}.{key[1]} hierarchy -> {qref(key)}")
        st["projections"] = out
    for srt in q.get("sortDefinition", {}).get("sort", []):
        key = hier_src(srt["field"])
        if key:
            srt["field"] = col(key)
    fc = d.get("filterConfig")
    if fc and fc.get("filters"):
        out, seen = [], set()
        for f in fc["filters"]:
            key = hier_src(f.get("field"))
            if not key:
                out.append(f); continue
            if "filter" in f:
                log.append(f"{label(rel)}: DROPPED filter with a condition on {key} level {f['field']['HierarchyLevel']['Level']}")
                continue
            if key in seen:
                continue
            seen.add(key)
            nf = {k: x for k, x in f.items() if k != "field"}
            nf.update(field=col(key), type="Categorical")
            out.append(nf)
        for i, f in enumerate(out):
            if "ordinal" in f:
                f["ordinal"] = i
        fc["filters"] = out
    if v.get("expansionStates"):
        keep = [e for e in v["expansionStates"] if "Variation." not in json.dumps(e)]
        if len(keep) != len(v["expansionStates"]):
            log.append(f"{label(rel)}: reset {len(v['expansionStates']) - len(keep)} matrix expansion state(s)")
        if keep:
            v["expansionStates"] = keep
        else:
            v.pop("expansionStates")
    fix_strings(d, prefixes)
    if '"HierarchyLevel"' in json.dumps(d):
        sys.exit(f"hierarchy left in {rel}")
    save(p, d)


def bad(o):
    s = json.dumps(o)
    return '"HierarchyLevel"' in s or "LocalDateTable_" in s


def fix_bookmark(p, rel):
    d = load(p)
    if not bad(d):
        return
    if not d.get("options", {}).get("suppressData"):
        sys.exit(f"{rel}: bookmark captures data state with a date hierarchy; fix it by hand")
    n = 0
    for sec in d.get("explorationState", {}).get("sections", {}).values():
        for vc in sec.get("visualContainers", {}).values():
            if bad(vc.get("filters")):
                vc.pop("filters"); n += 1
            sv = vc.get("singleVisual", {})
            for k in list(sv):
                if k not in ("visualType", "objects", "display") and bad(sv[k]):
                    sv.pop(k); n += 1
    if bad(d):
        sys.exit(f"hierarchy left in {rel}")
    save(p, d)
    log.append(f"{rel}: removed {n} stale data-state entries")


if not MAP:
    list_refs()
else:
    for dp, _d, files in os.walk(root):
        for f in files:
            p = os.path.join(dp, f)
            rel = os.path.relpath(p, root).replace("\\", "/")
            if f == "visual.json":
                fix_visual(p, rel)
            elif f.endswith(".bookmark.json"):
                fix_bookmark(p, rel)
    print("\n".join(log) or "no hierarchy refs")
