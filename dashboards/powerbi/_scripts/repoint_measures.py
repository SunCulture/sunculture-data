"""Repoint report measure references from their old table to _Measures (PBIR). Called by move_measures.ps1.

usage:
    python -I repoint_measures.py <Report/definition> <moved.json> <model.bim>

moved.json: [{"name": "<measure>", "from": "<old table>"}, ...]. Rewrites "Entity" in Measure refs (visuals, filters,
bookmarks) and "<old>.<measure>" strings (queryRef, metadata selectors). A ref through a From-alias (filters, e.g.
"Source": "c") gets its own _Measures entry in that From list and points to it, so other refs on the alias are untouched.
From entries on a table no longer in the model (a dropped measure holder) are removed when nothing uses their alias.
Stops without writing if a measure shares its name with a column on the old table, or a dropped table is still used.
"""
import json, os, sys

def_dir, moved_json, bim = sys.argv[1:4]
moved = json.load(open(moved_json, encoding="utf-8-sig"))
moved = {(x["from"].lower(), x["name"].lower()): x for x in moved}
model = json.load(open(bim, encoding="utf-8-sig"))["model"]
cols = {(t["name"].lower(), c["name"].lower()) for t in model["tables"] for c in t.get("columns", [])}
clash = [k for k in moved if k in cols]
if clash:
    sys.exit(f"measure/column name clash: {clash}")
str_map = {f"{x['from']}.{x['name']}": f"_Measures.{x['name']}" for x in moved.values()}
stats = {"entity": 0, "strings": 0, "alias": 0, "files": 0}


def measures_alias(frm):
    """Name of the _Measures entry in a From list, added if missing."""
    for f in frm:
        if isinstance(f, dict) and f.get("Entity") == "_Measures":
            return f["Name"]
    names = {f.get("Name") for f in frm if isinstance(f, dict)}
    n = next(x for x in ("_m", "_m1", "_m2", "_m3") if x not in names)
    frm.append({"Name": n, "Entity": "_Measures", "Type": 0})
    return n


def fix(o, aliases, frm=None):
    changed = False
    if isinstance(o, dict):
        if isinstance(o.get("From"), list):
            aliases = dict(aliases); frm = o["From"]
            for f in o["From"]:
                if isinstance(f, dict) and "Name" in f and "Entity" in f:
                    aliases[f["Name"]] = f["Entity"]
        ms = o.get("Measure")
        if isinstance(ms, dict) and isinstance(ms.get("Expression"), dict):
            sr = ms["Expression"].get("SourceRef", {})
            prop = (ms.get("Property") or "").lower()
            if "Entity" in sr and (sr["Entity"].lower(), prop) in moved:
                sr["Entity"] = "_Measures"; stats["entity"] += 1; changed = True
            elif "Source" in sr and (aliases.get(sr["Source"], "").lower(), prop) in moved:
                if frm is None:
                    stats["alias_unresolved"] = stats.get("alias_unresolved", 0) + 1
                else:
                    sr["Source"] = measures_alias(frm); stats["alias"] += 1; changed = True
        for k, v in list(o.items()):
            if isinstance(v, str) and v in str_map:
                o[k] = str_map[v]; stats["strings"] += 1; changed = True
            else:
                changed |= fix(v, aliases, frm)
    elif isinstance(o, list):
        for i, v in enumerate(o):
            if isinstance(v, str) and v in str_map:
                o[i] = str_map[v]; stats["strings"] += 1; changed = True
            else:
                changed |= fix(v, aliases, frm)
    return changed


tables = {t["name"] for t in model["tables"]}


def sources(o, out):
    if isinstance(o, dict):
        for k, v in o.items():
            if k == "Source" and isinstance(v, str):
                out.add(v)
            elif k != "From":
                sources(v, out)
    elif isinstance(o, list):
        for v in o:
            sources(v, out)
    return out


def entities(o, out):
    if isinstance(o, dict):
        for k, v in o.items():
            if k == "Entity" and isinstance(v, str):
                out.add(v)
            else:
                entities(v, out)
    elif isinstance(o, list):
        for v in o:
            entities(v, out)
    return out


def prune(o):
    """Drop From entries on tables missing from the model whose alias is unused."""
    changed = False
    if isinstance(o, dict):
        frm = o.get("From")
        if isinstance(frm, list):
            used = sources(o, set())
            keep = [f for f in frm if not (isinstance(f, dict) and f.get("Entity") and f["Entity"] not in tables and f.get("Name") not in used)]
            if len(keep) != len(frm):
                o["From"] = keep; stats["pruned"] = stats.get("pruned", 0) + len(frm) - len(keep); changed = True
        for v in o.values():
            changed |= prune(v)
    elif isinstance(o, list):
        for v in o:
            changed |= prune(v)
    return changed


todo, missing = [], set()
for root, _d, files in os.walk(def_dir):
    for f in files:
        if f.endswith(".json"):
            p = os.path.join(root, f)
            with open(p, encoding="utf-8-sig") as fh:
                data = json.load(fh)
            ch = fix(data, {})
            ch |= prune(data)
            if ch:
                todo.append((p, data))
            missing |= {e for e in entities(data, set()) if e not in tables}
if missing:
    sys.exit(f"report still uses tables not in the model: {sorted(missing)}; nothing written")
if stats.get("alias_unresolved"):
    sys.exit(f"{stats['alias_unresolved']} measure refs go through a From alias with no From list; nothing written")
for p, data in todo:
    with open(p, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
stats["files"] = len(todo)
print("report:", stats)
