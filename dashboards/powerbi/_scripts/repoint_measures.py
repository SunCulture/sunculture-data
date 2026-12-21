"""Repoint report measure references from their old table to _Measures (PBIR). Called by move_measures.ps1.

usage:
    python -I repoint_measures.py <Report/definition> <moved.json> <model.bim>

moved.json: [{"name": "<measure>", "from": "<old table>"}, ...]. Rewrites "Entity" in Measure refs (visuals, filters,
bookmarks) and "<old>.<measure>" strings (queryRef, metadata selectors). Stops without writing if a measure shares
its name with a column on the old table, or a ref goes through a From-alias (handle those by hand).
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


def fix(o, aliases):
    changed = False
    if isinstance(o, dict):
        if isinstance(o.get("From"), list):
            aliases = dict(aliases)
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
                stats["alias"] += 1
        for k, v in list(o.items()):
            if isinstance(v, str) and v in str_map:
                o[k] = str_map[v]; stats["strings"] += 1; changed = True
            else:
                changed |= fix(v, aliases)
    elif isinstance(o, list):
        for i, v in enumerate(o):
            if isinstance(v, str) and v in str_map:
                o[i] = str_map[v]; stats["strings"] += 1; changed = True
            else:
                changed |= fix(v, aliases)
    return changed


todo = []
for root, _d, files in os.walk(def_dir):
    for f in files:
        if f.endswith(".json"):
            p = os.path.join(root, f)
            with open(p, encoding="utf-8-sig") as fh:
                data = json.load(fh)
            if fix(data, {}):
                todo.append((p, data))
if stats["alias"]:
    sys.exit(f"{stats['alias']} measure refs go through a From alias; nothing written")
for p, data in todo:
    with open(p, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
stats["files"] = len(todo)
print("report:", stats)
