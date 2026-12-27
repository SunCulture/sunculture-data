"""Remove filter cards that point at tables or fields the model does not have, from every visual and page of a .pbip report.

usage:
    python -I clean_filters.py "<path>/<Name>.Report/definition" "<path>/model.bim" [--dry-run]

Only cards with no condition are removed; a card WITH a condition on a missing field is printed and left, because removing it
would change what the visual shows. Sorts on missing fields are removed too. Close the report in Desktop first.
"""
import argparse, json, os

ap = argparse.ArgumentParser()
ap.add_argument("report_def"); ap.add_argument("model_bim"); ap.add_argument("--dry-run", action="store_true")
a = ap.parse_args()


def load(p):
    with open(p, encoding="utf-8-sig") as f:
        return json.load(f)


fields = {}
for t in load(a.model_bim)["model"]["tables"]:
    fields[t["name"].lower()] = {x["name"].lower() for k in ("columns", "measures", "hierarchies") for x in t.get(k, [])}


def missing(o, alias):
    """every Column / Measure / Hierarchy in o that the model lacks, as table.field"""
    out = []
    if isinstance(o, dict):
        for k in ("Column", "Measure", "Hierarchy"):
            x = o.get(k)
            if isinstance(x, dict) and "SourceRef" in x.get("Expression", {}):
                s = x["Expression"]["SourceRef"]
                t, f = s.get("Entity") or alias.get(s.get("Source")), x.get("Property") or x.get("Hierarchy")
                if t and f and f.lower() not in fields.get(t.lower(), set()):
                    out.append(f"{t}.{f}")
        for v in o.values():
            out += missing(v, alias)
    elif isinstance(o, list):
        for v in o:
            out += missing(v, alias)
    return out


removed = kept = 0
for dp, _, fs in os.walk(os.path.join(a.report_def, "pages")):
    for fn in fs:
        if fn not in ("visual.json", "page.json"):
            continue
        p = os.path.join(dp, fn)
        d = load(p)
        n0 = removed
        flt = d.get("filterConfig", {}).get("filters", [])
        keep = []
        for f in flt:
            m = missing(f.get("field"), {})
            if m and "filter" not in f:
                removed += 1
                continue
            if m:
                kept += 1
                print(f"kept, has a condition: {p}: {', '.join(m)}")
            keep.append(f)
        if len(keep) != len(flt):
            d["filterConfig"]["filters"] = keep
        sd = d.get("visual", {}).get("query", {}).get("sortDefinition", {})
        good = [s for s in sd.get("sort", []) if not missing(s, {})]
        if len(good) != len(sd.get("sort", [])):
            removed += len(sd["sort"]) - len(good)
            if good:
                sd["sort"] = good
            else:
                del d["visual"]["query"]["sortDefinition"]
        if removed != n0 and not a.dry_run:
            with open(p, "w", encoding="utf-8", newline="\n") as f:
                f.write(json.dumps(d, indent=2, ensure_ascii=False) + "\n")
print(f"{'would remove' if a.dry_run else 'removed'} {removed} filter cards and sorts on missing fields; {kept} with a condition left")
