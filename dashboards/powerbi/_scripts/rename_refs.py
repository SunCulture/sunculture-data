"""Repoint report references (PBIR) from renamed tables. Called by rename_tables.ps1; can also run on its own.

usage:
    python -I rename_refs.py <Report/definition> old=new [old=new ...] [table.oldcol=newcol ...] [--also file.json ...]

Rewrites "Entity": "<old>" everywhere (column, measure and hierarchy refs, From lists of filters and slicer
selections) and "<old>.<field>" / "Agg(<old>.<field>)" strings in queryRef(s) and metadata selectors only (titles and
text boxes are left alone). --also rewrites every "table.column" string and key in other JSON files (e.g.
layout.json). Case-sensitive, as Power BI writes table names.

table.oldcol=newcol renames a column (or measure) reference of that (old) table, in field refs (direct or through a
From alias) and in queryRef / metadata strings; use it when a table is folded into another whose column has a
different name (e.g. refunds.accountRef=account_ref with refunds=accounts_mv).
"""
import json, os, re, sys

args = sys.argv[1:]
also = []
if "--also" in args:
    i = args.index("--also"); also = args[i + 1:]; args = args[:i]
def_dir, pairs = args[0], args[1:]
MAP, COLS = {}, {}
for p in pairs:
    k, v = p.split("=", 1)
    if "." in k:
        t, c = k.split(".", 1); COLS[(t, c)] = v
    else:
        MAP[k] = v
STR = re.compile(r"(^|[(,\s\[])(" + "|".join(re.escape(k) for k in sorted(MAP, key=len, reverse=True)) + r")\.") if MAP else re.compile(r"(?!)")
stats = {"entity": 0, "strings": 0, "files": 0, "columns": 0}
CSTR = re.compile(r"(^|[(,\s\[])(" + "|".join(re.escape(f"{t}.{c}") for t, c in sorted(COLS, key=lambda x: -len(x[0] + x[1]))) + r")(?=$|[)\s,\]])") if COLS else None
aliases = {}   # From-alias -> table, per file


def fix_str(s):
    if CSTR:
        s = CSTR.sub(lambda m: m.group(1) + m.group(2).split(".", 1)[0] + "." + COLS[tuple(m.group(2).split(".", 1))], s)
    n = STR.sub(lambda m: m.group(1) + MAP[m.group(2)] + ".", s)
    if n != s:
        stats["strings"] += 1
    return n


REF_KEYS = {"queryRef", "queryRefs", "metadata"}   # PBIR keys holding "table.field" strings; titles and text are left alone


def collect_aliases(o):
    if isinstance(o, dict):
        if isinstance(o.get("From"), list):
            for f in o["From"]:
                if isinstance(f, dict) and "Name" in f and "Entity" in f:
                    aliases[f["Name"]] = f["Entity"]
        for v in o.values():
            collect_aliases(v)
    elif isinstance(o, list):
        for v in o:
            collect_aliases(v)


def fix(o, key=None, any_str=False):
    if isinstance(o, dict):
        if COLS and isinstance(o.get("Property"), str) and isinstance(o.get("Expression"), dict):
            sr = o["Expression"].get("SourceRef") or {}
            ent = sr.get("Entity") or aliases.get(sr.get("Source"))
            if (ent, o["Property"]) in COLS:
                o = dict(o, Property=COLS[(ent, o["Property"])]); stats["columns"] += 1
        out = {}
        for k, v in o.items():
            if k == "Entity" and isinstance(v, str) and v in MAP:
                v = MAP[v]; stats["entity"] += 1
            elif isinstance(v, str):
                v = fix_str(v) if (any_str or k in REF_KEYS) else v
            else:
                v = fix(v, k, any_str)
            out[fix_str(k) if any_str else k] = v
        return out
    if isinstance(o, list):
        return [(fix_str(v) if (any_str or key in REF_KEYS) else v) if isinstance(v, str) else fix(v, key, any_str) for v in o]
    return o


QUOTED = re.compile(r'(?<=")(' + "|".join(re.escape(k) for k in sorted(MAP, key=len, reverse=True)) + r')\.') if MAP else re.compile(r"(?!)")
for p in also:   # text replace keeps the file's own formatting
    with open(p, encoding="utf-8-sig") as fh:
        raw = fh.read()
    new = QUOTED.sub(lambda m: MAP[m.group(1)] + ".", raw)
    json.loads(new)
    if new != raw:
        with open(p, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(new)
        print(f"{p}: {len(QUOTED.findall(raw))} refs")

files = [os.path.join(r, f) for r, _d, fs in os.walk(def_dir) for f in fs if f.endswith(".json")]
for p in files:
    with open(p, encoding="utf-8-sig") as fh:
        raw = fh.read()
    data = json.loads(raw)
    aliases.clear(); collect_aliases(data)
    new = fix(data)
    if new != data:
        with open(p, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(json.dumps(new, indent=2, ensure_ascii=False) + ("\n" if raw.endswith("\n") else ""))
        stats["files"] += 1
print("report:", stats)
