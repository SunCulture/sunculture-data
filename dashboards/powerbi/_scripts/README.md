# Power BI scripts

## Table of Contents

- [Set-up](#set-up)
- [Workflow](#workflow)
- [Scripts](#scripts)
- [Examples](#examples)
- [Rules](#rules)

Reusable scripts for reviewing, cleaning up and laying out SunCulture Power BI dashboards (`.pbip` projects). They take a dashboard's paths as arguments; nothing in them is specific to one dashboard. Standards and brand rules live in [`../_templates/`](../_templates/).

## Set-up

1. Python 3.9+ and Windows PowerShell 5.1 (both already used in this repo).
2. Once per machine, from this folder: `.\get_libs.ps1`. It downloads the Analysis Services client libraries (AMO/TOM and ADOMD.NET, NuGet `Microsoft.AnalysisServices.*.retail.amd64`) into `_scripts\.lib\` (git-ignored).

## Workflow

| Step | What | Scripts |
|---|---|---|
| 1. Project | Get a `.pbip`: in Desktop, File > Save as > Power BI project. If that fails, build it from the open `.pbix`. | `pbix_to_pbip.ps1` |
| 2. Review | Inventory the report, measure size, find unused/broken objects, check against `STANDARDS.md`; write the README's "Review - <version>" from the output. | `inventory.py`, `model_size.ps1`, `convert_model.ps1`, `model_usage.py`, `model_checks.py` |
| 3. Cleanup | Measures into `_Measures`; date hierarchies off before auto date/time; remove unused objects; compile check. | `move_measures.ps1`, `fix_date_hierarchies.py`, `prune_model.ps1`, `validate.ps1` |
| 4. Layout | Brand layout from `layout.json`, then the sidebar from `nav.json` (both next to the `.pbip`). | `layout.py`, `sidebar_nav.py` |
| 5. Check | Rerun `model_usage.py` / `model_checks.py` and `validate.ps1`; then open the `.pbip` in Desktop, refresh, and evaluate every measure on the refreshed data. | `measure_check.ps1` |

Close the report in Desktop before any script that writes to it (steps 3 and 4), or Desktop saves its own copy over the change. Record every change in the dashboard's CHANGELOG.

## Scripts

| # | Script | What it does | Writes |
|---|---|---|---|
| 1 | `get_libs.ps1` | Downloads AMO/TOM and ADOMD.NET into `.lib\` | `.lib\` |
| 2 | `desktop_engines.ps1` | Lists open Desktop windows with their engine port | — |
| 3 | `pbix_to_pbip.ps1` | Builds a `.pbip` from a `.pbix` open in Desktop: report (PBIR) from the pbix zip, model (TMDL) from the engine. A live-connected (thin) report gets the report only, bound `byConnection` to its published dataset | new project |
| 4 | `convert_model.ps1` | Model as `.bim` or TMDL, from a TMDL folder, a `.bim` or a running engine | the output file |
| 5 | `inventory.py` | Markdown inventory: pages, visuals (type, title, position, fields with their display names, visual-level filters), slicers and saved selections, report and page filters, bookmarks and their buttons, theme, resources | `--out` file |
| 6 | `model_size.ps1` | In-memory MB and rows per table, from the open model (read-only) | — |
| 7 | `model_usage.py` | Which tables, columns and measures the report reaches (through DAX, relationships, sort-by); unused and broken objects | `--json` file |
| 8 | `model_checks.py` | Standards check table (Pass/Fail with detail) and the lists behind it, ready for the README review | `--out` file |
| 9 | `move_measures.ps1` | Moves every measure into `_Measures` with display folders (keeps lineage tags) and repoints the report via `repoint_measures.py` (including filter refs through a `From` alias); drops emptied measure-holder tables (also a `Row("Column", BLANK())` placeholder) and their Q&A entries | TMDL, report |
| 10 | `fix_date_hierarchies.py` | Lists auto date/time hierarchy fields in the report; with `--map`, points them at real columns | report |
| 10b | `clean_filters.py` | Removes empty filter cards and sorts that point at tables or fields the model does not have; a card with a condition is listed and left (`--dry-run` to preview). Run before the review and again after `prune_model.ps1` | report |
| 11 | `prune_model.ps1` | Removes what `model_usage.py` lists (and auto date/time with `-DisableAutoDate`) | TMDL |
| 12 | `validate.ps1` | Deploys the model to its own blank Desktop, runs a Calculate refresh, lists objects in error, closes that Desktop | — |
| 13 | `layout.py` | BRAND.md layout from `layout.json`: canvas, header, ≤ 6-slicer filter row (others to the filter pane), content on the grid, theme, old chrome and bookmarks out; `slicer_settings` makes a slicer single-select with a default value, sorts it (e.g. newest month first) and adds it to pages that lack it; `drop_cards` removes old refresh-time cards; `docs` adds a header button to a page's documentation; `keep` keeps text boxes with their own style; `slicer_rows` allows more than 6 slicers on a page over several rows (agreed exceptions only); `column_shading` gives each column group of a matrix a light background; `sort_within` sorts a matrix by a value inside each date; `static_total` puts a Total strip under a matrix that stays visible while its rows scroll; `tabs` draws page buttons in the filter row for a page and its hidden variants; `hidden` hides or shows a page; `table_font_size` sets all table text, also below the 8 pt that Desktop's format pane stops at | report |
| 14 | `sidebar_nav.py` | Navigation sidebar on every page from `nav.json` (hidden pages may be left out, or listed in a page's `also` so its button stays highlighted on them; optional `font_size`, `step`, and a short `label` per page; buttons move closer together, down to 28 px, when they would run past the shortest page) | report |
| 14b | `card_pages.py` | A card-grid page plus one hidden detail page per card (filter row, units card, product and region charts, a table with that card's columns) from a config JSON; cards open their page through a transparent button (`"detail": false` for display-only cards; `"card_border": false` drops the tile borders; a card's `"short"` label is used on the overview; `country`, `region_column`, `sort_column` for other models). Worked examples: `ke/sales/v2_20261125/funnel_pages.json`, `ug/sales/v2_20261124/funnel_pages.json` | report |
| 14c | `table_page.py` | One page from a config JSON: header, filter row, KPI card and numbered tables (columns and measures from any table), cloned from a template page's visuals. Worked example: `ug/sales/v2_20261124/tat_page.json` | report |
| 14d | `number_titles.py` | Numbers chart and table titles on every page ("Chart 1: …", "Table 1: …"), per page in reading order; replaces old numbers, drops a leading "# "; `--dry-run`, `--page`. Rerun after visuals are added, moved or removed | report |
| 15 | `measure_check.ps1` | Evaluates every measure of the open, refreshed model with no filters: errors, blanks, slow (> 2 s) measures; `-Query` runs extra DAX checks; `-QueryOnly` skips the scan and times each query (e.g. a slow measure vs a rewrite in `DEFINE`) (read-only) | — |
| 16 | `rename_tables.ps1` | Renames tables (`-Map old=new`) and repoints DAX, partitions, query order, Q&A bindings, the report (via `rename_refs.py`) and `-Also` files such as `layout.json`; lineage tags kept. `-Merge` folds a table into an existing one instead (e.g. `refunds=accounts_mv`, with `table.oldcol=newcol` pairs for columns named differently) and removes the old table, its relationships and Q&A entries | TMDL, report |
| 16b | `date_table.ps1` | Adds one standard `Date` table (marked, single-direction links from `-Link` columns) and folds old calendars into it (`-Replace`): DAX and report references repointed, their relationships, Q&A entries and tables removed. `-End` sets the last date (default `TODAY()`; needed when a linked column holds month-end or future dates). Run `model_usage.py` after it; a calendar column with no match in `Date` shows as a broken reference | TMDL, report |
| — | `_common.ps1`, `repoint_measures.py`, `rename_refs.py` | Helpers used by the scripts above. `Remove-StaleQnA` (in `_common.ps1`) drops Q&A entries bound to a table, column, measure or hierarchy that is no longer in the model; call it after removing any of them | |

## Examples

From this folder, with `$d = "..\ug\credit_history\v1_20261217"`, `$sm = "$d\Credit History - Ug.SemanticModel"`, `$rep = "$d\Credit History - Ug.Report"`, `$tmp = $env:TEMP`:

```powershell
# review
.\desktop_engines.ps1
.\model_size.ps1 -Title "Credit History"
python -I inventory.py "$rep\definition" --out "$tmp\inventory.md"
.\convert_model.ps1 -From "$sm\definition" -To "$tmp\model.bim"
python -I model_usage.py "$tmp\model.bim" "$rep\definition" --ignore-empty-filters --json "$tmp\usage.json"
python -I model_checks.py "$tmp\model.bim" "$rep\definition" --usage "$tmp\usage.json" --out "$tmp\checks.md"

# cleanup (report closed in Desktop)
.\move_measures.ps1 -Model "$sm\definition" -Folders "$tmp\folders.json" -Template   # then fill in the folders
.\move_measures.ps1 -Model "$sm\definition" -Report "$rep\definition" -Folders "$tmp\folders.json"
python -I fix_date_hierarchies.py "$rep\definition"                                 # list; then rerun with --map a.b=c.d
.\prune_model.ps1 -Model "$tmp\model.bim" -UsageJson "$tmp\usage.json" -OutTmdl "$sm\definition" -DisableAutoDate -LogPath "$tmp\prune.log"
.\validate.ps1 -Model "$sm\definition"
.\rename_tables.ps1 -Model "$sm\definition" -Report "$rep\definition" -Map 'CH=installment_payments','calendar3=Date' -Also "$d\layout.json"

# layout (report closed in Desktop)
python -I layout.py $rep "$d\layout.json"
python -I sidebar_nav.py $rep "$d\nav.json"

# after the refresh in Desktop (read-only)
.\measure_check.ps1 -Title "Credit History" -Query 'EVALUATE SUMMARIZECOLUMNS(schedule[snapshot_selection], "rows", COUNTROWS(schedule))'
```

`ug/credit_history/v1_20261217/layout.json` and `nav.json` are worked examples.

## Rules

- Scripts only read a model open in Desktop (`-Port` / `-Title`); they write only to `.pbip` files on disk. `validate.ps1` starts and stops its own Desktop and never touches one you have open.
- Never edit `.pbi/cache.abf` or `localSettings.json`.
- When a script falls short, improve it here (and this README) rather than writing a one-off in a scratch folder.
