# Power BI: working rules for Claude

- Work on **.pbip** projects only. A `.pbix` is read-only for analysis; ask the user to save it as `.pbip` before editing.
- Model edits go in `*.SemanticModel/definition/` (TMDL); report edits go in `*.Report/definition/` (PBIR JSON). Never edit `.pbi/cache.abf` or `localSettings.json`.
- Build and review against `_templates/STANDARDS.md`. Cite the checklist item when flagging an issue.
- When removing a table, column or measure, first search every `visual.json`, `page.json`, `report.json` and TMDL file for references and update or remove them in the same change.
- Use the scripts in `_scripts/` (see its README) for reviews, cleanup, layout and checks: `inventory.py`, `model_checks.py`, `model_usage.py`, `model_size.ps1`, `move_measures.ps1`, `fix_date_hierarchies.py`, `prune_model.ps1`, `validate.ps1`, `layout.py`, `sidebar_nav.py`, `pbix_to_pbip.ps1`, `measure_check.ps1` (after a refresh), `rename_tables.ps1`, `date_table.ps1` (one `Date` table in place of several calendars), `number_titles.py` (numbered "Chart n:" / "Table n:" titles on every page; rerun after visuals change). Table names match their dataflow table (user preference, 2026-12-21). When one falls short, improve it in `_scripts/` (and its README) instead of writing a one-off script.
- Multi-page dashboards get the navigation sidebar from `_scripts/sidebar_nav.py` and a `nav.json` next to the `.pbip`; rerun it after any page is added, removed or renamed. Never hand-edit `nav*` visuals. The page layout comes from `_scripts/layout.py` and a `layout.json` next to the `.pbip` (slicers kept per page, titles, grid); change the layout there and rerun it.
- Preserve `lineageTag` values on existing objects. New objects get a new GUID.
- Every model keeps all its measures in a `_Measures` table with display folders (`STANDARDS.md`, Model). New measures always go there. When a dashboard whose measures sit elsewhere is next edited, move them all in that change:
  - Move them with TOM using `Measure.Clone()`, so names, expressions, format strings, descriptions and `lineageTag`s stay the same.
  - Repoint every visual reference (`"Entity": "<old table>"` → `"_Measures"`, including `queryRef`s and `metadata` selectors) and every Q&A binding.
  - Drop measure-holder tables that end up empty.
  - Record the move in the CHANGELOG.
- Measure names follow the reporting terminology used in sales reports ("Selling Agents", "SSC", "Productivity (X)").
- In review write-ups, describe patterns in the data and frame causes as possibilities ("may suggest"), not facts.
- After any edit, tell the user to open the `.pbip` in Desktop and check the affected pages before publishing. Do not publish to a workspace unless the user explicitly asks for that specific deploy.
- Model inspection on a file open in Desktop: `_scripts/desktop_engines.ps1` lists each open window with its engine port; the scripts take `-Port` or `-Title`. TOM/ADOMD libraries: `_scripts/get_libs.ps1` (into the git-ignored `_scripts/.lib/`). Only read a model open in Desktop; compile checks run on the blank Desktop that `validate.ps1` starts and stops itself.
