# Power BI Dashboards

## Table of Contents

- [Overview](#overview)
- [Dashboards](#dashboards)
- [Folder layout](#folder-layout)
- [Inside a .pbip project](#inside-a-pbip-project)
- [Templates](#templates)
- [Scripts](#scripts)
- [Building a dashboard](#building-a-dashboard)
- [Dashboard README format](#dashboard-readme-format)
- [What goes in git](#what-goes-in-git)

## Overview

SunCulture Power BI dashboards, saved as **Power BI projects (.pbip)** so the report and model are text files that can be reviewed, diffed and edited (by people or Claude) like code. Rules Claude follows here: [`CLAUDE.md`](CLAUDE.md).

## Dashboards

Dashboards committed as `.pbip` projects. Each folder's README has its purpose, review and pages; its CHANGELOG has the history.

| #   | Dashboard                 | Country | Folder                                                                          | Status                                                    |
| --- | ------------------------- | ------- | ------------------------------------------------------------------------------- | --------------------------------------------------------- |
| 1   | Credit History - Ke       | Ke      | [`ke/credit_history/v1_20261217/`](ke/credit_history/v1_20261217/README.md)     | Rebuilt, under review                                     |
| 2   | Credit History - Ug       | Ug      | [`ug/credit_history/v1_20261217/`](ug/credit_history/v1_20261217/README.md)     | Rebuilt, reviewed in Desktop                              |
| 3   | PAYG Dashboard - Ke       | Ke      | [`ke/payg/payg_v2/`](ke/payg/payg_v2/README.md)                                 | Prototype (README only; `.pbip` not yet committed)        |
| 4   | Sales Dashboard - Ug      | Ug      | [`ug/sales/v2_20261124/`](ug/sales/v2_20261124/Readme.md)                       | In build                                                  |
| 5   | Operations Dashboard - KE | Ke      | [`ke/ops/operations_v2/`](ke/ops/operations_v2/README.md)                       | Rebuilt                                                   |
| 6   | Carbon Dashboard - KE     | Ke      | [`ke/carbon/carbon_v2/`](ke/carbon/carbon_v2/README.md)                         | Rebuilt; replaces the 3 reports in `ke/carbon/carbon_v1/` |
| 7   | RBF Sales Tracker         | Ke, Ug  | [`global/rbf/rbf_sales_tracker_v2/`](global/rbf/rbf_sales_tracker_v2/README.md) | Rebuilt                                                   |
| 8   | ESG Dashboard             | Global  | [`esg/`](esg/README.md)                                                         | Built, not published                                      |

Add a row here when a new dashboard is committed.

## Folder layout

```
powerbi/
├── _templates/                 shared theme, brand rules, checklist, assets
├── _scripts/                   review, cleanup, layout and check scripts (see its README)
├── CLAUDE.md                   rules Claude follows in this folder
└── <country>/<domain>/         ke, ug, global, esg … / payg, sales, ops, cx …
    ├── v1_<yyyymmdd>/          a version, dated when it was started (newer folders)
    ├── <dashboard>_v1/         original .pbix (not in git) + review/ (older folders)
    └── <dashboard>_v2/         rebuilt .pbip project + README.md + CHANGELOG.md
```

New versions use dated folders, e.g. `ug/credit_history/v1_20261217/` holds `Credit History - Ug.pbip`. Older dashboards keep `<dashboard>_v1/` (original `.pbix`) and `<dashboard>_v2/` (rebuilt `.pbip`), e.g. `ke/payg/payg_v2/`.

## Inside a .pbip project

```
Credit History - Ke.pbip                 open this in Power BI Desktop (File → Open)
Credit History - Ke.Report/              the report: pages and visuals
├── definition.pbir                      points the report at its semantic model
├── definition/
│   ├── report.json                      report settings, theme, registered images
│   ├── pages/<page id>/page.json        one folder per page
│   ├── pages/<page id>/visuals/<id>/visual.json   one file per visual
│   └── bookmarks/
└── StaticResources/                     theme JSON and images (logo, header)
Credit History - Ke.SemanticModel/       the model: data, measures, relationships
├── definition.pbism
└── definition/
    ├── model.tmdl, database.tmdl, relationships.tmdl
    └── tables/<table>.tmdl              columns, measures and Power Query (M) per table
```

- **Report** (PBIR, JSON): layout and formatting. A visual is a small file, so a change shows up as a readable diff.
- **Semantic model** (TMDL, text): tables, DAX measures, calculated columns, relationships and source queries. A measure changed in Desktop appears as a one-line diff.
- `.pbi/` folders hold local state: `cache.abf` is the loaded data, `localSettings.json` is per machine. Neither is committed.

## Templates

`_templates/` (details in [`_templates/README.md`](_templates/README.md)):

| Path                     | Use                                                           |
| ------------------------ | ------------------------------------------------------------- |
| `BRAND.md`               | Layout (1280 canvas, header, sidebar), colours, type, writing |
| `STANDARDS.md`           | Build and review checklist; cite its items in reviews         |
| `themes/sunculture.json` | Report theme (brand palette, Segoe UI)                        |
| `assets/`                | Logo, header image, sidebar icons                             |

## Scripts

`_scripts/` holds the reusable scripts for every step below: building a `.pbip` from a `.pbix`, the review (inventory, size, unused objects, standards check), the cleanup (`_Measures`, date hierarchies, pruning, compile check) and the layout (`layout.py` from a `layout.json`, `sidebar_nav.py` from a `nav.json`). Workflow, commands and set-up: [`_scripts/README.md`](_scripts/README.md).

## Building a dashboard

**From an existing .pbix** (the Credit History approach):

1. Put the original in `<country>/<domain>/<dashboard>_v1/` and leave it unchanged.
2. Open it in Desktop and use **File → Save as → Power BI project** into `<dashboard>_v2/` (if that fails: `_scripts/pbix_to_pbip.ps1`).
3. Review it against `STANDARDS.md` with `inventory.py`, `model_size.ps1`, `model_usage.py` and `model_checks.py` (broken fields, unused tables and columns, duplicate measures); write the findings in the README's "Review - <version>" section.
4. Make the changes in the project: model edits in `*.SemanticModel/definition/`, report edits in `*.Report/definition/`. Keep `lineageTag`s on existing objects, and check every `visual.json` for references before removing a field. Move every measure into a `_Measures` table, in display folders by subject (`STANDARDS.md`, Model; `move_measures.ps1`), and remove unused objects (`prune_model.ps1`). Check with `validate.ps1`.
5. Apply the `BRAND.md` page layout and theme with a `layout.json` and `layout.py`; for more than one page, add a `nav.json` and run `sidebar_nav.py`.
6. Close Desktop before editing files outside it (it saves over them), then reopen the `.pbip`, refresh and check every changed page.
7. Write `README.md` in the [format below](#dashboard-readme-format) and `CHANGELOG.md` (dated, one line per change). Add the dashboard to the [Dashboards](#dashboards) table.
8. Commit and raise a PR. Publish only after the review.

**New dashboard:** start a blank report in Desktop, save it as a project in `<country>/<domain>/v1_<yyyymmdd>/`, then follow steps 4–8. A `starter/` project with the theme, Date table and page layout is planned in `_templates/`.

## Dashboard README format

Every dashboard README follows the same order; [Credit History - Ug](ug/credit_history/v1_20261217/README.md) is the reference.

1. **Table of Contents** first.
2. **Overview**: one purpose line, then a key/value table (Project, Source, Owner, Audience, Data sources, Refresh, Workspace) and a link to `CHANGELOG.md`.
3. **Review**: one `## Review - <version>` per review, with Findings (numbered, Status **Done** / **Open** / **Decision**), Standards check (from `model_checks.py`), Model, Open Questions and To Do.
4. **Reference**: pages, definitions and other lookup material.
5. **Resources**: numbered links (old reviews, related dashboards, guides).

List tables get a `#` column. History goes in `CHANGELOG.md`, not the README.

## What goes in git

| Commit                                                                                                               | Ignored (root `.gitignore`)                                                      |
| -------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `*.pbip`, `*.Report/`, `*.SemanticModel/` (definitions, `StaticResources/`, `.platform`, `.pbi/editorSettings.json`) | `*.pbix`: data included, often over GitHub's 100 MB limit, binary diffs          |
| `README.md`, `CHANGELOG.md`, `review/`, `nav.json`, `layout.json`, `_scripts/`                                       | `_scripts/.lib/` (downloaded libraries)                                          |
|                                                                                                                      | `.pbi/cache.abf` (loaded data, contains customer PII), `.pbi/localSettings.json` |

Keep master copies of the `.pbix` originals in the team's shared storage. Credentials are never stored in a project, but tables made with _Enter data_ keep their rows in the TMDL, so check them for personal data before committing.
