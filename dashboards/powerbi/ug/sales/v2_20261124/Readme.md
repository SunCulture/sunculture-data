# Sales Dashboard - Ug

## Table of Contents

- [Overview](#overview)
- [Review](#review)
  - [Review - v2_20261124](#review---v2_20261124)
    - [Findings](#findings)
    - [Standards check](#standards-check)
    - [Model](#model)
    - [Open Questions](#open-questions)
- [Reference](#reference)
  - [Pages](#pages)
  - [Layout](#layout)
  - [Daily Sales Tracker](#daily-sales-tracker)
- [Resources](#resources)

## Overview

Uganda sales, leads, agents and refunds.

| | |
|---|---|
| Status | In build. Not published yet |
| Project | `Sales Dashboard - Ug(v2).pbip` (report in PBIR, model in TMDL) |
| Source file | `Sales Dashboard - Ug.pbix` (same folder; kept locally, not committed). The earlier version and its review are in [`../v1_20261021/`](../v1_20261021/) |
| Owner | BI team (TBC) |
| Audience | Uganda sales (TBC) |
| Data sources | Power BI dataflows (`accounts_mv`, `leads_tunda`, `vw_employees`, `refunds`, `refund_categories`, targets `Sheet1`) |
| Refresh | TBC |
| Workspace | not published |

Change history: [CHANGELOG.md](CHANGELOG.md).

# Review

Status values: **Done** (fixed in the `.pbip`, see CHANGELOG) · **Open** (not yet fixed) · **Decision** (needs an answer from the owner).

## Review - v2_20261124

Contributors: Rodgers · Reviewed: 2026-11-24 (build), Standards check rerun 2026-12-22 · Source: `Sales Dashboard - Ug.pbix` (review of the earlier version: [`../v1_20261021/review/`](../v1_20261021/review/2026-10-21_sales-dashboard-ug_review.md))

### Findings

1. **Pages**: 11, none hidden. Template layout applied: sidebar, header, ≤ 6-slicer filter row, theme (Status: **Done**, see CHANGELOG). Every page is 1280 wide, but 9 are taller than 720 and scroll (up to 2,074 px on Sales Details, which has 22 visuals). Status: **Open**
2. **Daily Sales Tracker targets**: `Targets` has STL targets only up to Mar 2026, so the target, expected and % columns are empty for later months. Five target names do not match an STL (Aryatuha Edicate, Herbert Kamyuka, Ivan Wokadyembe, Michael Asaba, Annorite Eyotaru). Only 15 STLs have a `Region`; the tracker spreadsheet uses a different STL ↔ region list (incl. Westnile). Needed: one maintained period / region / STL / target table in the dataflow. Status: **Decision**
3. **Daily Sales Tracker measures** (code review, 2026-12-22): these may show misleading values and need checking:
	1. `Weekly Run Rate` is month target − MTD sales, i.e. what is still needed for the month, not a weekly rate. Rename it or divide by the weeks left.
	2. `Var QTD` compares QTD sales with the full quarter target, while `Var MTD` compares with the expected sales to date, so an STL on pace can look far behind on QTD. `Expected Sales QTD` already exists for a like-for-like variance.
	3. An STL with a target but no sales this month has a blank `MTD Sales`, so the % columns and their colours are blank instead of 0% in red; the teams furthest behind may not stand out.
	4. Targets match `SupervisorsNew[STL]` to `Targets[employee name]` on the raw name, while `STL Team` / `TSA Team` compare trimmed upper-case names; a name that differs only by a space would get its group but no target.
	5. `STL Team` / `TSA Team` take the department with `MAXX` over all records with that name, so a person with two department records (a transfer, or two people with the same name) may land in the wrong tracker table. Looking up by employee ID would be safer.

	Status: **Open**
4. **Four date tables** (`calendar`, `calendar2`, `calendarNEW`, `Calendar L&S`). `STANDARDS.md` asks for one. They filter different fact columns, so merging them changes what some visuals show; it needs a page-by-page check. Status: **Open**
5. **Bidirectional and many-to-many relationships**: `accounts` ↔ `calendar`, `leads_validation` ↔ `accounts` (many-to-many on ID number), `refunds` ↔ `accounts`, `calendar` ↔ `Targets`. Status: **Open**
6. **Personal data**: the iPos and leads detail tables show customer names, phone numbers and ID numbers; `BRAND.md` asks for account references only. The model also loads `accounts[identification_number]`, `leads_validation[idNumber]`, referral names and phone numbers. Status: **Decision**
7. **Measures**: 88 measures spread over `Calculations`, `accounts`, `leads_validation`, `SupervisorsNew` and `Month on Month Leads + Sales`; none has a description, 17 have no format string, 3 divide with `/`. `STANDARDS.md` asks for one `_Measures` table with display folders. Status: **Open**
8. **Titles**: "Chart N:" prefixes removed; tables are numbered. Some still use the old wording ("# Sales by product") rather than `BRAND.md` sentence-case titles. Status: **Open**

### Standards check

Against [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md), from `_scripts/model_checks.py` on 2026-12-22 (working copy, including uncommitted changes).

| # | Item | Result |
|---|---|---|
| 1 | All tables from dataflows | Pass |
| 2 | No hard-coded data | Pass |
| 3 | Business logic upstream | Fail (`accounts`, `SupervisorsNew`, `leads_validation`, `refunds`, `refund_categories`) |
| 4 | Only needed columns; no unneeded personal data | Fail (41 unused; Findings 6) |
| 5 | Auto date/time off | Pass |
| 6 | One marked Date table | Fail (Findings 4) |
| 7 | Single-direction, many-to-one relationships | Fail (Findings 5) |
| 8 | No row-by-row lookups in calculated columns | Fail (`SupervisorsNew[STL Team]`, `[TSA Team]`, `refunds[Refund category]`) |
| 9 | All measures in `_Measures`, with display folders | Fail (Findings 7) |
| 10 | Every measure has a description | Fail (88 of 88 without) |
| 11 | Every measure has a format string | Fail (17 without) |
| 12 | No unused tables, measures or calculated columns | Fail (2 calculated columns) |
| 13 | `DIVIDE()` for division | Fail (3 measures) |
| 14 | No `FORMAT(date, "yyyymm")` time logic | Pass |
| 15 | No `.[Date]` auto-date references in DAX | Pass |
| 16 | Technical columns hidden | Fail |
| 17 | RLS where the audience goes beyond the team | Not set |
| 18 | Theme from `_templates` | Pass |
| 19 | Canvas 1280 × 720 | Fail (9 pages taller; Findings 1) |
| 20 | Sidebar navigation, no navigation bookmarks | Pass |
| 21 | ≤ 6 slicers per page | Pass |
| 22 | ≤ ~20 visuals per page | Fail (Sales Details, 22) |
| 23 | "Last refreshed" card | Pass |
| 24 | Titles: tables numbered, charts not | Pass |
| 25 | No dual-axis charts | Pass |
| 26 | No images from external URLs | Pass |
| 27 | No unused custom visuals | Fail (*Text Filter* registered) |
| 28 | No visuals or filters on missing fields | Pass |

### Model

Import mode, TMDL. 13 tables, 88 measures, 34 calculated columns, 13 relationships. Auto date/time is off.

| # | Table | Type | Source | Notes |
|---|---|---|---|---|
| 1 | `accounts` | Fact | dataflow `accounts_mv` | Uganda only, de-duplicated on `account_id`, excludes *Insurance UG*, *TSR Uganda*, *UG AfterSales*, *UG Extra Items*. 30 source columns loaded (query ends with *Kept used columns*), plus 6 calculated columns. |
| 2 | `leads_validation` | Fact | dataflow `leads_tunda` | `companyRegionId = 3`. |
| 3 | `refunds` | Fact | dataflow `accounts_mv` | Uganda accounts with a refund date and no sale date. `Refund Year` / `Refund Month` replace the auto date hierarchy. |
| 4 | `vw_refunds` | Lookup | dataflow `refunds` | 3 columns; joins to `refunds[account_id]`. |
| 5 | `refund_categories` | Lookup | dataflow `refund_categories` | Used by DAX only. |
| 6 | `SupervisorsNew` | Dimension | dataflow `vw_employees` | Agent, supervisor, department; slicer source on most pages. |
| 7 | `Targets` | Targets | dataflow, entity `Sheet1` | `period`, `target`. Relationships to `calendar` and `calendar2` are inactive; measures activate them. |
| 8 | `Calculations` | Measures | — | 69 measures. |
| 9 | `Month on Month Leads + Sales` | Calculated table | DAX | Leads and sales by `Year Month Sort`. |
| 10 | `calendar`, `calendar2`, `calendarNEW`, `Calendar L&S` | Date | DAX | Four date tables, each serving different pages (below). |

| # | Date table | Joined to | Used for |
|---|---|---|---|
| 1 | `calendar` | `accounts[date]` (both directions); `Targets[period]` via `MonthYear` (inactive) | Sales Overview, Sales Details, iPos Sales |
| 2 | `calendar2` | `accounts[sale_date]`; `Targets[period]` (inactive) | Year / Quarter / Month / Day slicers and matrix rows. `MonthNo`, `Month`, `Quarter`, `Day` replace the auto date hierarchy. |
| 3 | `calendarNEW` | `leads_validation[createdAt]` | Leads pages. `Month` sorts by `MonthNo`. |
| 4 | `Calendar L&S` | `accounts[sale_date]`, `leads_validation[createdAt]` | Weekly tracker, agents pages; `Year Month Sort` links to `Month on Month Leads + Sales`. |

### Open Questions

1. **Targets table**: who maintains the period / region / STL / target list, and can it move into the dataflow (Findings 2)?
2. **Daily Sales Tracker definitions**: confirm what `Weekly Run Rate` and `Var QTD` should show (Findings 3).
3. **Personal data**: keep names, phone and ID numbers on the iPos and leads pages, or show account references only (Findings 6)?
4. **LGAs & Super Agents**: keep, redo or delete (stakeholder decision)?
5. **Owner, refresh schedule and workspace** for the Overview table.

# Reference

## Pages

| # | Section | Page | Main tables |
|---|---|---|---|
| 1 | — | Sales Overview | `accounts`, `Calculations`, `calendar`, `calendar2` |
| 2 | Sales | Sales Details | `accounts`, `Calculations`, `calendar`, `calendar2` |
| 3 | Sales | Monthly Sales | `accounts`, `Calculations`, `calendar2` |
| 4 | Sales | Weekly Tracker | `accounts`, `leads_validation`, `Calendar L&S` |
| 5 | Sales | Daily Sales Tracker | `accounts`, `SupervisorsNew`, `Targets`, `calendar2` (measures in `Calculations`, folder *Daily Tracker*) |
| 6 | Agents | Selling vs Working | `accounts`, `leads_validation`, `Calendar L&S`, `Month on Month Leads + Sales` |
| 7 | Agents | LGAs & Super Agents | `accounts`, `SupervisorsNew`, `Calendar L&S` |
| 8 | Leads | Leads Analysis | `leads_validation`, `calendarNEW` |
| 9 | iPos | iPos Sales | `accounts`, `leads_validation`, `calendar` |
| 10 | iPos | iPos Leads | `leads_validation`, `calendarNEW` |
| 11 | Refunds | Refunds | `refunds` |

## Layout

Every page is 1280 wide (taller pages scroll) with the template layout: the navigation sidebar on the left (drawn by `_scripts/sidebar_nav.py` from [`nav.json`](nav.json); update it and rerun the tool after adding, removing or renaming a page), a header with the title, `Uganda · <section> · <page>` and *Data as of* (`Calculations[Data Refreshed]`, from `accounts[Refresh_Time]`, EAT), then one row of at most 6 slicers. Other filters are page filters in the filter pane. Pages that had a clear-slicers button keep one in the header. Fonts and colours come from the theme (`_templates/themes/sunculture.json`); chart series colours are kept. Custom visuals: *Text Filter* (2 visuals).

## Daily Sales Tracker

Region → STL, as of yesterday (`[DT As Of]` = TODAY − 1), working days Monday–Saturday.

| # | Measure | Definition |
|---|---|---|
| 1 | `MTD Sales`, `MTD Cash Sales`, `MTD PayG Sales` | `[Unit sales]` from the 1st of the month to yesterday (cash / PayG by `accounts[sc_account_type]`) |
| 2 | `Same Period Last Month`, `Growth vs Last Month` | The same day range one month earlier; growth = (MTD − last month) ÷ last month, shown ▲ / ▼ |
| 3 | `STL Month Target`, `STL Quarter Target` | `Targets[target]` for the month (`period` = "Nov-2026") or the quarter's three months, matched to `SupervisorsNew[STL]` on `Targets[employee name]` |
| 4 | `Expected Sales MTD` / `QTD` | Target × working days elapsed ÷ working days in the month / quarter |
| 5 | `Var MTD`, `Var QTD` | MTD − expected MTD; QTD − quarter target |
| 6 | `Weekly Run Rate` | Month target − MTD sales (still needed this month) |
| 7 | `% of Expected MTD`, `% of Month Target`, `% of Quarter Target` | Coloured ≥ 100% green, 80–99% yellow, < 80% red |

`SupervisorsNew[Tracker Region]` shows "No region" where `Region` is blank. The page has four tables (Table 1–4), each with month-to-date and quarter columns side by side: **Field Sales STLs** (`SupervisorsNew[STL Team]` = UG Field Sales), **SCAs** (`STL Team` = SSC) and **TSAs** (rows `SupervisorsNew[TSA field agents]`, `TSA Team` = UG Telesales). `STL Team` and `TSA Team` are the department on that person's own employee record, looked up by name in calculated columns; they belong upstream in the dataflow. `SupervisorsNew[Tracker Group]` (Field Sales STLs / SCAs / TSAs) combines them; every table filters on it, and Table 4 shows one row per group plus the grand total. Targets: STL/SCA names for the Field Sales and SCA groups, TSA names for the TSA group, added together.

# Resources

1. [CHANGELOG.md](CHANGELOG.md): changes per version
2. Review of the earlier version: [`../v1_20261021/review/2026-10-21_sales-dashboard-ug_review.md`](../v1_20261021/review/2026-10-21_sales-dashboard-ug_review.md)
3. [`nav.json`](nav.json): the sidebar; apply with `_scripts/sidebar_nav.py`
4. [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md): review checklist
5. [`_templates/BRAND.md`](../../../_templates/BRAND.md): layout, colours, sidebar
6. [`_scripts/README.md`](../../../_scripts/README.md): review, clean-up, layout and check scripts
