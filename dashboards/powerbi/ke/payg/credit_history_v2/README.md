# Credit History – Ke

## Table of Contents

- [Overview](#overview)
- [Review](#review)
  - [Review - v2 (2026-10-29)](#review---v2-2026-10-29)
    - [Findings](#findings)
    - [Standards check](#standards-check)
    - [Model](#model)
    - [Open Questions](#open-questions)
- [Reference](#reference)
  - [Pages](#pages)
  - [Transition measures](#transition-measures)
- [Resources](#resources)

## Overview

Monthly credit performance of the Kenya PAYG book: credit history, receivables aging, amortisation, wallet installment payments, unit economics, MFR, outstanding receivables, and month-on-month **retention, attrition and reactivation** of accounts by cohort.

| | |
|---|---|
| Project | `Credit History - Ke.pbip` (report in PBIR, model in TMDL) |
| Built from | `../credit_history_v1/Credit History -New (Ke).pbix`, plus 7 pages from `../payg_v1/PAYG Overview.pbix` |
| Owner | BI team (TBC) |
| Audience | Credit, collections, finance |
| Data sources | Power BI dataflows in workspace `6b82f3d7…`: `vw_credit_schedule` (live) and `credit_schedule` (monthly snapshot), `installment_payments`, `installment_schedules`, `accounts_mv` |
| Refresh | TBC |
| Workspace | not published |

Change history: [CHANGELOG.md](CHANGELOG.md).

# Review

Status values: **Done** (fixed in the `.pbip`, see CHANGELOG) · **Open** (not yet fixed) · **Decision** (needs an answer from the owner).

## Review - v2 (2026-10-29)

Contributors: Rodgers · Reviewed: 2026-10-29 (build), Standards check rerun 2026-12-22 · Source: `Credit History -New (Ke).pbix` + 7 pages from PAYG Overview

### Findings

1. **Pages**: 14, none hidden. The 7 credit pages are as in the original file; the 7 retention, attrition and reactivation pages came from PAYG Overview and were restyled to `BRAND.md` (Status: **Done**, see CHANGELOG). The credit pages are still 1460–1920 px wide with up to 15 slicers per page, and have no sidebar (Status: **Open**; the Ug version shows the target layout).
2. **Broken fields on the original credit pages**: visuals on *Monthly Credit History*, *Receivables Aging Monthly*, *Amortization Schedule*, *Wallet Installment Payments*, *Credit & Unit Economics* and their bookmarks reference tables that are not in the model (`payg`, `cum`, `payments`, `calendar`, `schedule[amount_due]`; 67 references at build, 5 still flagged by `model_checks.py`). They were already broken in the source file. Status: **Open**
3. **Snapshot `period` values**: pre-installment months are stored as 4,294,967,295 in the snapshot (−1 as an unsigned number); the live copy has negative values. The transition measures exclude them. Status: **Open** (fix upstream)
4. **Auto date/time is on**: 52 hidden date tables and 32 date-hierarchy references in the report. `STANDARDS.md` asks for it off with one Date table. Status: **Open**
5. **Transition definitions**: the measures use PAYG Overview's definitions unchanged. Overview only split the start of the month into "at most 30 days late" and "more than 30", so the <60 and <90 measures do not check where the account started. The <30 measures agree with Overview; the <60/<90 ones differ, possibly because the warehouse's `days_late` and Overview's DAX lateness differ at the 60/90/120-day lines (see [Transition measures](#transition-measures)). Status: **Decision**
6. **Model clean-up not yet done**: measures sit on `schedule`, `CH` and `installment_schedules` (not `_Measures`); 50 unused tables (mostly auto-date), 9 unused measures, 15 unused calculated columns and 196 unused data columns, including personal data in `accounts_mv`. Status: **Open** (the Ug version shows the clean-up steps)

### Standards check

Against [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md), from `_scripts/model_checks.py` on 2026-12-22.

| # | Item | Result |
|---|---|---|
| 1 | All tables from dataflows | Pass |
| 2 | No hard-coded data | Fail (`analysis_type`) |
| 3 | Business logic upstream | Fail (`schedule`, `CH`: filters and joins in Power Query) |
| 4 | Only needed columns; no unneeded personal data | Fail (196 unused; personal data in `accounts_mv`, `schedule[customer_names]`) |
| 5 | Auto date/time off | Fail (52 tables) |
| 6 | One marked Date table | Fail |
| 7 | Single-direction, many-to-one relationships | Fail (`calendar3[EndofMonth]` ↔ `schedule[end_month]`, many-to-many, both directions) |
| 8 | No row-by-row lookups in calculated columns | Fail (8 columns on `schedule`, `CH2`) |
| 9 | All measures in `_Measures`, with display folders | Fail (76 on `schedule`, `CH`, `installment_schedules`) |
| 10 | Every measure has a description | Fail (61 of 76 without) |
| 11 | Every measure has a format string | Fail (14 without) |
| 12 | No unused tables, measures or calculated columns | Fail |
| 13 | `DIVIDE()` for division | Fail (6 measures) |
| 14 | No `FORMAT(date, "yyyymm")` time logic | Fail (4 columns) |
| 15 | No `.[Date]` auto-date references in DAX | Pass |
| 16 | Technical columns hidden | Fail |
| 17 | RLS where the audience goes beyond the team | Not set |
| 18 | Theme from `_templates` | Fail |
| 19 | Canvas 1280 × 720 | Fail (7 pages 1280 × 1076, 7 larger) |
| 20 | Sidebar navigation, no navigation bookmarks | Fail (11 bookmarks, 24 page buttons) |
| 21 | ≤ 6 slicers per page | Fail (5 pages, up to 15) |
| 22 | ≤ ~20 visuals per page | Fail (Monthly Credit History, 24) |
| 23 | "Last refreshed" card | Pass |
| 24 | Titles: tables numbered, charts not | Fail |
| 25 | No dual-axis charts | Pass |
| 26 | No images from external URLs | Pass |
| 27 | No unused custom visuals | Pass |
| 28 | No visuals or filters on missing fields | Fail (5 refs; Findings 2) |

### Model

59 tables (52 of them auto date/time tables), 76 measures, 42 calculated columns, 56 relationships, Import mode.

| # | Table | Grain | Notes |
|---|---|---|---|
| 1 | `schedule` | One row per account per month, in two copies: `source = "live"` and `source = "snapshot"` (previous month-end) | Main fact table. Aging at the start and end of each month (`days_late_previous_month`, `days_late`, `aging_previous_index`, `aging_current_index`), `transition_type`, payments and balances come from the warehouse. Holds Kenya, Uganda and Côte d'Ivoire rows. |
| 2 | `CH`, `CH2` | One row per installment payment | Payment allocation (advance / current / arrears). `CH2` is a calculated copy. |
| 3 | `installment_schedules` | One row per expected installment | |
| 4 | `accounts_mv` | One row per account | |
| 5 | `calendar3`, `analysis_type` | Lookups | Calculated. |

### Open Questions

1. **Corrected <60/<90 definitions**: should the <60 and <90 retention and attrition measures compare start and end aging bands (Findings 5)? Needs the metric owner.
2. **Clean-up and layout**: apply the same clean-up and layout as Credit History - Ug (Findings 1, 4, 6)?
3. **Owner, refresh schedule and workspace** for the Overview table.

# Reference

## Pages

| # | Pages | Purpose |
|---|---|---|
| 1 | Monthly Credit History, Receivables Aging Monthly, Amortization Schedule, Wallet Installment Payments, Credit & Unit Economics, MFR Analysis, Outstanding Receivables | Credit history pages, as in the original file |
| 2 | Retention Rates, 60 Retention Rates, 90 Retention Rates, Attrition Rates, 60 Attrition Rates, 90 Attrition Rates, Reactivation Rates | Share of accounts in each cohort (installment month, rows) that stay current, roll into later aging bands, or recover, by months since each installment month (columns). Each page has a rate matrix and a count matrix; tab buttons switch between the 30/60/90-day versions. |

## Transition measures

Display folder *Transitions* on `schedule`.

| # | Measure | Counts account-months where |
|---|---|---|
| 1 | `retention(<30)` | at most 30 days late at the start **and** the end of the month |
| 2 | `retention(<60)` / `retention(<90)` | at most 60 / 90 days late at the end of the month |
| 3 | `attrition(<30)` | at most 30 days late at the start, 31–60 at the end, from the second installment month |
| 4 | `attrition(<60)` / `attrition(<90)` | 61–90 / 91–120 days late at the end of the month |
| 5 | `reactivation(<30)` | more than 30 days late at the start, at most 30 at the end, from the third installment month |
| 6 | `transition_base_rows` | all account-months in scope (denominator) |

Each `%…_rate` measure is its count divided by `transition_base_rows`. Scope: **snapshot copy, Kenya, `period >= 0`, months up to the plan's last installment** (`is_within_plan`). Months since each installment month come from the column `months_from_installment_to_current`.

**Agreement with PAYG Overview** (2,973 cohort × month cells, months 1 and later; Overview data mid-October, Credit History snapshot 30 September):

| # | Measures | Cells within 1 percentage point | Weighted rate, Overview vs Credit History |
|---|---|---|---|
| 1 | retention(<30), attrition(<30), reactivation(<30) | 97–99% | 65.7% vs 65.8%, 3.6% vs 3.6%, 1.7% vs 1.6% |
| 2 | retention(<60/<90), attrition(<60/<90) | 22–64% (90–97% within 5 pp) | e.g. retention(<90) 73.7% vs 76.2% |

Row counts agree to within 0.1%.

# Resources

1. [CHANGELOG.md](CHANGELOG.md): changes per version
2. [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md): review checklist
3. [`_templates/BRAND.md`](../../../_templates/BRAND.md): layout, colours, sidebar
4. [`_scripts/README.md`](../../../_scripts/README.md): review, clean-up, layout and check scripts
5. PAYG review (source of the transition pages): [`../payg_v1/review/2026-10-21_payg-dashboards-ke_review.md`](../payg_v1/review/2026-10-21_payg-dashboards-ke_review.md)
6. Ug equivalent (cleaned and laid out): [`ug/credit_history/v1_20261217`](../../../ug/credit_history/v1_20261217/README.md)
