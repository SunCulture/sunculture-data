# Credit History - Ke

## Table of Contents

- [Overview](#overview)
- [Review](#review)
  - [Review - v1_20261217](#review---v1_20261217)
    - [Findings](#findings)
    - [Standards check](#standards-check)
    - [Model](#model)
    - [Open Questions](#open-questions)
    - [To Do](#to-do)
- [Reference](#reference)
  - [Cohort rate measures](#cohort-rate-measures)
- [Resources](#resources)

## Overview

Monthly credit performance of the Kenya PAYG book: credit history, unit economics, MFR, outstanding receivables, receivables aging, wallet installment payments, amortisation, and the retention, attrition and reactivation rates of each cohort.

| | |
|---|---|
| Project | `Credit History - Ke.pbip` (report in PBIR, model in TMDL) |
| Source file | `Credit History -New (Ke).pbix` (same folder; kept locally, not committed) |
| Owner | BI team (TBC) |
| Audience | Credit, collections, finance |
| Data sources | Power BI dataflows in workspace `6b82f3d7…`: `vw_credit_schedule` (live, `9f956b30…`) plus a monthly snapshot (`c0688259…`), `installment_payments` (`ba27ca22…`), `installment_schedules` (`ac0db57c…`), `accounts_mv` (`e6f716db…`) |
| Refresh | TBC |
| Workspace | not published from this project |

Change history: [CHANGELOG.md](CHANGELOG.md).

# Review

Status values: **Done** (fixed in the `.pbip`, see CHANGELOG) · **Open** (not yet fixed) · **Decision** (needs an answer from the owner).

## Review - v1_20261217

Contributors: Rodgers · Reviewed: 2026-12-27 · Source: `Credit History -New (Ke).pbix`

Figures below are for Kenya, from the data in the `.pbix` (live copy of 17 December 2026, month-end copy of 30 November 2026). Table names are the source file's; see [Model](#model) for the new names.

### Findings

1. **Numbers on the pages**
	1. **Two copies added together**: `Credit History` holds a live copy and the previous month-end copy of every account-month. Only Monthly Credit History picked one. On Receivables Aging Monthly, Credit & Unit Economics, MFR Analysis and Outstanding Receivables nothing was picked, so amounts added both: November 2026 outstanding receivables showed 1,934.8M instead of 969.6M (live) or 965.3M (month-end), and expected amount 165.0M instead of 82.5M. Client counts and % measures barely move. Status: **Done** (one Snapshot at a time, default "Latest (Live)", on the 6 pages built on this table; Wallet Installment Payments runs on payments and needs none)
	2. **Amortization Schedule opened on a snapshot that no longer exists**: its saved "Snapshot date" was the refresh time of 3 December 2026, 13:41, which matches no rows after any later refresh, so the page should show nothing until the pick is cleared. Status: **Done** (pick removed; Snapshot slicer instead)
	3. **Clients counted before their first installment month**: months before the first installment have a `period` of 4,294,967,295 and similar (−1 and below, stored as unsigned numbers; 45,520 live rows, Kenya and Uganda). They pass the `period >= 0` test in the measures, so `#clients` is higher than intended in 118 of 119 months, by up to 1,413 accounts. `expected_amount` is not affected and `% Repaid` moves by less than 0.02 percentage points in the recent months checked. Status: **Decision** (Open Questions 1)

	   | Month | `#clients` shown | Without pre-installment months | Difference |
	   |---|---|---|---|
	   | Dec 2026 | 48,277 | 48,276 | 1 |
	   | Nov 2026 | 48,133 | 48,042 | 91 |
	   | Oct 2026 | 47,727 | 47,384 | 343 |
	   | Sep 2026 | 46,783 | 46,198 | 585 |
	   | Aug 2026 | 45,671 | 45,051 | 620 |
	   | Jul 2026 | 45,578 | 44,584 | 994 |
	   | Jun 2026 | 44,851 | 43,688 | 1,163 |

	4. **Effective credit period**: the same rows pushed `effective_credit_period` above 1,000 months in 10 months. Status: **Done** (those rows are left out of this measure)
	5. **Payments by month joined (MFR Analysis, Table 3)**: `actual_payment_allocated` summed an account's payments and installments over both copies before sharing them out. Status: **Done** (within one copy). The effect is small on the live copy (between −0.3% and +0.6% on the 4 cohorts tested) and larger on the month-end copy (−4.7% and −9.5% on the 2 tested).
	6. **Month-end copy has no exits**: `first_status_change` is only worked out for the live copy. With Snapshot = "Previous Month-End", clients exited is 0 and `effective_credit_period`, `repossession_rate` and `write_off_rate` are blank. Status: **Open**
	7. **Repeated account-months**: 452 extra rows in the live copy (the same account and month twice, e.g. account 56246 in November 2026). Status: **Open** (fix upstream)
	8. **Saved month picks**: Receivables Aging Monthly is saved on June 2025 to October 2026 and Credit & Unit Economics on January to November 2026, so newer months stay hidden until someone picks them. Status: **Decision** (Open Questions 2)

2. **Pages**: 14 (10 shown, 4 hidden), in 6 sizes from 1280 × 1076 to 1920 × 1080
	1. Monthly Credit History: 15 slicers, 1 table with over 50 value columns
	2. Receivables Aging Monthly: 12 slicers
	3. Amortization Schedule: 11 slicers
	4. MFR Analysis and Outstanding Receivables: 9 slicers each; MFR Analysis had "Month joined" twice
	5. Wallet Installment Payments and Credit & Unit Economics: 6 slicers each
	6. Seven retention, attrition and reactivation pages: 2 slicers each; the 60 and 90 day pages were hidden behind tab buttons

	Status: **Done** (all 14 at 1280 × 720 with the sidebar and header). The original filters stay on the pages, by request, in one or two rows; the Snapshot slicer takes the place of "Snapshot date", which stays in the filter pane. Retention, Attrition and Reactivation are one sidebar button each; the < 60 and < 90 day pages stay hidden and are reached by the buttons at the top right. Table text is 6 pt (theme: 8), close to how it looked on the old, larger pages.

3. **Tables**
	1. Count: 58 (6 data tables + 52 hidden auto date/time tables)
	2. Model size: 844.8 MB in memory (`.pbix` 353 MB on disk). Auto date/time tables: 18.3 MB.
	3. Largest: `Credit History` 295.7 MB (4.18M rows), `Installment Payments` 224.5 MB (2.04M rows), `Marts Account` 163.3 MB (176,547 rows, 141 columns, 7 used), `installment_schedules` 142.6 MB (2.49M rows, used for two lookups).
	4. Recommendations: turn auto date/time off (Status: **Done**). Load only the columns used (Status: **Open**, see To Do)

4. **Relationships**
	1. Count: 55 (4 between data tables, 51 to auto date/time tables)
	2. Issue: `calendar3[EndofMonth]` ↔ `Credit History[end_month]` was many-to-many and filtered both ways; no marked Date table
	3. Recommendation: one `Date` table, one-way, many-to-one. Status: **Done**

5. **Measures**
	1. Count: 76 (73 on `Credit History`, 2 on `Installment Payments`, 1 on `installment_schedules`)
	2. Unused: 12 (3 of them were only named in old bookmarks and empty filter cards). Status: **Done** (removed)
	3. Other: 14 had no format string and 6 divided with `/` (Status: **Done**); 61 had no description (Status: **Open**, 49 left)
	4. Recommendation: move all into `_Measures` with display folders. Status: **Done**

6. **Calculated columns**
	1. Count: 43 (27 on `Credit History`, 16 on `Installment Payments`)
	2. Unused: 6. Status: **Done** (removed)
	3. Five `LOOKUPVALUE` columns on `Installment Payments` repeated an existing relationship. Status: **Done** (now `RELATED`; same values on all 2.04M rows)
	4. Row-by-row logic in `month_installment_paid`, `first_status_change` and `actual_payment_allocated`, and month keys built with `FORMAT(date, "yyyymm")`. Recommendation: move upstream. Status: **Open**

7. **Data columns**
	1. Count: 252 imported, 194 unused, mostly in `Marts Account` (134 of 141)
	2. `Marts Account` loads personal data that no visual uses: phone numbers, next-of-kin and referral names and phones, ID number and photo, GPS, date of birth, credit score
	3. Recommendation: keep only the columns used. Status: **Open** (To Do 1)

8. **Report**
	1. Missing fields: 46 filter cards and sorts pointed at tables that are not in the model (`payg`, `payments`, `cum`, `calendar`, `CH2`). Status: **Done** (removed; none had a condition)
	2. Bookmarks: 11, for showing and hiding filter panes; 4 belonged to pages that no longer exist. Status: **Done** (removed)
	3. Country: a report-level filter keeps every page on `company_region` = kenya. The model also loads the Uganda rows (59K of 4.18M). Status: **Open** (low priority)
	4. Personal data on pages: the old Customer filter (`customer_names`) on Amortization Schedule is on the page, and its table lists accounts by customer. Status: **Decision** (Open Questions 4)

### Standards check

Against [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md), from `_scripts/model_checks.py`. v1 = the source `.pbix`; Now = the `.pbip`.

| # | Item | v1 | Now |
|---|---|---|---|
| 1 | Saved as `.pbip`, README next to it | Fail | Pass |
| 2 | All tables from dataflows | Pass | Pass |
| 3 | No hard-coded data | Fail (`analysis_type`) | Fail |
| 4 | Business logic upstream | Fail | Fail |
| 5 | Only needed columns; no unneeded personal data | Fail | Fail (To Do 1) |
| 6 | Auto date/time off | Fail | Pass |
| 7 | One marked Date table | Fail | Pass |
| 8 | One-way, many-to-one relationships | Fail | Pass |
| 9 | No row-by-row lookups in calculated columns | Fail (9 columns) | Fail (3 columns) |
| 10 | All measures in `_Measures` with display folders | Fail | Pass |
| 11 | Every measure has a description | Fail (61 without) | Fail (49 without) |
| 12 | Every measure has a format string | Fail (14 without) | Pass (all but `Last refreshed`, which is text) |
| 13 | No unused tables, measures or calculated columns | Fail | Pass |
| 14 | `DIVIDE()` for division | Fail (6 measures) | Pass |
| 15 | No `FORMAT(date, "yyyymm")` time logic | Fail (4 columns) | Fail |
| 16 | Technical columns hidden | Fail | Fail |
| 17 | RLS where the audience goes beyond the team | Not set | Not set (TBC) |
| 18 | Theme from `_templates` | Fail | Pass |
| 19 | Canvas 1280 × 720 | Fail | Pass (Wallet Installment Payments is 1280 × 1001 and scrolls, for its three tables) |
| 20 | Sidebar navigation, no navigation bookmarks | Fail | Pass |
| 21 | ≤ 6 slicers per page | Fail (5 pages over) | Fail (5 pages over; kept by request) |
| 22 | ≤ ~20 visuals per page | Fail (1 page) | Pass |
| 23 | "Last refreshed" on the first page | Pass | Pass (header, every page) |
| 24 | Charts and tables numbered per page | Fail | Pass |
| 25 | No visuals or filters on missing fields | Fail | Pass |

### Model

State after this review: 8 tables, 65 measures (all in `_Measures`), 37 calculated columns, 4 relationships, Import mode, auto date/time off. Compiled with 0 errors on a blank Desktop; opened and refreshed in Desktop on 27 December 2026.

| # | Table | Was | Grain | Notes |
|---|---|---|---|---|
| 1 | `credit_schedule` | `Credit History` | One row per account per month, in two copies | `source` = live or snapshot (previous month-end). Use one at a time (`snapshot_selection`). |
| 2 | `installment_payments` | `Installment Payments` | One row per installment payment | Account details come from `accounts_mv`. |
| 3 | `installment_schedules` | same | One row per expected installment | Used for the expected date and payment number only. |
| 4 | `accounts_mv` | `Marts Account` | One row per account | |
| 5 | `Date` | `calendar3` | One row per day | Marked date table; filters `credit_schedule[end_month]`. |
| 6 | `analysis_type` | same | Lookup | Calculated (`DATATABLE`). |
| 7 | `Last Refresh` | new | One row | Refresh time in EAT. |
| 8 | `_Measures` | new | None | Folders: Accounts, Aging, Collections, FPD, Portfolio at Risk, Receivables & Growth, Report Info, Transitions, Unit Economics. |

### Open Questions

1. **Client counts**: should `#clients`, `#loans_past_1st_payment` and the other `period`-based measures leave out months before the first installment (Findings 1.3)? The formulas suggest they were meant to. It would lower past client counts, e.g. June 2026 from 44,851 to 43,688.
2. **Saved months**: should the month picks roll forward on their own, e.g. always the last 12 months (Findings 1.8)?
3. **Filter rows**: are all the slicers used? Fewer would leave more room for the tables. To change them, edit [`layout.json`](layout.json) and rerun `_scripts/layout.py`.
4. **Customer names**: keep them on Amortization Schedule, or show account references only (`BRAND.md`)?
5. **Cohort rates**: should the < 60 and < 90 day retention and attrition measures also check where the account started the month (see [Cohort rate measures](#cohort-rate-measures))?
6. **Owner, refresh schedule and workspace** for the Overview table.

### To Do

Smaller model and faster refresh; all steps change this dashboard's own queries, not the shared dataflows.

1. **`accounts_mv`**: keep only the 7 columns used. Removes the unused personal data and most of the table's 163.3 MB.
2. **`installment_schedules`**: keep only `id`, `expectedDate` and `paymentSequence`.
3. **`credit_schedule`**: filter both copies to Kenya and drop the unused columns before the append.
4. **Check**: `_scripts/validate.ps1` and `model_usage.py`; refresh; compare size and `measure_check.ps1` results before and after.

# Reference

## Cohort rate measures

Display folder *Transitions*. Rows are the month joined, columns the months since each installment month. Scope: month-end copy, Kenya, from the first to the last installment month of the plan, leaving out installments due after the snapshot date. These pages always use the month-end copy, so they have no Snapshot slicer.

| # | Measure | Counts account-months where |
|---|---|---|
| 1 | `retention(<30)` | at most 30 days late at the start **and** the end of the month |
| 2 | `retention(<60)`, `retention(<90)` | at most 60 / 90 days late at the end of the month |
| 3 | `attrition(<30)` | at most 30 days late at the start, 31–60 at the end, from the second installment month |
| 4 | `attrition(<60)`, `attrition(<90)` | 61–90 / 91–120 days late at the end of the month |
| 5 | `reactivation(<30)` | more than 30 days late at the start, at most 30 at the end, from the third installment month |
| 6 | `transition_base_rows` | all account-months in scope (denominator) |

Each rate is its count divided by `transition_base_rows`. The < 60 and < 90 measures do not check the start of the month, as in PAYG Overview, where they come from.

# Resources

1. [CHANGELOG.md](CHANGELOG.md): changes per version
2. [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md): review checklist
3. [`_templates/BRAND.md`](../../../_templates/BRAND.md): layout, colours, sidebar
4. [`layout.json`](layout.json) and [`nav.json`](nav.json): page layout and sidebar; apply with `_scripts/layout.py` and `_scripts/sidebar_nav.py`
5. [`_scripts/README.md`](../../../_scripts/README.md): the scripts used for this review
6. Ug equivalent: [`ug/credit_history/v1_20261217`](../../../ug/credit_history/v1_20261217/README.md)
