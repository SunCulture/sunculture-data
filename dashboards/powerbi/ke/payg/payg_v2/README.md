# PAYG Dashboard – Ke (consolidated prototype)

## Table of Contents

- [Overview](#overview)
- [Review](#review)
  - [Review - v2 (2026-10-22)](#review---v2-2026-10-22)
    - [Findings](#findings)
    - [Standards check](#standards-check)
    - [Model](#model)
    - [Open Questions](#open-questions)
    - [To Do](#to-do)
- [Reference](#reference)
  - [Pages](#pages)
  - [Two definitions, both kept and labelled](#two-definitions-both-kept-and-labelled)
  - [Power Query load order](#power-query-load-order)
- [Resources](#resources)

## Overview

One Power BI project that merges **PAYG Analysis** and **PAYG Overview** (Kenya). The calculation logic is copied unchanged from the two original files. It follows the plan in the [PAYG review](../payg_v1/review/2026-10-21_payg-dashboards-ke_review.md) (items 6, 7, 12 and part of 3.1).

| | |
|---|---|
| Status | Prototype, built 2026-10-21. Not refreshed or published yet; see [To Do](#to-do) |
| Project | `PAYG Dashboard - Ke.pbip` (report in PBIR, model in TMDL) |
| Built from | `../payg_v1/PAYG Analysis.pbix` and `../payg_v1/PAYG Overview.pbix` |
| Owner | BI team (TBC) |
| Audience | Credit, collections, sales management |
| Data sources | Power BI dataflows in workspace `6b82f3d7…`: `accounts_mv`, `installment_payments`, `installment_schedules`, `account_status_change`, `ptps`, `jsf_mv`, `fma_repo`, `account_devices`, `vw_payplan_changes` |
| Refresh | TBC (the two originals refresh separately today) |
| Workspace | not published |

Change history: [CHANGELOG.md](CHANGELOG.md).

# Review

Status values: **Done** (fixed in the `.pbip`, see CHANGELOG) · **Open** (not yet fixed) · **Decision** (needs an answer from the owner).

## Review - v2 (2026-10-22)

Contributors: Rodgers · Reviewed: 2026-10-21/22 (build), Standards check rerun 2026-12-22 · Source: PAYG Analysis + PAYG Overview (see [`../payg_v1/review/`](../payg_v1/review/2026-10-21_payg-dashboards-ke_review.md) for the review of the originals)

### Findings

1. **Pages**: 13 (11 snapshot, 2 vintage), none hidden. PTP and CRB Report were not carried over; 7 Vintage pages were removed by the team; the 3 FPD pages were merged into one (Status: **Done**, see CHANGELOG). Pages are 1280 wide but 720–2,392 tall, and there is no sidebar yet (Status: **Open**).
2. **Two metric definitions**: PAR30, arrears and FPD are calculated differently in the two originals. Both versions are kept and labelled "(snapshot)" / "(vintage)" until the metric owner picks one (see [Reference](#two-definitions-both-kept-and-labelled)). Status: **Decision**
3. **Logic still in DAX**: `Vintage_data` and `Schedules` compute row by row (102 calculated columns in the model), so refresh may stay slow. Next step: move them into pipeline tables (review item 13). Status: **Open**
4. **Relationships unchanged**, including the bidirectional ones on the snapshot side (`clients_snapshot` ↔ `calendar_snapshot`, `aging_dimensions`, `ptps`, and the 1:1 status tables). Status: **Open**
5. **Personal data**: no RLS yet, and the client-detail pages still show personal data (next of kin, customer names, phone numbers in `clients_snapshot`). Status: **Decision**
6. **Visual titles and chart choices are unchanged**: untitled visuals show Power BI's automatic titles; pie/donut and combo charts are as in the originals (1 dual-axis combo chart). Status: **Open**
7. **Model size**: optimisation pass done (80 measures, 147 calculated columns, 497 data columns and 6 tables removed; auto date/time off). `model_checks.py` still finds 4 unused tables and 49 unused data columns. Status: **Done** (first pass) / **Open** (remainder)

### Standards check

Against [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md), from `_scripts/model_checks.py` on 2026-12-22.

| # | Item | Result |
|---|---|---|
| 1 | All tables from dataflows | Fail (`Calendar`, `Calendar_paid_date` are a pasted Power Query template) |
| 2 | No hard-coded data | Fail (`aging_dimensions`) |
| 3 | Business logic upstream | Fail (12 tables filter or join in Power Query) |
| 4 | Only needed columns; no unneeded personal data | Fail (49 unused; personal data in `clients_snapshot`) |
| 5 | Auto date/time off | Pass |
| 6 | One marked Date table | Fail |
| 7 | Single-direction, many-to-one relationships | Fail (Findings 4) |
| 8 | No row-by-row lookups in calculated columns | Fail (`clients_snapshot`, `PAYG_clients`) |
| 9 | All measures in `_Measures`, with display folders | Fail (34 on `basic_measures`, `clients_snapshot`, `Vintage_data`) |
| 10 | Every measure has a description | Fail (22 of 34 without) |
| 11 | Every measure has a format string | Fail (5 without) |
| 12 | No unused tables, measures or calculated columns | Fail (4 tables) |
| 13 | `DIVIDE()` for division | Fail (10+ measures) |
| 14 | No `FORMAT(date, "yyyymm")` time logic | Fail (3 columns) |
| 15 | No `.[Date]` auto-date references in DAX | Pass |
| 16 | Technical columns hidden | Fail |
| 17 | RLS where the audience goes beyond the team | Not set (Findings 5) |
| 18 | Theme from `_templates` | Pass |
| 19 | Canvas 1280 × 720 | Fail (9 pages taller) |
| 20 | Sidebar navigation, no navigation bookmarks | Fail (no sidebar; 0 bookmarks) |
| 21 | ≤ 6 slicers per page | Pass |
| 22 | ≤ ~20 visuals per page | Fail (FPD, 22) |
| 23 | "Last refreshed" card | Pass |
| 24 | Titles: tables numbered, charts not | Fail (Findings 6) |
| 25 | No dual-axis charts | Fail (1 combo chart) |
| 26 | No images from external URLs | Pass |
| 27 | No unused custom visuals | Pass |
| 28 | No visuals or filters on missing fields | Pass |

### Model

One semantic model (`PAYG Dashboard - Ke.SemanticModel`, Import mode, TMDL) holding **two independent groups of tables**. The groups share no tables and no relationships, so a filter on one side never reaches the other. That is how the two original reports behaved, and it is why both metric definitions can coexist.

26 tables, 34 measures, 102 calculated columns, 25 relationships, no auto-date tables. Row counts will be added after the next refresh.

| # | | Snapshot side | Vintage side |
|---|---|---|---|
| 1 | Question it answers | Where does the book stand today? | How do cohorts behave month by month? |
| 2 | Main table | `clients_snapshot` (one row per account) | `Vintage_data` (one row per account per month-end) |
| 3 | Pages | Overview … Turaco Clients (11) | Churn Rates, Add-ons comparison (2) |
| 4 | Measures | 24 (`clients_snapshot`, `basic_measures`) | 10 (`Vintage_data`) |

**Snapshot side**

```mermaid
flowchart LR
    ptps -->|accountId| CS[clients_snapshot]
    jsf_mv -->|account_id| CS
    CS -->|date| CAL[calendar_snapshot]
    CS -->|aging_30_days_index| AG[aging_dimensions]
    CS -->|customer_id| RM[collections_rm]
    CS ---|1:1| ASC[account_status_change]
    CS ---|1:1| WOD[Write off date]
    CS ---|1:1| FMA[fma_repo]
```

| # | Table | Type | Source | Grain | Notes |
|---|---|---|---|---|---|
| 1 | `clients_snapshot` | Fact | dataflow `accounts_mv` | One row per Kenya PAYG account | Filtered to PAYG + Kenya and de-duplicated on `account_id` in Power Query. 52 calculated columns (balance, arrears2, aging buckets, FPD flag, status_change…). Was `payg_clients` in PAYG Analysis. |
| 2 | `calendar_snapshot` | Date | DAX `CALENDAR` | One row per day, first payment date → today | Not marked as a date table. Was `calendar`. |
| 3 | `aging_dimensions` | Lookup | DAX `DATATABLE` | 9 aging buckets | Sort order for aging visuals. |
| 4 | `collections_rm` | Lookup | DAX `SUMMARIZE` over `clients_snapshot` | One row per customer | Assigns a relationship manager and station by region and `MOD(customer_id)`; staff names are typed into the DAX (review item 14). |
| 5 | `basic_measures` | Measures | DAX `{BLANK()}` | — | Holds 14 measures (FPD, client counts, balance). |
| 6 | `ptps` | Fact | dataflow `ptps` | One row per promise-to-pay | Used by *PTP Details* and the latest-PTP columns on `clients_snapshot`. All countries; filtered through the relationship. |
| 7 | `account_status_change` | Lookup | dataflow `account_status_change` | One row per account | Used by `clients_snapshot[status_change]`. |
| 8 | `Write off date` | Lookup | dataflow `account_status_change`, write-offs only | One row per written-off account | Feeds `clients_snapshot[write_off_date]`. |
| 9 | `fma_repo` | Lookup | dataflow `fma_repo`, open repossession tasks | One row per account | Feeds `Hybrid Type`. |
| 10 | `jsf_mv` | Lookup | dataflow `jsf_mv`, trimmed to 4 columns | One row per job sheet | Feeds `Engineer Name`. |

**Vintage side**

```mermaid
flowchart LR
    CH -->|instalmentScheduleId| S[Schedules]
    CH -->|paidDate| CPD[Calendar_paid_date]
    CH -->|accountId| SC[status_change]
    CH -->|accountId| REP[Repossessions]
    S -->|accountId| PC[PAYG_clients]
    S -->|accountId| PC2[PAYG_clients2]
    S -->|date_expected| CAL[Calendar]
    VD[Vintage_data] -->|account_id| PC2
    VD -->|Date| CAL
    CH2 -->|accountId| PC2
    CH2 -->|paidDate| CAL
    PP[payplan_changes] -->|accountId| PC
    PP -->|accountId| SC
    PC ---|1:1| WO[Write offs]
    PC ---|1:1| CO[Completed]
    PC ---|1:1| AD[Addons]
```

| # | Table | Type | Source | Grain | Notes |
|---|---|---|---|---|---|
| 1 | `PAYG_clients` | Dimension | dataflow `accounts_mv` | One row per Kenya PAYG account with a payment | Excludes refunded/rejected, missing product or installment date, and the 5 named test/staff accounts. Write-off, completion and repossession dates are merged in from the status tables. |
| 2 | `CH` | Fact | dataflow `installment_payments` | One row per payment allocated to an installment | Limited to accounts in `PAYG_clients` (inner join). 11 calculated columns (paid on time / early / late, running totals). |
| 3 | `CH2` | Fact (copy) | DAX `SELECTCOLUMNS(CH, …)` | Same as `CH` | A narrower copy of `CH` related to `PAYG_clients2`. Candidate for removal once visuals point at `CH`. |
| 4 | `Schedules` | Fact | dataflow `installment_schedules` | One row per expected installment | Filtered by merging with `PAYG_clients`. 1 calculated column (`date_expected`). |
| 5 | `Vintage_data` | Fact | DAX `CROSSJOIN(PAYG_clients2, Calendar_vd)` | One row per account per month-end, from the installment month up to 60 months | 23 calculated columns: cumulative expected/paid, balances, days in arrears, churn. **The heaviest table; likely the main driver of refresh time.** |
| 6 | `PAYG_clients2` | Dimension | DAX `SUMMARIZE(PAYG_clients)` | One row per account | Account attributes for `Vintage_data`, `Schedules` and `CH2`, plus disbursement month and a 60-month cut-off date for the vintage grid. |
| 7 | `Monthly_collected` | Aggregate | DAX `SUMMARIZE(CH)` | One row per paid date × region | Daily collections. |
| 8 | `status_change` | Lookup | dataflow `account_status_change` | One row per status change | Latest status date per account, used in `Schedules` and `Vintage_data`. |
| 9 | `Write offs`, `Completed`, `Repossessions` | Lookup | dataflow `account_status_change`, one status each | One row per account | Also merged into `PAYG_clients` in Power Query. |
| 10 | `Addons`, `payplan_changes` | Lookup | dataflows `accounts_mv` (add-ons only), `vw_payplan_changes` | Per add-on account / per plan change | Add-on product and date for the *Add-ons comparison* page. |
| 11 | `Calendar`, `Calendar_paid_date` | Date | Power Query calendar template, 2017–2030 | One row per day | Two copies of the same pasted template; not marked as date tables. |
| 12 | `Calendar_vd` | Date | DAX | One row per month-end since 2017 | Builds the `Vintage_data` grid. |

**Relationships**: 25, all single-direction many-to-one except:

| # | Relationship | Direction | Why it matters |
|---|---|---|---|
| 1 | `clients_snapshot[date]` → `calendar_snapshot[Date]` | **both** | Main date link on the snapshot side; filters flow back from facts to the calendar |
| 2 | `clients_snapshot[aging_30_days_index]` → `aging_dimensions[Index]` | **both** | |
| 3 | `ptps[accountId]` → `clients_snapshot[account_id]` | **both** | Lets PTP filters narrow the client list |
| 4 | `clients_snapshot` ↔ `account_status_change` / `Write off date` / `fma_repo` | **both, 1:1** | Could be merged into `clients_snapshot` upstream |
| 5 | `PAYG_clients` ↔ `Write offs` / `Completed` / `Addons` | **both, 1:1** | Same |
| 6 | `Calendar[Date]` ↔ `Calendar_paid_date[Date]` | both, 1:1, **inactive** | Not used by default |

Auto date/time is **off**. The 7 DAX expressions that used `.[Date]` were rewritten as plain DAX with the same result; visuals that used date hierarchies now use real columns (`calendar_snapshot` Year → Quarter → Month → Date on Overview; `sale_date` on *Turaco Clients*; `clients_snapshot[Sale Year]` and `ptps[Created Year]` on *FPD* and *PTP Details*).

### Open Questions

1. **Metric definitions**: which PAR30, arrears and FPD definition should the business use: snapshot or vintage (Findings 2)?
2. **Personal data and RLS**: who is the audience, and should the client-detail pages show personal data (Findings 5)? The CRB Report (national ID, DOB, income) should become a separate, restricted report.
3. **Owner, refresh schedule and workspace** for the Overview table.

### To Do

1. **Open in Power BI Desktop** (File → Open → `PAYG Dashboard - Ke.pbip`). Sign in to the dataflows if prompted, then click **Refresh**.
2. **Check that it loaded.** `clients_snapshot`, `PAYG_clients` and `CH` should hold only Kenya rows, and none should be empty.
3. **Compare headline numbers** with the published PAYG Analysis and PAYG Overview: PAYG clients, balance, arrears, PAR30 (both versions), churn rate. Small differences are expected only where the original data is from an older refresh.
4. **Save in Desktop**, then commit.
5. **Publish to a dev workspace first**, not over the existing reports.

# Reference

## Pages

| # | Section | Pages | From |
|---|---|---|---|
| 1 | Portfolio (snapshot of today's balances) | Overview, PAYG Analysis, PAYG Clients, Written Off Clients, Late PAYG Analysis, RM Performance Matrix, Sales Agent Performance Matrix, FPD, Summary, PTP Details, Turaco Clients | PAYG Analysis |
| 2 | Vintage (month-end cohorts) | Churn Rates, Add-ons comparison | PAYG Overview |

## Two definitions, both kept and labelled

The two original reports calculate some metrics differently. Until the metric owner picks one definition, both are kept, and the name says which one it is. Each measure's description holds its definition.

| # | Snapshot (from PAYG Analysis) | Vintage (from PAYG Overview) |
|---|---|---|
| 1 | `% PAR30 (snapshot)`, `% PAR30 (snapshot, active statuses)`, `% PAR30 (snapshot, days since last payment)` | `% PAR15 (vintage)`, `% PAR30 (vintage)`, `% PAR60 (vintage)`, `% PAR90 (vintage)`, `% PAR120 (vintage)` |
| 2 | `% Arrears (snapshot)`: arrears2 / balance | `% At Risk (vintage)`: rebuilt arrears / month-end balance |
| 3 | FPD: `%fpd_accounts`, `%fpd_balance` (paid < 1 installment, status Arrears, arrears2 > 0) | (the vintage FPD column was unused and has been removed; definition was months_in_book = 1 and arrears > 10) |

Snapshot PAR60 and PAR90 existed in PAYG Analysis but no page used them, so the optimisation pass removed them. The snapshot pages use `clients_snapshot` (the original Analysis `payg_clients`); the vintage pages use `PAYG_clients`, `Schedules`, `CH` and `Vintage_data`.

## Power Query load order

Some queries read from others, so they cannot be split across models without moving the logic upstream:

1. `clients_snapshot` ← `amtdb account_devices` (shared expression: device ID per account)
2. `PAYG_clients` ← `Write offs`, `Completed`, `Repossessions` (status dates)
3. `Schedules` ← `PAYG_clients` (6 columns used to filter schedules to valid accounts)
4. `CH` ← `PAYG_clients` (keeps Kenya PAYG payments only)

# Resources

1. [CHANGELOG.md](CHANGELOG.md): changes per version (build, layout, page removals, FPD merge)
2. Review of the two originals: [`../payg_v1/review/2026-10-21_payg-dashboards-ke_review.md`](../payg_v1/review/2026-10-21_payg-dashboards-ke_review.md)
3. [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md): review checklist
4. [`_templates/BRAND.md`](../../../_templates/BRAND.md): layout, colours, sidebar
5. [`_scripts/README.md`](../../../_scripts/README.md): review, clean-up, layout and check scripts
