# Sales Funnel - Ke

## Table of Contents

- [Overview](#overview)
- [Review](#review)
  - [Review - v1_20261221](#review---v1_20261221)
    - [Findings](#findings)
    - [Card definitions](#card-definitions)
    - [Standards check](#standards-check)
    - [Open Questions](#open-questions)
    - [Next steps](#next-steps)
- [Resources](#resources)

## Overview

Where Kenya accounts stand between sale and installation: 27 cards showing units at each stage (CDS, KYC, assignment, dispatch, installation, refunds, repossessions, missing data). Most cards link to a hidden detail page for that stage.

| | |
|---|---|
| Project | `Sales Funnel - Ke.pbip` (report only, PBIR) |
| Source file | `Sales Funnel.pbix` (same folder; kept locally, not committed) |
| Model | None of its own. **Live connection** to the published *Operations Dashboard - KE* dataset (`ca634811…`), whose model is [`ke/ops/operations_v2`](../../ops/operations_v2/README.md) |
| Owner | BI team (TBC). The Ops model it reads is maintained separately (see the Ops [CHANGELOG](../../ops/operations_v2/CHANGELOG.md)) |
| Audience | Sales operations, installations, credit (TBC) |
| Data sources | Through the Ops model: dataflow `accounts_mv` (`e6f716db…`, loaded as `points`), plus `leads_tunda`, `vw_employees`, `Master Data` (`Home3`), `refunds` |
| Refresh | Follows the Ops dataset's refresh |
| Workspace | Published report `c805e150…` in workspace `a5e07510…`; not published from this project |
| Plan | Rebuild inside [Sales Dashboard - Ke (v2)](../../sales/v2_20261125/Readme.md) on that model's own imported `accounts_mv` and `leads_tunda`, with **no connection to the Ops dataset**: one refresh of the Sales model updates the funnel. Then retire this report (see [Next steps](#next-steps)) |

Change history: [CHANGELOG.md](CHANGELOG.md).

# Review

Status values: **Done** (fixed, see CHANGELOG) · **Open** (not yet fixed) · **Decision** (needs an answer from the owner).

## Review - v1_20261221

Contributors: Rodgers · Reviewed: 2026-12-22 · Source: `Sales Funnel.pbix`, read against the Ops model as committed in [`ke/ops/operations_v2`](../../ops/operations_v2/) (published 2 Dec 2026)

Because the report has no model of its own, the model findings below are about the parts of the Ops model this report uses. "Unused" counts from `model_usage.py` are left out: the Ops model also serves the Operations, Raw Data and SLT reports.

### Findings

1. **Dependency on another report's model**
	1. The report reads the *Operations Dashboard - KE* dataset live. On 2 Dec 2026 the Ops model was republished to "serve the Sales Funnel", and the same day a later republish broke reports reading it and had to be restored (Ops [CHANGELOG](../../ops/operations_v2/CHANGELOG.md), 2026-12-02). Any change to the Ops model can change or break the funnel without the funnel changing.
	2. Parts of the Ops model exist only for this report: table `basic` (`count_sales_funnel`, `count_funnel`, `active_sales_funnel`), tables `leads_tunda` and `Home3`, and calculated columns `Engineer_Name`, `Repo Reason`, `cds_done`, `schedule_status`, `customer_preferred_engineer`. They add to every Ops refresh.
	3. Recommendation: move the funnel into Sales Dashboard - Ke (v2), which already loads `accounts_mv`, then remove the funnel-only objects from the Ops model with its maintainer. Status: **Decision**

2. **Data**
	1. `points` is the `accounts_mv` dataflow table, de-duplicated on `account_id`, with columns renamed (`dispatchDate` → `dispatch_date`, `Region` → `county`, `region 1` → `region`, `outcome_reason` → `Outcome_Reason`, …). Sales Dashboard - Ke (v2) reads the same table with the same de-duplication.
	2. The stages come from `accounts_mv[funnel_status]`, computed in the warehouse. Its rules are not documented in this repo. Status: **Decision** (see Open Questions)
	3. Report filters: `companyRegion` = kenya; products `AfterSale`, `Agronomy`, `Extra Items`, `Installation`, `TopFlow`, `Training`, `Transport / Shipping`, `TSR` and blank excluded.
	4. Four fields come from row-by-row lookups into other Ops tables: `Engineer_Name` and `customer_preferred_engineer` (`vw_jsf`), `schedule_status` (`vw_jsf`, matched on assignment date), `repossession_date` (`status_change`). `accounts_mv` has close equivalents for two (`jsf_engineer`, `repossessionDate` / `Repossession_created_at`). `schedule_status` is only an empty page filter on the Overview.

3. **Measures**
	1. Count used: 3, all on `basic` (not `_Measures`).
	2. `count_sales_funnel` sums `points[units]` over `FILTER(ALLSELECTED(points), sale_date not blank)`. Because of `ALLSELECTED`, a card's value depends on the slicers in a way that is hard to predict; it should equal a plain filtered sum, but that has not been checked.
	3. `count_funnel` is the plain sum (0 instead of blank). Cards mix the two (see [Card definitions](#card-definitions)).
	4. `active_sales_funnel` hard-codes a list of 15 product names; a new product does not count as Active until the list is edited.
	5. `points[units]` turns a quantity below 1 (including 0) into 1. Sales Dashboard - Ke (v2) keeps 0 as 0 (`[# Unit Sales]`), so unit counts can differ slightly between the two.
	6. Recommendation: one plain measure (units with a sale date) plus the stage filter; agree one units rule with Sales. Status: **Decision**

4. **Pages**: 20 (1 shown, 19 hidden), sizes 1480 × 720 (Overview), 1380 × 920, 1280 × 920 (2) and 1280 × 720 (16)
	1. Overview: 79 visuals: 27 cards, 21 buttons, 11 slicers (9 of them in a hidden slide-out "Settings" panel), shapes and images.
	2. 19 detail pages, one per stage: Installation Pending, Repossession Pending, Repossession After Installation, Assignment Pending, CDS 1 Pending, CDS 2 Pending, Repossession On Hold, Dispatched, Refund Pending, Assignment Pending(DD), Repaid Deposit, KYC Pending, CDS Score Pending, Dispatch Pending, Dispatch On Hold, Installation Pending(Cash Not Ready), CDS1 Missing, CDS2 Missing, JSF Missing.
	3. 17 of the 19 are the same build (4–6 slicers, bar charts by product and by region, a monthly line chart, an Account Type donut, a raw-data table) with a different `funnel_status` page filter. Installation Pending and Dispatched differ (pivot tables by region and sale month).
	4. 8 cards have no detail page: Unit Sales, CDS Done, Scheduled, Installed, Active, Rejected Refunds, Unsynced JSF, Schedule Missing.
	5. Recommendation: one drill-through detail page on `funnel_status` instead of 19 copies. Status: **Decision**

5. **Navigation and bookmarks**
	1. 12 cards open their page with a page-navigation button, 7 through a bookmark; detail pages return with a Back button.
	2. 44 bookmarks: 10 are used (7 card links, Hide ×2, Default). Most of the rest point at pages that no longer exist (`ReportSection2f213eed…`, `ReportSection907c545a…`, …).
	3. A "WebUrl" button on the Overview opens `data.sunculture.io/dashboards/Standard/sales-funnel/`, another sales funnel outside Power BI. Status: **Decision**
	4. Recommendation: sidebar navigation and drill-through; no navigation bookmarks (`STANDARDS.md`). Status: **Open**

6. **Card definitions are inconsistent** (details in the next section)
	1. 21 cards are a `funnel_status` value; 6 (Unit Sales, CDS Done, Dispatched, Scheduled, Installed, Active) are rules on dates and status in the report.
	2. Only Unit Sales filters `Category` = Unit (and excludes Insurance KE and Mist Kit); every other card counts all categories, so add-ons and accessories are in the stage counts.
	3. Most cards exclude blank sale dates; CDS Score Pending and Installation Pending(Cash Not Ready) do not. CDS Score Pending also excludes Insurance KE and Tank.
	4. Labels differ from the status they count: "Pending Refund" counts `status` = Refunded (all refunded units, not pending ones); "Unsynced JSF" counts *Installment Date Pending*; "Dispatch On Hold" counts *On Hold*; "Repo Pending (Before Installation)" counts both *Repossession Pending* and *Repossession Pending before Installation*.
	5. Recommendation: agree each stage's definition (and whether stages count units or accounts, units only or all categories) before rebuilding. Status: **Decision**

7. **Report**
	1. Theme: an older custom theme (`Custom407750949565165.json`), not `_templates/themes/sunculture.json`.
	2. Date hierarchies: Year/Month/Day auto date hierarchies on `sale_date` and `Repossession_created_at` (detail-page slicers, line charts, pivot tables).
	3. Stale references: the Account Type donuts on 18 detail pages carry a colour rule on `points[account_type]`, which does not exist (the donut itself uses `accountType`; no visible error). Bookmarks name `account_type`, `customer_type`, `dispatch_courier_date` and an auto-date table that no longer exist.
	4. Odd fields: the Repossession On Hold monthly chart uses `refunds[sale_date]` as its axis; Assignment Pending's raw table takes `Comments` from `Home3` (`Master Data`); CDS 2 Pending and Repossession On Hold filter through `leads_tunda`, joined to `points` on phone number (many-to-many, both directions).
	5. Personal data on pages: customer names and phone numbers in the raw-data tables of the detail pages. Status: **Decision**
	6. No "Last refreshed" card; no sidebar; 186 empty visual-level filter cards.

### Card definitions

Overview cards in screen order. *Measure*: `CSF` = `count_sales_funnel`, `CF` = `count_funnel`, `ASF` = `active_sales_funnel`. "Sale date set" = `sale_date` not blank; "not R/R" = `status` not Refunded or Rejected. *Opens*: detail page (P), page through a bookmark (B), or none.

| # | Card | Measure | Definition (card filters) | Opens |
|---|---|---|---|---|
| 1 | Unit Sales | CSF | `Category` = Unit; product not Insurance KE, Mist Kit; not R/R; sale date set | — |
| 2 | CDS Done | CSF | `cds_done` = 1 (PAYG with CDS1 and CDS2 dates); not R/R; sale date set | — |
| 3 | Dispatched | CSF | `dispatch_date` set; not R/R; sale date set | B: Dispatched |
| 4 | Scheduled | CSF | `customer_preferred_date` set; not R/R; sale date set | — |
| 5 | Installed | CSF | `jsf_date` set; not R/R; sale date set | — |
| 6 | Active | ASF | 15 listed products; Cash with a JSF date + PAYG with an instalment date; not R/R; sale date set | — |
| 7 | Pending Refund | CF | `status` = Refunded; sale date set | P: Refund Pending |
| 8 | Repossession On Hold | CF | `funnel_status` = Repossession On Hold; sale date set | B: Repossession On Hold |
| 9 | Assignment Pending(DD) | CSF | `funnel_status` = Assignment Pending(DD); sale date set | P |
| 10 | Rejected Refunds | CF | `funnel_status` = Rejected Refunds; sale date set | — |
| 11 | Repaid Deposit | CF | `funnel_status` = Repaid Deposit; sale date set | P |
| 12 | KYC Pending | CSF | `funnel_status` = KYC Pending; sale date set | P |
| 13 | CDS1 Pending | CSF | `funnel_status` = CDS1 Pending; sale date set | B: CDS 1 Pending |
| 14 | CDS2 Pending | CSF | `funnel_status` = CDS2 Pending; sale date set | B: CDS 2 Pending |
| 15 | CDS Score Pending | CSF | `funnel_status` = CDS Score Pending; product not Insurance KE, Tank | P |
| 16 | Assignment Pending | CSF | `funnel_status` = Assignment Pending; sale date set | B: Assignment Pending |
| 17 | Dispatch Pending | CSF | `funnel_status` = Dispatch Pending; sale date set | P |
| 18 | Dispatch On Hold | CSF | `funnel_status` = On Hold; sale date set | P |
| 19 | Installation Pending | CSF | `funnel_status` = Installation Pending; sale date set | B: Installation Pending |
| 20 | Unsynced JSF | CSF | `funnel_status` = Installment Date Pending; sale date set | — |
| 21 | Repo Pending (Before Installation) | CSF | `funnel_status` = Repossession Pending, Repossession Pending before Installation; sale date set | B: Repossession Pending |
| 22 | Repo Pending (After Installation) | CSF | `funnel_status` = Repossession Pending after Installation; sale date set | B: Repossession After Installation |
| 23 | Installation Pending (Cash Not Ready) | CSF | `funnel_status` = Installation Pending-NOT READY | P |
| 24 | CDS1 Missing | CSF | `funnel_status` = CDS1 Missing; sale date set | P |
| 25 | CDS2 Missing | CSF | `funnel_status` = CDS2 Missing; sale date set | P |
| 26 | Schedule Missing | CSF | `funnel_status` = Schedule Missing; sale date set | — |
| 27 | JSF Missing | CSF | `funnel_status` = JSF Missing; sale date set | P |

Overview slicers (Settings panel): sale date, customer preferred date, product, customer type, employee role (`vw_employees`), status, account type, funnel status, region, county; a hidden CDS2 date slicer.

### Standards check

Against [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md), from `_scripts/model_checks.py` on the Ops model plus this report. Model rows describe the Ops model, which this report cannot change.

| # | Item | v1 |
|---|---|---|
| 1 | Saved as `.pbip`, README next to it | Pass (report only; not yet committed) |
| 2 | All tables from dataflows | Pass (Ops model) |
| 3 | No hard-coded data | Fail (Ops model: 7 tables, e.g. `engineers`, `Funnel Stages`) |
| 4 | Business logic upstream | Fail (`points` de-duplication and renames in Power Query; stage rules partly in report filters) |
| 5 | Only needed columns; no unneeded personal data | Fail (customer names and phone numbers on detail pages) |
| 6 | Auto date/time off | Fail (date hierarchies in the report) |
| 7 | One marked Date table, one-way relationships | Fail (`points` ↔ `calendar` both ways; `points[phoneNumber]` ↔ `leads_tunda` many-to-many) |
| 8 | No row-by-row lookups in calculated columns | Fail (`Engineer_Name`, `schedule_status`, `customer_preferred_engineer`, `repossession_date`) |
| 9 | All measures in `_Measures` with display folders | Fail (`basic`) |
| 10 | Every measure has a description and a format string | Pass (the 3 funnel measures) |
| 11 | Theme from `_templates` | Fail |
| 12 | Canvas 1280 × 720 | Fail (4 pages larger) |
| 13 | Sidebar navigation, no navigation bookmarks | Fail (44 bookmarks, 23 page/bookmark buttons) |
| 14 | ≤ 6 slicers per page | Fail (Overview 11) |
| 15 | ≤ ~20 visuals per page | Fail (Overview 79) |
| 16 | "Last refreshed" card | Fail |
| 17 | Titles: tables numbered, charts not | Fail (charts numbered "Chart 1…") |
| 18 | No visuals or filters on missing fields | Fail (stale colour rule and bookmark references, see Findings 7) |
| 19 | RLS where the audience goes beyond the team | Not set |

### Open Questions

1. **Consolidation**: move the funnel into Sales Dashboard - Ke (v2) and retire this report and the funnel-only objects in the Ops model? Who else uses the published report or the `basic` measures?
2. **`funnel_status` rules**: where is it computed (warehouse model / dbt) and who owns it? Can the rules be written down next to the stage list, and can the six report-side cards (Unit Sales, CDS Done, Dispatched, Scheduled, Installed, Active) become `funnel_status`-style flags upstream?
3. **What a stage counts**: units or accounts? Units only (`Category` = Unit) or all categories? Should every stage exclude blank sale dates and Refunded / Rejected? *Answered 2026-12-22: sum of units, Category = Unit only, sale date set; the funnel_status stages do not exclude Refunded / Rejected (as before), the progress cards do.*
4. **Units rule**: quantity 0 counts as 1 here and 0 in Sales Dashboard - Ke (v2). Which one? *Built with the Sales rule (`[# Unit Sales]`, 0 = 0); to confirm in the variance run.*
5. **Card labels**: rename "Pending Refund" (it counts all refunded units), "Unsynced JSF" (*Installment Date Pending*), "Dispatch On Hold" (*On Hold*)? *Answered: yes; labels are now the `funnel_status` values. "Pending Refund" is dropped (2026-12-22): refunds are on the Ke Sales Refunds page.*
6. **Overview design**: (A) a few headline cards plus a stage table grouped as Progress / Exceptions / Pending / Missing, each row drilling through to one detail page; or (B) keep the 27-card grid with a link per card (bookmarks). *Answered: first A, then B after seeing it (2026-12-22): the card grid, with a generated detail page per card (no bookmarks), so each card can have its own table. Repossessed and Dispatch Missing added as cards; the 6 Progress cards are display-only (no detail page); the refund card is dropped. 28 cards, 22 detail pages.*
7. **Detail pages**: are the 4 dropped fields needed (preferred engineer, schedule status, `Home3` comments, leads filters)? `jsf_engineer` and `repossessionDate` would replace engineer name and repossession date.
8. **Personal data**: keep customer names and phone numbers in the raw-data tables, or show account references only?
9. **Other funnels**: the WebUrl button points at a sales funnel on `data.sunculture.io`, and the Ops model has a separate `Funnel Stages` table (Gross Sales, Net Sales, PAYG Complete, …). Which one is the reference, and should they share definitions?

### Next steps

Once the open questions are answered:

1. **Model (Sales Dashboard - Ke v2)**: decoupled from the Ops dataset: no live connection, no DirectQuery, no Ops-only tables (`vw_jsf`, `status_change`, `Home3`, `refunds`). Funnel measures in `_Measures` (folder *Sales Funnel*) on the Sales model's own `accounts_mv`; `cds_done` as a column (or upstream); no new tables. Ops-only fields are replaced or dropped: engineer name → `jsf_engineer`, repossession date → `repossessionDate` / `Repossession_created_at`, preferred engineer, schedule status and `Home3` comments dropped (if needed, add them to `accounts_mv` upstream).
2. **Pages**: *Sales Funnel* (overview, per Open Question 6) and *Funnel Details* (drill-through on `funnel_status`); sidebar via `nav.json`.
3. **Reconcile**: each stage's count against this report on the same day (Open Questions 3–4 explain expected differences); record results in the Sales Dashboard - Ke (v2) CHANGELOG.
4. **Retire**: this report, then (with the Ops maintainer) `basic`'s funnel measures and the funnel-only columns and tables in the Ops model.

# Resources

1. [CHANGELOG.md](CHANGELOG.md): changes per version
2. [inventory.md](inventory.md): every page, visual, filter and bookmark of v1 (`_scripts/inventory.py`)
3. [Operations Dashboard - KE](../../ops/operations_v2/README.md): the model this report reads (and its [CHANGELOG](../../ops/operations_v2/CHANGELOG.md))
4. [Sales Dashboard - Ke (v2)](../../sales/v2_20261125/Readme.md): consolidation target
5. [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md): review checklist
6. [`_scripts/README.md`](../../../_scripts/README.md): scripts used for this review (`pbix_to_pbip.ps1`, `inventory.py`, `model_usage.py`, `model_checks.py`)
