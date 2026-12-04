# Changelog

## 2026-12-02 (later)

Publishing v2 broke reports that read this model (Raw Data Dashboard: "Error fetching data"; SLT Dashboard). Restored from the model as published on 1 Dec 2026 and republished.

- **Added back** 44 `basic` measures (SLT and aftersales), 24 `points` columns (Raw Data Dashboard, SLT, Clasp; incl. `fullDepositDate`), tables `Funnel Stages`, `Metrics`, `Matrix Header`, `refunds`, `vw_refunds`, `customer_survey_mv`, `days_to_fail_index`, the `calendar[Date]` and `points[jsf_date1]` Year / Month hierarchies, and their relationships. Auto date/time hierarchies on the restored date columns were left out (no report uses them).
- **Fixed** `points[cds_score]`: a calculated column, as in the published model (v2 had dropped its definition, so `cds_done` failed).
- **Fixed** *Engineer SLA* table conditional formatting pointed at `vw_jsf` instead of `_Measures`.
- **Checked** on the live model after publishing: 78 restored measures / tables and the 61 `points` fields the Raw Data Dashboard reads are identical to the 1 Dec model (also through the Raw Data Dashboard's own dataset); all 22 Sales Funnel stages identical (e.g. Dispatch Pending 278, Installation Pending 874); all Sales Funnel (233) and Operations (201) visuals run; 19 of 22 SLT visuals run (the other 3 were already broken).
- **Not restored:** `vw_jsf[# of jsfs]` (name taken by a v2 measure; archived reports only).

## 2026-12-02

Published over the live "Operations Dashboard - KE"; the Sales Funnel now reads this model.

- **Added** the fields the Sales Funnel uses, with the original definitions: table `basic` (`count_sales_funnel`, `count_funnel`, `active_sales_funnel`), tables `leads_tunda` and `Home3`, 16 `points` columns from the dataflow, calculated columns `Engineer_Name`, `Repo Reason`, `cds_done`, `late_engineer_assignment`, `schedule_status`, `vw_jsf[customer_preferred_status]`, and the Year / Month hierarchy on `points[dispatch_date]`. Brings back customer and staff phone numbers (hidden, not on any Operations page).
- **Changed** *ALL JSFs* Tables 1–2: *Pending dispatch* and *Pending installation* count units by Sales Funnel status (Dispatch Pending / Installation Pending) instead of Total − Shipped and Total − Installed, so they match the Sales Funnel cards (with the Date filter cleared).
- **Added** *ALL JSFs* filters from the original page: Account Type, Employee Role, Outcome Reason, Product; included in Reset / Hide and the active-filter count.
- **Changed** *ALL JSFs* slicer pane: two rows across the full page width (108 px), so the score cards stay visible while filtering.
- **Changed** seven pages hidden as tabs in view mode (reached from the sidebar); *Cash Release Reconciliation* page background.

## 2026-11-15

PR #16 review fixes.

- **Fixed** `Confirmed Failure`: a confirmed failure must be COMPLETED and a hardware fault, as documented; arrears locks (`Device Locked:Arrears`) and open bench tickets no longer count. New category *Assessed - Not a Product Fault*.
- **Fixed** `Ticket Unit Link` now uses the same installed base and install date as `Unit Failures` (first Installed JSF, Kenya, not Refunded / Rejected); `Unit Failures` drops refunded / rejected accounts and failures dated before the install instead of clamping them to day 0.
- **Fixed** `Sundesk Tickets`: a null `ticket_group` no longer fails the refresh; duplicates keep the latest `updated_at` row.
- **Changed** `Confirmation Window Start` floored at 1 Oct 2025; `Installation TAT (Median)` counts installation visits only; `Unit Failures[TVs]` matches TV as a whole word.
- **Removed** customer phone numbers and GPS locations: no longer loaded, and taken out of *ALL JSFs* Table 4, the *Warranty Status* details table and the *CCRP JSFs* filters. National IDs are hidden join keys.

## 2026-11-13

- **Changed** slicer pane on every page: opens over the header band only (104 px, two 46 px rows), quieter styling (grey labels, white boxes, thin teal outline, outline buttons); page content starts under it so it never covers the score cards. *Warranty Status* and *CCRP JSFs* header cards moved into a card row; *ALL JSFs* cards in one row.
- **Changed** *Clear Filters* → **Reset Filters** (one bookmark per page): filters go back to their defaults (JSF Date from 1 Jan 2025 on *ALL JSFs* and *Engineer SLA*) instead of being wiped; full history stays selectable.
- **Changed** `# Sales` (Tables 1–3): Category = Unit only, not Refunded / Rejected, `points[units]`; same as the Sales Funnel. Restored `points[Category]` (dropped by the column trim). Tables 1–3 now follow the page Date filter on the sale date.
- **Fixed** pending measures return blank for months with no sales (no rows of zeros before 2025).
- **Added** `METRIC_GUIDE.md`: what every number on *ALL JSFs* and the aftersales pages means.

## 2026-11-12

- **Added** `Operations Dashboard - KE.pbip`, from `Operations Dashboard - KE.pbix` (see `../operations_v1/review/`).
- **Removed** unused tables, columns and measures, auto date/time tables and the DirectQuery link to the Test workspace (16 tables, 115 measures remain).
- **Removed** phone numbers, ID numbers and emails from the typed-in `engineers` table.
- **Changed** every page to the SunCulture layout: 1280-wide canvas, header, left sidebar (`nav.json`, *All Aftersale Tickets* left out), hideable slicer pane with a **Filter Here →** button and an active-filter count, "Data refreshed" under the sidebar, numbered centred titles, legends bottom centre. Text is Segoe UI at small sizes; original chart colours, table fills and conditional formatting kept.
- **Changed** *ALL JSFs*: kept the KPI cards and charts and added the Uganda-style overview tables by sale month (`points[Sale Month]`, *Overview* measures). *# JSFs Completed* still counts every JSF; *JSFs Syncing Rate* now uses the same date range top and bottom; *Installation TAT (Without Outliers)* replaced by *Installation TAT (Median)*.
- **Changed** `Sundesk Tickets[Confirmed Failure]`: a Testing & Repairs ticket with a failure cause other than No Fault Found.
- **Changed** `Unit Failures`: the install base is each account's first JSF with recommendation Installed.
- **Changed** *Product Failure Rate*: cards grouped with the chart they belong to, captions and chart subtitles; Chart 1 = cumulative failure rate with installed and failed to date; Chart 2 = failure rate by install month; Refurb and Non-Refurb rate cards; "1 in every N units" under each rate; *First 90 Days* shows "Too early" / "No data" instead of blank; Chart 4 replaced by *Table 1: Failure Rate by Part*.
- **Added** `Sundesk Tickets[Failed Part]`, `Unit Failures[Pump Type]`, `[Panels]`, `[Pumps]`, `[Controllers]`, `[TVs]`, `[Parts per Unit]`, `[First Failed Part]`, table `Unit Parts`, and measures *Parts in Field*, *Parts Failed*, *Part Failure Rate*, *Share of Failures*.
