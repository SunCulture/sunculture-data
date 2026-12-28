# Changelog – Credit History – Ke

## 2026-12-27 – Project set-up and model cleanup

- **Added** `Credit History - Ke.pbip`, built from `Credit History -New (Ke).pbix`: report copied as PBIR from the pbix, model exported as TMDL from Desktop.
- **Removed** auto date/time (52 hidden date tables, 51 relationships). 4 visuals that used Year → Month date hierarchies now use real month columns (`Date[EndofMonth]`, `credit_schedule[end_month]`).
- **Removed** 12 unused measures: `%collection_rate unit`, `#fpd`, `fpd_arrears`, `fpd_balance`, `fpd_total_paid`, `fpd_total_paid_cum`, `%arrears_growth`, `%collection_growth`, `%credit_growth`, `%collected`, `total_amt_paid`, `total_expected_amount`.
- **Removed** 6 unused calculated columns: `aging_movement_sort`, `Total Sequence`, `amt_paid_advance`, `amt_paid_arrears`, `amt_paid_current`, `end_of_month`.
- **Moved** the other 64 measures into `_Measures` with display folders (names and lineage tags unchanged).
- **Changed** table names to match their dataflow tables: `Credit History` → `credit_schedule`, `Installment Payments` → `installment_payments`, `Marts Account` → `accounts_mv`.
- **Changed** `calendar3` (many-to-many, both directions) to one marked `Date` table that filters `credit_schedule[end_month]` one way, up to the last scheduled month.
- **Added** `Last Refresh` (EAT) and the measure `Last refreshed` for the page header.

## 2026-12-27 – Changes to results

- **Changed** Receivables Aging Monthly, Amortization Schedule, Credit & Unit Economics, MFR Analysis and Outstanding Receivables to show one snapshot at a time (Snapshot slicer, default "Latest (Live)"). With nothing picked, amounts added the live and month-end copies: November 2026 outstanding receivables showed 1,934.8M instead of 969.6M.
- **Removed** the saved snapshot date on Amortization Schedule (3 December 2026, 13:41), which matched no rows.
- **Changed** `actual_payment_allocated` (MFR Analysis, Table 3) to work within one copy.
- **Changed** `effective_credit_period` to leave out months before the first installment, whose `period` is stored as about 4.29 billion.
- **Changed** `% Repaid`, `% PAR15`, `% PAR60`, `% PAR90` and `% PAR120` to `DIVIDE()`, and 5 `LOOKUPVALUE` columns on `installment_payments` to `RELATED()` (same results).
- **Changed** formats: added the 13 missing format strings on kept measures and set percentages to one decimal.

## 2026-12-27 – Layout to BRAND.md

- **Changed** all 14 pages to 1280 × 720 with the sidebar, brand header (refresh time, Clear filters) and theme.
- **Changed** the names of the 4 hidden cohort pages, e.g. "60 Retention Rates" → "Retention < 60 Days". Retention, Attrition and Reactivation Rates have one sidebar button each; "< 30 / < 60 / < 90 Days" buttons on the page open the hidden ones.
- **Changed** the filters to one or two rows per page. All original filters stay on the pages, except "Snapshot date" (now in the filter pane; the Snapshot slicer replaces it) and a second "Month joined" on MFR Analysis.
- **Changed** table text to 6 pt on every page.
- **Added** "Table 2: Wallet installment payments by region" on Wallet Installment Payments (wallet allocation date, then region, from `accounts_mv[region 1]`); the by-account table is now Table 3. The page is taller (1280 × 1001) and scrolls.
- **Changed** the column widths of both tables to fill the page width.
- **Added** a Total row under Tables 2 and 3 on Wallet Installment Payments. It is a separate one-row table with the same filters, so it stays visible while the dates scroll.
- **Changed** Table 2 to sort by date (newest first), then by total amount allocated (largest region first).
- **Added** light backgrounds to the three tables on Wallet Installment Payments: Advance green, Arrears amber, Current grey.
- **Changed** the links to each page's documentation on data.sunculture.io to a "Documentation" button in the header (9 links, now also on the 60 and 90 day pages).
- **Changed** titles to sentence case, numbered per page; months run newest first in tables and slicers.
- **Removed** old headers, page and tab buttons, refresh cards, 11 bookmarks, 15 images, and 49 filter cards and sorts on missing fields.

## 2026-12-28 – Cohort rates: installments not yet due left out

- **Changed** `credit_schedule[is_within_plan]`, which every retention, attrition and reactivation measure filters on, to leave out installments due after the snapshot date. The month-end copy stores them as 0 days late, so they counted as retained or reactivated: December 2026 (snapshot 30 November) showed 7,319 reactivations, against 296–506 in the six months before.
- **Result**: the current month no longer shows on the cohort pages; earlier months are unchanged. With no filters, retention (< 30 days) goes from 73.7% to 67.2% and reactivation from 1.8% to 1.5%. Same rule as Credit History - Ug.

## 2026-12-28 – Whole numbers on Wallet Installment Payments

- **Changed** the paid amounts (`installment_payments[amtPaid]`) to whole numbers with thousands separators, in all three tables and the Total rows. They had no number format, so decimals could show.
