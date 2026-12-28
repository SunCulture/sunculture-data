# Changelog – Credit History – Ug

## 2026-12-17 – Project set-up and model cleanup

- **Added** `Credit History - Ug.pbip`, built from `Credit History - UG.pbix`: report copied as PBIR from the pbix, model exported as TMDL from Desktop.
- **Moved** all 57 measures into a new `_Measures` table with display folders (from `schedule` and `Last Refresh1`, using TOM `Measure.Clone()`; names, expressions, format strings and lineage tags unchanged). Visual, filter, bookmark and Q&A references repointed.
- **Removed** 6 unused measures: `schedule[%collection_rate unit]`, `schedule[deposit_amount]`, `schedule[Amount Due]`, `CH[%collected]`, `CH[total_amt_paid]`, `installment_schedules[total_expected_amount]`.
- **Removed** 10 unused calculated columns: `schedule[aging_movement_sort]`, `[Total Sequence]`, `[>90_>90]`, `[>90_<90]`, `[<90_>90]`, `[Amount Due Column]`; `CH[amt_paid_advance]`, `[amt_paid_arrears]`, `[amt_paid_current]`, `[end_of_month]`.
- **Removed** auto date/time (53 hidden date tables, 52 relationships). 13 visuals that used Year → Month date hierarchies now use real month columns (`calendar3[EndofMonth]`, `schedule[end_month]`, `schedule[month_started]`, `schedule[month_year_no]`); their empty filter cards were repointed and matrix expand states reset. Stale hierarchy state was removed from 8 display-only bookmarks.
- **Removed** the unused `navigationCard` custom visual registration.
- **Removed** the hidden Glossary page (37 visuals) and the "Glossary" navigation button on each of the other 12 pages; the sidebar navigation replaces them. The buttons were also taken out of 26 show/hide bookmarks.
- **Removed** the measure `Greeting` (used only on the Glossary) and its Q&A entry.

## 2026-12-17 – Layout to BRAND.md

- **Changed** all 12 pages from 1920 × 1080 to 1280 × 720, with the navigation sidebar (`nav.json`, `_scripts/sidebar_nav.py`; hidden pages get the sidebar but no button), the brand header (title, "Data refreshed" card, Clear filters button) and the `_templates` theme.
- **Changed** filters: each page keeps up to 6 slicers in a filter row; the other 32 slicers are now filter-pane filters (the filter pane is switched on). Saved slicer selections are kept.
- **Changed** tables and charts: rescaled into the content area on a 12 px grid, font and colour overrides removed so the theme applies, column widths scaled to the smaller canvas, titles rewritten in sentence case (tables numbered per page, charts not).
- **Removed** the old headers, logos, slide-out filter panes, page buttons and all 29 show/hide bookmarks; 2 always-hidden tables; 26 unused images and the old `SunCulture_Official` theme.
- **Changed** page order to match the sidebar (Monthly Credit History; Portfolio; Collections; Accounts), hidden pages last.
- **Added** `layout.json`: the layout above as data (slicers kept per page, titles, grid). `_scripts/layout.py` rebuilds it exactly from the pre-layout report and leaves it unchanged when rerun.
- **Changed** `Last Refresh1` to store the refresh time in EAT as a datetime (was `DateTime.LocalNow()` as text, UTC in the Service), and `Last refreshed` to read "Data refreshed d mmm yyyy, HH:mm EAT". Removed the `Last Refresh` query function.

## 2026-12-21 – One snapshot at a time

- **Changed** the "Snapshot date" (`schedule[as_of]`) slicer on 8 pages (Collection Officer Performance, Receivables Aging Monthly, Amortization Schedule, Outstanding Receivables, Credit & Unit Economics, MFR Analysis, and the hidden Cohort Status and Aging Monthly) to a "Snapshot" (`schedule[snapshot_selection]`) slicer in the same place; "Snapshot date" moved to the filter pane. With nothing picked, the old slicer let amounts add the live data and the previous month-end snapshot together (e.g. `outstanding_receivables` 64.9bn instead of 33.5bn).
- **Changed** the Snapshot slicer on all 9 pages (including Monthly Credit History) to exactly one pick, no "Select all", default "Latest (Live)", sorted so Clear filters also lands on "Latest (Live)". Set in `layout.json` (`slicer_settings`).
- **Changed** FPD Analysis and PAR 30 Over Time (hidden) the same way: the "Snapshot date" (`schedule[snapshot_date]`, empty for live rows) slicer is now in the filter pane, and the Snapshot slicer (default "Latest (Live)") leads the filter row. All 11 pages on `schedule` now show one copy at a time.
- **Changed** Receivables Aging Monthly: Table 1 from 170 to 250 px tall so its 8 aging bands and Total show without a vertical scrollbar; Table 2 starts at y = 420, 288 px tall.
- **Changed** the header on all 12 pages: the "Data refreshed" card from 220 to 280 px wide (the time was cut off), Clear filters moved 60 px left (`_scripts/layout.py`).

## 2026-12-21 – Newest month first, sidebar text

- **Changed** every table and matrix to show months newest first (rows, or columns where months run across): Outstanding Receivables Tables 1–2, Receivables Aging Monthly Tables 1–2, Credit & Unit Economics Table 1, MFR Analysis Tables 1–3 (Table 1 was sorted by `Weighted Average Sequence Days`), and on the hidden pages Aging Monthly and FPD Analysis. Charts still run oldest to newest. Set in `layout.json` (`table_dates_desc`).
- **Changed** the Month slicers (`schedule[end_month]`, `schedule[end_date]`, `calendar3[MonthYear]`) on 10 pages to list the newest month first.
- **Changed** `calendar3[MonthYear]` to sort by `calendar3[EndofMonth]` (it sorted alphabetically).
- **Changed** table names to match their dataflow tables: `schedule` → `credit_schedule`, `CH` → `installment_payments`, `calendar3` → `Date`, `Last Refresh1` → `Last Refresh` (`_scripts/rename_tables.ps1`: 320 DAX references, 372 Q&A bindings, 562 report references and `layout.json` repointed; lineage tags unchanged). The Power Query column renames (`amtPaid` → `amtPaid Ledger`, `account_lifecycle_status` → `status_change`, `expected_amount` → `expected_amount_ovw`) stay.
- **Changed** the sidebar button text from 10 to 8 pt (`nav.json` `font_size`) so the page names fit; Collection Officer Performance shows as "Officer Performance" in the sidebar (page name unchanged).

## 2026-12-27 – Same design as Ke

- **Changed** table text from 8 to 6 pt on every page (`layout.json` `table_font_size`), including the totals on Outstanding Receivables, which had their own 9 pt setting.
- **Changed** the filters: the 32 that moved to the filter pane on 2026-12-17 are back on their pages, in one or two rows, except "Snapshot date" (the Snapshot slicer replaces it) and `fpd_total_paid_cum` on FPD Analysis (hidden). Filters with a saved condition stay in the pane.
- **Added** "Table 2: Wallet installment payments by region" on Wallet Installment Payments: wallet allocation date, then region (`accounts_mv[Region]`), newest date first, largest region first. The by-account table is now Table 3. The page is taller (1280 × 1001) and scrolls.
- **Added** a Total row that stays visible under Tables 2 and 3, and light backgrounds on all three tables: Advance green, Arrears amber, Current grey.
- **Added** a COHORT ANALYSIS sidebar section: Retention Rates, Attrition Rates and Reactivation Rates, with "< 30 / < 60 / < 90 Days" buttons on the first two (7 pages, 4 of them hidden and opened by the buttons).
- **Added** 15 measures in `_Measures` (display folder Transitions), with the Ke definitions for Uganda, and the columns `credit_schedule[months_from_installment_to_current]` and `credit_schedule[is_within_plan]`.
- **Added** one condition the Ke measures did not have (added there on 2026-12-28): installments due after the snapshot date are left out. The month-end copy stores them as 0 days late, so December 2026 (snapshot 30 November) would have shown 263 reactivations, against 1–21 in other months.
- **Fixed** the Region slicer on 7 pages (2 hidden): it listed only a blank, because `credit_schedule[region]` is empty on every Uganda row. It now uses `accounts_mv[Region]` (Central, Eastern, Northern, Western).
- **Changed** chart titles to numbered ones ("Chart 1: …").
- **Fixed** the column header "Month paid (insatllaments)" → "Month paid (installments)".

## 2026-12-28 – Whole numbers on Wallet Installment Payments

- **Changed** the paid amounts (`installment_payments[amtPaid]`) to whole numbers with thousands separators, in all three tables and the Total rows. They had no number format, so decimals showed.
- **Changed** the account count and share in Table 1 to 0 decimals, as in Ke.
