# Changelog – PAYG Dashboard – Ke

History moved here from the README on 2026-12-22 (README format change); entries unchanged.

## 2026-10-22 – FPD pages merged

- **Changed** *FPD Rates*, *FPD Summary* and *FPD Accounts* into one page, **FPD** (*First payment default*), in three sections: rates, balances, accounts. One slicer row (Sale Year, Region, County, Product, Status, Sales Agent); the other slicer fields are in the filter pane. Visuals that shared a title were renamed ("FPD rate by region" vs "FPD balance by region").
- Every visual keeps the filters it had on its old page: `total_payment > 0` (on all three pages) stays a page filter; `month_before = Yes` (Rates and Summary only) moved onto those 9 visuals; `fpd_client = 1` (Accounts only) moved onto the accounts table. Without this, the accounts-only filter would have pushed every FPD rate towards 100%. Slicers now filter all three sections at once, where before each slicer only filtered its own page. The report has 13 pages.

## 2026-10-22 – Pages removed

- **Removed** 7 Vintage pages (by the team): *Retention Rates*, *60/90 Retention Rates*, *Attrition Rates*, *60/90 Attrition Rates* and *Reactivation Rates*. The bookmarks that opened them and 3 stale bookmarks that pointed at pages no longer in the report were deleted (the report now has no bookmarks).
- **Removed** what only those pages used: 7 measures (the retention, attrition and reactivation rates), 27 calculated columns and 9 data columns. The model compiles with no errors (26 tables, 34 measures, 25 relationships) and is stored as TMDL.
- **Removed** the Vintage menu from all 9 Vintage pages; their content now spans the full width. The 8 pages that were only reachable from the menu are no longer hidden and appear as normal page tabs. The *<30 / <60 / <90* tab buttons on the Retention and Attrition pages are kept; 6 of the 10 bookmarks are still used by them, and the other 4 (menu only) are left for review.

## 2026-10-21 – Layout and theme

Applied to all pages (22 at the time), following [`_templates/BRAND.md`](../../../_templates/BRAND.md) and [`STANDARDS.md`](../../../_templates/STANDARDS.md):

- **Theme:** `SunCulture.json` (colour-blind-tested chart palette, Arial, `#F5F6F4` page background, white cards with no border or shadow). Literal per-visual fonts and colours were removed so the theme applies. Conditional formatting, queries and visual-level filters are unchanged.
- **Header on every page:** SunCulture logo and accent line, page title, subtitle (`Kenya · PAYG · Portfolio snapshot` or `… · Vintage (month-end cohorts)`), and a *Data refreshed* card. The old upper-case title banners and the separate refresh card on Overview were replaced.
- **Canvas:** 1280 wide on every page (was 8 different sizes, up to 1650 wide). Long pages scroll vertically.
- **Filters:** at most 6 slicers per page, in one row under the header, ranked dates → region → county → product → status → RM/agent. **44 lower-priority slicers moved to the filter pane** as page filters (account ref, customer name, town, device ID, tranche, days late, …). The filter pane was hidden report-wide; it is now visible. No slicer had a saved selection, so moving them changes no numbers.
- **Vintage pages** keep their left-hand menu and tab buttons, scaled to the new width.
- **Lone score cards removed** from the top of the snapshot detail pages (PAYG Clients, Written Off Clients, Late PAYG Analysis, RM Performance, FPD Accounts, Summary, PTP Details, Turaco Clients), plus two cards on Overview that sat below the old canvas edge and were never visible.
- **Gaps closed:** after slicers moved out, each visual moves up until it meets the one above it (labels laid over buttons move with their button).
- **Titles:** "Chart 1:" / "Table 2:" prefixes removed. Bars coloured by their value (gradients) now use the theme colour, per `BRAND.md`. KPI card values set to 18 pt so they fit.

## 2026-10-21 – Consolidated prototype

- **Added** `PAYG Dashboard - Ke.pbip`, merging **PAYG Analysis** and **PAYG Overview** (Kenya). Calculation logic copied unchanged; follows items 6, 7, 12 and part of 3.1 of the [PAYG review](../payg_v1/review/2026-10-21_payg-dashboards-ke_review.md). Not carried over: **PTP** (hidden in the original; its measures needed a missing `payments` table) and **CRB Report** (national ID, DOB and income; should be a separate, restricted report).

| Change | Why | Effect on numbers |
|---|---|---|
| Kenya filter added in Power Query to `clients_snapshot` and `PAYG_clients`; `CH` (payments) limited to accounts in `PAYG_clients` | The originals loaded every country and filtered in the report | None expected: the report filters already limited visuals to Kenya |
| Removed unused tables: `Credit History`, `installment_payments` (duplicate), the IoT DirectQuery tables, 5 unused calendars and lookup tables, `credit_unit_economics` | Nothing used them | None |
| Auto date/time turned off; no auto-date tables (was ~234 across the two files); `.[Date]` DAX rewritten and date-hierarchy visuals pointed at real columns | Size; Desktop drops auto-date hierarchies when the setting is off, which broke *Churn Rates* on the first refresh | None |
| `jsf_mv[account_id]` cast to text in Power Query, and `Engineer Name` compares account IDs as text | On refresh the dataflow returned a whole number, which broke the *PAYG Clients* table | None |
| `jsf_mv` trimmed to the 4 columns used | Size | None |
| Removed objects in error: 7 `ptps` columns and 5 PTP/dispatch measures that depended on missing tables; `PAYG_clients[Discount Name]` (missing `discount_notes`); `% At Risk` (exact duplicate of `% Arrears`) | They could not calculate | None (they returned errors) |
| Removed broken references: filters on `collections[collection_id]` (*PTP Details*) and `expected_first_payment_year_month` (*FPD Rates*); next-of-kin fields that no longer exist (*Turaco Clients*) | They pointed at fields that no longer exist | None |
| Fixed 2 bookmarks that filtered on `company_region` instead of `companyRegion` | Their Kenya filter did nothing | None (the report-level Kenya filter already applies) |
| Renamed tables: `payg_clients` → `clients_snapshot`, `calendar` → `calendar_snapshot` | Both reports had tables with these names | None |
| Embedded custom visuals removed (heatmap, vdt) | Unused, ~10 MB | None |
| **Optimisation pass:** removed 80 measures, 147 calculated columns, 497 data columns, 3 user hierarchies, the remaining auto-date tables and 6 tables (`mart_cds_responses`, `aging_start`, `aging_end`, `sch`, `PAYG_clients3`, `Calendar_schedule_paid_date`) that no page, filter, bookmark or remaining calculation uses. Each Power Query table now ends with a *Columns used by the report* step, so only the needed columns load. | Size and refresh time | None: every field the report uses, and everything those fields depend on, is kept |
