# Changelog: Sales Dashboard - Ug

## 2026-11-24 (layout)

### Added
- **Daily Sales Tracker** page: month-to-date and quarter-to-date by Region → STL (sales, cash / PayG, last month, growth, targets, expected, variance, run rate, % achieved with status colours). 33 measures in `Calculations` (folder *Daily Tracker*), `SupervisorsNew[Tracker Region]`; `Targets[employee name]` and `[Department]` loaded again for STL targets.
- Daily Sales Tracker split into **Field Sales STLs** and **SCAs** tables (MTD and QTD each) by new `SupervisorsNew[STL Team]` (the STL's own department: UG Field Sales / SSC).
- Daily Sales Tracker **TSAs** table (MTD and QTD) by `SupervisorsNew[TSA field agents]`, filtered by new `SupervisorsNew[TSA Team]` = UG Telesales; `STL Month Target` / `STL Quarter Target` match TSA names in that table.
- Daily Sales Tracker **grand total** (MTD and QTD): one row per group plus the total, by new `SupervisorsNew[Tracker Group]`; all tracker tables now filter on it, and the target measures add STL/SCA and TSA targets per group.
- Daily Sales Tracker rearranged into four tables titled *Table 1: Field Sales STLs*, *Table 2: SCAs*, *Table 3: TSAs*, *Table 4: Grand total by group*, each with month-to-date and quarter columns side by side (was separate MTD and QTD matrices); unused title measures removed. The summary by group is Table 1 at the top, sized without a scrollbar.
- Every table and matrix titled "Table N: …" (numbered per page); the Refunds details table's hidden title shown.
- Navigation sidebar on every page (`nav.json`, sections Sales / Agents / Leads / iPos / Refunds); page order follows it.
- Template header on every page; `Calculations[Data Refreshed]` for its *Data as of* line.

### Changed
- All pages on the 1280-wide canvas (were 1280–2160 wide); content scaled evenly to fit beside the sidebar, fonts scaled with it.
- One filter row of at most 6 slicers per page, styled like ops v2; 14 other slicers moved to the filter pane as page filters with their selections. Filter pane made visible.
- Theme: `_templates/themes/sunculture.json` replaces the old SunCulture theme; hard-coded fonts, text colours, backgrounds, borders and shadows removed so it applies. Chart series colours kept.
- Visual titles: "Chart N:" / "Table N:" prefixes removed, "x" → "by", a few typos fixed; underline, italic and heading styles removed.
- Date slicers: slider hidden, date text 10 pt, so they fit the filter row.
- KPI cards: white, no outline or accent bar, values 16 pt bold, labels 9 pt; rows made taller (80 px, 104 px with a title) and the content below moved down.
- Tables and matrices: text 9 pt on the most scaled-down pages, 10 pt elsewhere.
- Sales Analysis trend: one `calendar2[Year Month]` axis (new column, sorted by `Year Month No`). iPos Sales trend: `calendar[MonthYear]`, now sorted by `YearMonthNo`. Monthly Sales matrix: `calendar2` Year → Month columns instead of daily dates.
- *Data as of* shows the date only (`accounts[Refresh_Time]` has no time part).
- Weekly Tracker (Field Sales / SCAs / TSAs) and LGAs & Super Agents (Lead generators / Super agents): their KPI cards sit in one scorecard panel with dividers. Each card keeps its own visual filter (lists of names on different columns), so they cannot yet be one card split by a team column.
- Sales Analysis: gap above the KPI cards removed. KPI cards with reference labels or titles made taller.
- Filter row slicers: responsive layout off (it collapsed date slicers into a funnel icon); date range slicers 250 px wide.
- Sales Overview: period slicer in the KPI card row. Monthly Sales matrix opens at Year → Month columns with rows expanded to products.
- Number formats: counts `#,0`, `Productivity` and `Avg_Days_to_Convert` `#,0.0`, percentages `0.0%` (were 2 decimals); `discountAmount`, `refundAmount` `#,0`; KPI card values in full; referral donut labels 1 decimal.
- Sales Details (was Sales Analysis): charts out of their groups and laid out two or three per row; Revenue removed from the KPI card.
- Monthly Sales: months with no or zero unit sales shaded light grey (`Calculations[Unit sales colour]`).
- Weekly Tracker and LGAs & Super Agents: tables resized to show their rows without vertical scrolling / to fill the page.
- Leads Analysis, iPos Sales, iPos Leads: visuals enlarged and re-laid out; iPos Sales chart of `accounts[status]` retitled *Sales by Account Status*.
- Trend axes: Leads Analysis uses `calendarNEW[MonthYear]` (now sorted by `YearMonthNo`); Refunds uses new `refunds[Refund Year Month]` (sorted by hidden `Refund Year Month No`), replacing `Refund Year`, `Refund Month`, `Refund Month No`.
- Refunds by reason and by supervisor: `Calculations[# Refunds]` and `[% of Refunds]` (share of all refunded accounts in the current selection); both tables sorted by the share, highest first.
- Refunds page: trend on its own full-width row with "Oct 25" labels and no scrollbar; reason and supervisor tables side by side; details table retitled *Refund details*; text slicers restyled like the other slicers.
- Font: Segoe UI throughout (template theme updated); visual titles 11 pt; axis and data labels, legends, table and matrix text and card labels 8 pt. Per-visual font overrides removed so the theme applies; KPI values and slicers keep their sizes.

### Removed
- Old page headers (text boxes and banner shapes), *Back* buttons and the separate *Last Refresh Time* card.

## 2026-11-24

### Added
- `.pbip` project (`Sales Dashboard - Ug(v2)`) from the latest `Sales Dashboard - Ug.pbix`: report copied as PBIR, model exported as TMDL.
- `calendar2[MonthNo, Month, Quarter, Day]` and `refunds[Refund Year, Refund Month No, Refund Month]` for the visuals that used auto date hierarchies.

### Changed
- Auto date/time turned off; 7 visuals moved from the auto date hierarchy to real Year / Quarter / Month / Day columns. The Sales Overview year slicer keeps its 2026 selection.
- Unused columns no longer loaded: each trimmed query ends with a *Kept used columns* step (`accounts` 143 → 30 source columns; also `leads_validation`, `refunds`, `vw_refunds`, `SupervisorsNew`, `Targets`, `refund_categories`).
- Two donut charts' slice colours repointed from old field names (`accounts[accountType]` → `sc_account_type`, `Customers[ReferralStatus]` → `leads_validation[Referral_status]`).
- `calendarNEW[Month]` sorts by `MonthNo`.
- `calendar` and `calendar2` start on 1 Jan 2020 when `accounts[Full_Deposit_Date]` is blank, so they no longer fail on an empty model.

### Removed
- 78 auto date tables and their 79 relationships.
- Unused tables `Customer survey`, `JSF`, `TSA/SCA`, `calendar3`; unused queries and parameters (`Dates Query`, `db_replica_server`, `db_replica`, `amt_db_server`, `amt_db`, `amt_new`).
- Broken calculated column `accounts[refundReason]` (referred to `refunds[accountId]`, which no longer exists).
- 16 unused measures: `accounts` (Repos Sold, Repossessions, sale_category, Total sales, Count of account_id for (Blank), Month on Month sales, # of refunds, # amount refunded), `Calculations` (Show Accounts, Target_per_Month, Measure, Target_per_Department, Sales_Vs_Target), `leads_validation` (Month on month leads), `SupervisorsNew` (Active Agents, Sales Agents).
- 11 unused calculated columns: `accounts` (current_month, month_sales, first_day_of_month, warranty_status, first_time_buyer, product_sub_title, Number of sales), `calendar` (Weekday(Groups), current_year1, IsLast30WorkDays), `refunds` (Reason for refund).
- 14 visual filters on fields that no longer exist (`Customers`, `Lead`, `basic` tables; `accounts[accountType]`, `sale_date_clickhouse`, `total_amount`).
- 9 unused custom visuals; two of them had paths over the Windows 260-character limit, which stopped *Save as → Power BI project* in Desktop.
- Q&A terms for removed objects.
