# Changelog: Sales Dashboard - Ke

## 2026-12-22

### Added
- **Sales Funnel** page, in a new sidebar section **PIPELINE** between Leads and Refunds, replacing the standalone *Sales Funnel* report ([review](../../sales_funnel/v1_20261221/README.md)). It reads this model's own `accounts_mv`; there is no connection to the Operations Dashboard - KE dataset.
  - Filter row: Sale Date, Region, County, Product, Account Type, Customer Type. Page filters: Kenya, no test customers.
  - 28 cards in 5 labelled rows, as in the standalone report: Progress, Exceptions, two Pending rows, Missing data.
  - The 6 Progress cards (Unit Sales, CDS Done, Dispatched, Scheduled, Installed, Active) are display-only. Every other card opens its detail page.
  - Cards have no tile border, on the overview and the detail pages.
  - Four long names have a short card label on the overview: *Repo Pending: Pre-Install*, *Repo Pending: Post-Install*, *Not Ready to Install*, *Assign. Pending (DD)*. The detail pages and the card tooltips keep the full stage name.
  - Two cards the standalone report did not have: *Repossessed* and *Dispatch Missing*.
  - The standalone report's "Pending Refund" card is not carried over; refunds are on the Refunds page.
- **22 hidden detail pages**, one per stage card. Each has the same filter row, a Back button, a card with Units, `# Customers` and `# Accounts`, an *Account Status* page filter in the Filters pane, units by product and by region, and *Table 1: <card>: accounts*. The table's columns come from the stage's old detail page (minus Ops-only fields), or a default set for cards that had no page.
- The overview and detail pages are generated from [`funnel_pages.json`](funnel_pages.json) by `_scripts/card_pages.py`; change cards or table columns there and rerun it, then `sidebar_nav.py`.
- Calculated columns on `accounts_mv` (folder *Sales Funnel*):
  - `Funnel Stage`: `funnel_status` for units (Category = Unit) with a sale date.
  - Hidden sort column `Funnel Stage Order`.
  - Progress flags (TRUE / FALSE): `Is Unit Sale`, `Is CDS Done`, `Is Dispatched`, `Is Scheduled`, `Is Installed`, `Is Active`. Each progress measure sums units where its flag is TRUE.
- 8 measures in `_Measures` (folder *Sales Funnel*): `Funnel Units`, `Funnel Card Units` (0 instead of blank), `Funnel Unit Sales`, `Funnel CDS Done`, `Funnel Dispatched`, `Funnel Scheduled`, `Funnel Installed`, `Funnel Active`.
  - All are sums of units on `[# Unit Sales]` (Category = Unit; quantity 0 counts as 0).
  - Filters are wrapped in `KEEPFILTERS`, so the slicers and the card filters apply.
- Sidebar icon `filter` in `_templates/assets/nav-icons/`.

The first build the same day used a stage table plus one drill-through page. After the first refresh, the user chose the card view instead, which allows a different table for each card.

### Changed from the standalone report
- Card labels match the `funnel_status` value they count:
  - "Unsynced JSF" is now *Installment Date Pending*.
  - "Dispatch On Hold" is now *On Hold*.
  - "Repo Pending (Before/After Installation)" are now *Repossession Pending (before installation)*, which still counts *Repossession Pending* plus *Repossession Pending before Installation*, and *Repossession Pending (after installation)*.
- Every stage counts units only (Category = Unit) with a sale date. In the standalone report:
  - Only Unit Sales filtered on Category. The other cards relied on a report-wide product exclusion (AfterSale, Installation, Training …) and still counted add-ons. In Assignment, Dispatch and Installation Pending, add-ons were 144 of 2,481 units on 22 Dec.
  - CDS Score Pending and Installation Pending (Cash Not Ready) also counted accounts with no sale date.
- Plain filtered sums replace `ALLSELECTED` in `count_sales_funnel`.
- Fields from Ops-only tables are replaced or dropped:
  - JSF engineer comes from `accounts_mv[jsf_engineer]`.
  - Repossession date comes from `accounts_mv[repossessionDate]`.
  - Preferred engineer, schedule status, `Home3` comments and the leads filters are not carried over.

## 2026-12-11

### Added
- Performance Tracker: *Table 2: SSC performance by RSM and associate* and *Table 3: Telesales performance by team lead and agent*, as on the sheet. Both show Leads, Unit Sales, Selling Agents, Productivity, Add-ons and R&E Units.
- `vw_employees[Tracker Team]` (Field Sales / SSC / Telesales) and measure `PT Add-ons (TV + DD)`.

### Changed
- Performance Tracker filter row is now Month / Region / RSM / Supervisor / Agent. The Date range slicer was removed; several months can be selected.
- The hidden month-to-date page filter, which blocked earlier months, is replaced by a Month dropdown (`calendar[Tracker Month]`, default "This month", rolling).
- The page's Field Sales filters (STL department, agent not SSC) are replaced by a Team page filter (the three teams). The totals card covers all three teams; Table 1 is filtered to Field Sales.
- Performance Tracker layout:
  - The filter row fills the page width.
  - Tables 2 (SSC) and 3 (Telesales) sit side by side under Table 1, in a stepped layout (people indented under their RSM / team lead).
- `Tracker RSM` uses the supervisor for SSC and Telesales staff, who report straight to their RSM or team lead.
- New calculated column `vw_employees[Tracker Region]`: RSM → region, copied from the Daily Sales Tracker sheet's *Employee Mapping*; unmapped RSMs show as "(No region)".

## 2026-12-10

### Added
- **Performance Tracker** page (MVP of the manual *Daily Sales Tracker* Google Sheet), under Sales in the sidebar: filter row Date / STL Department (default Field Sales + STL) / RSM / STL, a totals card, and *Table 1: Field Sales performance by RSM and STL* with RSM subtotals. Opens at month to date.
- 10 measures in `_Measures` (folder *Performance Tracker*): `PT Leads`, `PT Working Agents`, `PT Unit Sales`, `PT Selling Agents`, `PT Total FSAs`, `PT Productivity (Selling)`, `PT Add-ons (TV)`, `PT R&E Units`, `PT iPos Units`, `PT Recruitment`.
- Calculated columns `vw_employees[Tracker RSM]`, `[Tracker STL]`, `[STL Department]`, hidden `[Created Date]`; `leads_tunda[Created Date]` (hidden).

### Changed
- **Refunds page rebuilt on `accounts_mv`.** It previously used the `refunds` dataflow, which holds every update to a refund as a new row (46,365 rows, 19,364 refunds) and covers Uganda and Côte d'Ivoire too. Units were also summed over all of a customer's accounts, so the page showed about 3–7× the real refunded units. Every visual now uses the new columns `accounts_mv[Refund Date]`, `[Refund Month]`, `[Sale Month]` and `[Refund Reason]`, and measures `[Refunded Units]` (Category = Unit) and `[Refund Amount]`, joined by an inactive `Refund Date` → `calendar` relationship. The details table drops *Note*, *Full Refund Sale Date* and the duplicate refund sale date. The cohort table is now refund month × month the account was created (`accounts_mv[Account Month]`, from `createdAt`), because most refunded accounts never get a sale date. `Refund Reason` groups the 1,175 distinct `reason_for_refund` values into 27 standard reasons plus "Other (free text)" and "(not recorded)"; the details table shows the raw text. *Refunded Units by Region* uses `accounts_mv[Refund Region]`, which labels refunds before installation (no region yet) "Before installation". That chart and *Refunded Units by Department* no longer hide accounts without a region.
- Removed tables `refunds`, `refund_categories`, `vw_refunds` and measures `refund_units`, `refund_amount` (replaced by `[Refunded Units]` and `[Refund Amount]`).
- Renamed `Migrated Leads % of Total` → `Leads % of Total` and `Migrated Leads Value + %` → `Leads Value + %` (they show each lead source's share of all leads; nothing to do with migration). Used as the data label on the Lead Details lead-source chart.

### Fixed (after checking November against the sheet)
- `PT Leads`, `PT Working Agents`, `PT Total FSAs` and `PT Recruitment` read the period's dates before the `leads_tunda` ↔ `accounts_mv` link was cut. The STL row filter therefore narrowed the dates to days with sales, and leads came out about 3× too low. The date list is now taken with the link cut.
- Performance Tracker page filter: the agent's own department is not SSC. SSC associates who report straight to an RSM are left out; the sheet reports them in its separate SSC block.

## 2026-11-27 (layout)

### Added
- `_Measures` table holding all 36 measures in display folders (Sales, Agents, Leads, Refunds, Targets, Report). It replaces `basic`; the 8 `leads_tunda` and 3 `Department Forecasts` measures moved into it. Report references and Q&A terms repointed; stale formatting for a removed `Same_day` measure dropped.
- `basic[# Unit Sales]` (was `# Sales Units`): units where `accounts_mv[Category] = "Unit"`, the base for all unit-sales figures. The Sales Overview period measures, moving averages, `Actual DRR` and `variance_department` now build on it, as do the Unit Sales charts, Department Unit Sales vs Target and STL Overview (e.g. YTD 14,929 → 13,640). `[# Sales]` stays as all categories; the Sales Details *Sales Summary* card shows both (`# Sales` just before `# Unit Sales`).
- `basic[Refunded Units]`: refunded units by refund date. `refund_units` on a `calendar` axis follows the customer's sale date instead (e.g. Jul 2026: 528 vs 2,392 refunded that month).
- Navigation sidebar on every page (`nav.json`, sections Sales / Leads / Refunds); page order follows it.
- Template header on every page, with *Clear filters* on the analysis pages; `basic[Data Refreshed]` for its *Data as of* line.

### Changed
- Theme: `_templates/themes/sunculture.json` replaces the old custom theme. Hard-coded fonts, text colours, backgrounds, borders and shadows removed so it applies; chart series colours kept.
- All pages on the 1280-wide canvas (were 1830–2500 wide); content scaled evenly to fit beside the sidebar.
- One filter row of at most 6 slicers per page, styled like Ug Sales v2; 30 other slicers moved to the filter pane as page filters. Filter pane made visible.
- KPI cards: white, no outline or accent bar, values 16 pt bold in full, labels below; rows at least 80 px tall.
- Visual titles: "Chart N:" prefixes removed, "x" → "by", typos fixed; tables and matrices numbered "Table N:" per page.
- Lead Details (was Leads Analysis) re-laid out (it was scaled to 41%): source and department charts side by side, trend full width, the two tables side by side below.
- Sales Overview re-laid out: period slicer at the left of the KPI row; the 10 KPI tiles beside it, titled *Unit Sales* with short labels (Today, Yesterday, …); 30-day chart and Table 1 full width; target KPI, category pie and product chart in one row.
- KPI cards with a title are 104 px tall so their values are not clipped.
- STL Overview: the single *Units Sold* card removed; the supervisor chart and STL Summary table fill the page.
- STL Overview opens at year to date (page filter on `calendar[Date]`, rolling; change it in the filter pane). STL Summary matrix in stepped layout, opening at Supervisor → Employee with +/− to drill to lead source, product, customer and account; row subtotals on; stale column widths and colours from an older model removed.
- Sales Details (was Sales Analysis) re-laid out: the summary card renamed *Sales Summary* and keeps its 6 counts; the Total Price, Total Paid and Deposit Amount tiles removed; trends 2 per row (they were too short to draw); donuts 2 per row so their legends fit; bar charts 2–3 per row; Table 1 full width.
- Sales Details trend charts show month on month (`calendar[MonthYear]`, was daily) for a rolling last 6 months to date (visual filter on `calendar[Date]`; widen it in the chart's filter pane). Retitled *Monthly Unit Sales* / *Monthly Customer Acquisition (Last 6 Months)*.
- Sales Details donuts: old per-slice colours removed so they follow the theme order (SUBSCRIPTION and PAYG were the same green); Customer Type and Gender use `basic[# Accounts]` (same values as the count of `customerId` they used, now formatted `#,0`).
- Donut and pie legends at the right without a legend title (template theme updated), so they no longer overflow.
- Refunds trend: the dual-axis line chart (amount and units on a Year → Month → Date axis) replaced by *Refunded Units by Month (Last 12 Months)*, a column chart by `calendar[MonthYear]` with the refund amount in the tooltip.
- Sales Details filter row: Sale Date, Department, RSM, Supervisor, **Employee** (`accounts_mv[employee_name]`), Product; Region moved to the filter pane. Lead Details filter row: Lead Created, Department, Supervisor, **Employee** (`leads_tunda[Agent_Name]`), Lead Source, Lead Category; Lead Converted moved to the filter pane.
- Labels "Sales Supervisor" → "Supervisor" and "Sales Agent" → "Employee" on all pages (slicers, table columns, titles), since some sales are made by people outside the sales departments.
- `accounts_mv[totalprice]`, `[Total_Paid]`, `[downpayment_amount]` formatted `#,0`.
- Number formats: counts `#,0`, percentages `0.0%` (19 measures; were `0`, `0.00%` or unset).

### Removed
- Old page titles and banners, and the separate *Last Refresh Time* card.
- 4 measures referenced only by empty filter-pane entries: `sales_moving_average_7_days`, `sales_moving_average_30_days`, `Daily_target`, `Symbol Dep` (the last returned icon URLs on an external site), with those empty filters; then the `daily_target` calculated table and its 2 relationships, no longer used. Likewise the calculated column `Department Forecasts[Current Year]` (only in an empty filter on Sales Overview Table 1).

## 2026-11-27

### Added
- `.pbip` project (`Sales Dashboard - Ke(v2)`) from the latest `Sales Dashboard - Ke.pbix`: report copied as PBIR, model exported as TMDL.
- `leads_tunda[Created Month]` (sorted by hidden `Created Month No`) for the Leads Analysis trend, which used the auto date hierarchy.

### Changed
- Auto date/time turned off. Sales Overview period slicer moved from the `calendar[Date]` auto hierarchy to `calendar[Year]` → `[Month]` → `[Date]`; its 2026 selection is kept. Leads Analysis trend moved to `leads_tunda[Created Month]`.
- `calendar` starts on 1 Jan 2020 when `accounts_mv[sale_date]` is blank, so it no longer fails on an empty model (the `.pbip` opens without data).
- `leads_tunda[Leads Conversion (Same Day)]` compares `INT()` of the two dates instead of their auto-date `.[Date]` (both columns carry a time part; the result is unchanged: 16,247).

### Removed
- 59 auto date tables and their relationships.
- 12 unused tables: `Customer`, `Customer Data Survey`, `Inactive accounts`, `actual_targets_sales_revenue1`, `stl_targets`, `weekly_targets`, `rsm_targets`, `telesales_targets`, `supervisors`, `calendar2`, `analysis_type`, `product_subtitle_rank`, and their 12 relationships.
- Unused queries and parameters: `Dates Query`, `amt_new`, `Rangestart`, `RangeEnd`, `Errors in accounts`, and the empty *Query Errors* group.
- 3 unused measures: `accounts_mv` (% Difference Vs Budget, % Difference Vs YTD(Previous Year)), `target` (Units Target YTD).
- 13 unused calculated columns: `accounts_mv` (inactivation_date, product_name, product_sub_title, region_sales, Flash category, region_code), `leads_tunda` (units_purchased, lead_to_sale_duration, age_lead, first_day_of_month_sales), `target` (Current Year's Date, current_year_month_before), `calendar` (unique).
- 15 empty visual filters on fields that no longer exist (`Lead`, `employees` and `measures_table` tables; `accounts_mv[company_region]`), and one sort on the missing `basic[#leads]`.
- 7 packaged and 8 registered custom visuals; none were used on any page.
- Q&A terms for removed objects.
