# Sales Dashboard - Ke

**Status:** in build: model cleanup and first layout pass done. Not published yet. Changes are logged in [CHANGELOG.md](CHANGELOG.md).

`Sales Dashboard - Ke(v2).pbip` covers Kenya sales, leads, STLs and refunds. It is built from the latest `../Sales Dashboard - Ke.pbix` (local only, not committed). The earlier version and its review are in [`../v1_20261019/`](../v1_20261019/).

| | |
|---|---|
| Owner | BI team (TBC) |
| Audience | Kenya sales (TBC) |
| Data sources | Power BI dataflows (`accounts_mv`, `leads_tunda`, `vw_employees`, `sales_targets_ke`) |
| Refresh | TBC |
| Workspace | not published |

## Pages

| Section | Page | Main tables |
|---|---|---|
| — | Sales Overview | `accounts_mv`, `_Measures`, `calendar`, `Department Forecasts`, `target` |
| Sales | Sales Details | `accounts_mv`, `_Measures`, `calendar`, `leads_tunda` |
| Sales | STL Overview | `accounts_mv`, `_Measures`, `calendar` |
| Sales | Performance Tracker | `vw_employees`, `leads_tunda`, `accounts_mv`, `_Measures` (folder *Performance Tracker*), `calendar` |
| Leads | Lead Details | `leads_tunda`, `_Measures` |
| Refunds | Refunds | `accounts_mv` (folder *Refunds*), `_Measures`, `calendar` |

Every page is 1280 wide (taller pages scroll) with the template layout: the navigation sidebar on the left (drawn by `_scripts/sidebar_nav.py` from [`nav.json`](nav.json); update it and rerun the tool after adding, removing or renaming a page), a header with the title, `Kenya · <section> · <page>` and *Data as of* (`_Measures[Data Refreshed]`, from `accounts_mv[refresh_time]`), then one row of at most 6 slicers. Other filters are page filters in the filter pane. Sales Overview has no separate filter row; its period slicer sits at the left of the KPI row. Fonts and colours come from the theme (`_templates/themes/sunculture.json`); chart series colours are kept. No custom visuals.

## Model

Import mode, TMDL. **8 tables, 42 measures, 40 calculated columns, 10 relationships. Auto date/time is off.**

| Table | Type | Source | Notes |
|---|---|---|---|
| `accounts_mv` | Fact | dataflow `accounts_mv` | 145 source columns, 13 calculated. |
| `leads_tunda` | Fact | dataflow `leads_tunda` | `companyRegionId = 1`. `Created Month` (sorted by hidden `Created Month No`) replaces the auto date hierarchy on `leads.createdAt`. |
| `vw_employees` | Dimension | dataflow `vw_employees` | Joined to `leads_tunda[agentId]`. Agent → STL (`supervisor_name`) → RSM (`rsmName`) for the Performance Tracker: `Tracker Team`, `Tracker RSM`, `Tracker STL`, `Tracker Region`, `STL Department` (department on the STL's own record), hidden `Created Date`. |
| `target` | Targets | dataflow `sales_targets_ke` | Joined to `accounts_mv[first_day_of_month]`; links to `calendar` are inactive. |
| `Department Forecasts` | Calculated table | DAX | Unit targets by department; joined on `accounts_mv[unique_departement]`. |
| `sub_catogorySortTable` | Calculated table | DAX | Sort order for forecast sub-categories. |
| `_Measures` | Measures | — | All 42 measures, in display folders Sales, Agents, Leads, Refunds, Targets, Performance Tracker, Report. Holds no data. |
| `calendar` | Date | DAX | `CALENDAR(MIN(accounts_mv[sale_date]), end of this month)` with Year, Month (sorted by `MonthNo`), MonthYear, weeks, working days. Joined to `accounts_mv[date]` (both directions); `accounts_mv[Refund Date]`, `leads_tunda` and `target` links are inactive. |

### Unit sales vs sales

| Measure | Counts | Used for |
|---|---|---|
| `[# Unit Sales]` | `SUM(accounts_mv[units])` where `accounts_mv[Category] = "Unit"` | Every figure reported as unit sales or units bought: the Sales Overview card (period measures `sales_today` … `sales_last_year`, `units_ytd`, `Actual DRR`), Unit Sales charts, Department Unit Sales vs Target (`variance_department`), STL Overview |
| `[# Sales]` | `SUM(accounts_mv[units])` across all categories (Unit, Service, Add-On, Financial Service) | Sales by Category, the Sales by Department / Product / Region / Lead Source charts, and the `# Sales` tile on the Sales Details summary card |

New unit-sales measures should build on `[# Unit Sales]`, not repeat the category filter.

### Performance Tracker

Replaces the manual Google Sheet *Daily Sales Tracker - (H2)2026* (month tabs built from an `Export` download and a hand-kept `Employee Mapping`). Like the sheet, it has three team tables, split by `vw_employees[Tracker Team]` (from the employee's HR record):

| Table | Team | Rows |
|---|---|---|
| 1 | Field Sales: agents under an STL whose own department is Field Sales or STL | RSM (`rsmName`) → STL |
| 2 | SSC: own department SSC | RSM (the associate's supervisor) → SSC associate |
| 3 | Telesales: own department HQ Tele Sales | Team lead (supervisor) → agent |

The totals card covers all three. Filter row: Month, Region, RSM, Supervisor (`Tracker STL`), Agent (`employee_name`). Region is `vw_employees[Tracker Region]`, a hand-kept RSM → region list copied from the sheet's *Employee Mapping*; RSMs not on it show as "(No region)", and it needs updating when RSMs change. The Month dropdown (`calendar[Tracker Month]`) opens on "This month", a label that moves to the new month at each refresh; any earlier month, or several months, can be picked. The period applies per source: leads by lead creation date, sales by sale date, recruitment by employee creation date. Leads and sales are attributed to the agent, and every measure switches off the `leads_tunda` ↔ `accounts_mv` link so a date filter on one does not restrict the other.

| Measure | Definition | Sheet column |
|---|---|---|
| `PT Leads` | unique customer phone numbers (`leads_tunda[mobilePhone]`) on leads created in the period | Leads |
| `PT Working Agents` | agents with a lead created in the period | Working Agents |
| `PT Unit Sales` | `[# Unit Sales]` in the period by the agents in context | Sales (the sheet excludes a product list instead, e.g. Direct Drip) |
| `PT Selling Agents` | agents with a unit sale | Selling Agents |
| `PT Total FSAs` | agents with a lead or a unit sale | Total FSA's |
| `PT Productivity (Selling)` | Unit Sales ÷ Selling Agents | Productivity (Selling Agents) |
| `PT Add-ons (TV)` | units of TV / TV Refurbished | Addons (Field Sales) |
| `PT Add-ons (TV + DD)` | units of TV / TV Refurbished / Direct Drip | Addons (SSC, Telesales) |
| `PT R&E Units` | unit sales from Refer & Earn leads | R&E Units |
| `PT iPos Units` | unit sales from iPos / Stockist leads | iPos |
| `PT Recruitment` | employees created in the period under the STL | Recruitment |

Checked against the sheet's November 2026 tab: all-STL totals within 1–3% (leads 10,585 vs 10,484, unit sales 532 vs 529, selling agents 306 vs 297). Remaining differences come from agents mapped to a different STL in HR than in the sheet's *Employee Mapping*, and from a few STL names spelled differently.

Not yet in the model (sheet inputs): leads / sales / working / selling agent targets, STL / SSC location, the activity counts and Telesales *Upgrade*. These need a maintained targets and org-mapping source (a dataflow) before % Ach, variances and DRR can be added.

### Refunds

The Refunds page reads refunds from `accounts_mv` (one row per account), not from the `refunds` dataflow. That dataflow keeps every update to a refund as a new row, so it repeats refunds, and it covers all countries.

| Object | Definition |
|---|---|
| `accounts_mv[Refund Date]` | date part of `RefundDate`; inactive relationship to `calendar[Date]` |
| `accounts_mv[Refund Month]`, `[Account Month]` | first day of the refund month / of the month the account was created (`createdAt`). The cohort table uses the account month because only about 13% of refunded accounts have a sale date. |
| `accounts_mv[Refund Reason]` | grouped `reason_for_refund`: the 27 standard reasons (used on 25+ refunded accounts) as recorded, other typed text as "Other (free text)", blank as "(not recorded)". The details table shows the raw text. Add new standard reasons to the list in the column. |
| `accounts_mv[Refund Region]` | `region` of a refunded account, or "Before installation" when blank (region is filled at installation) |
| `[Refunded Units]` | units with Category = Unit on accounts with a refund date, by refund date |
| `[Refund Amount]` | `refundAmount` on accounts with a refund date (all categories), by refund date |

Known gaps in the source:
- `RefundDate` is usually a few days before the refund is paid, so it may be the request date.
- Most refunds dated May–Aug 2026 have no amount or reason in `accounts_mv` (3–5% filled against 75–95% in other months).
- About 2,000 refunds are dated January 2026; some of them are older refunds re-dated on 11 Jan 2026.
- Refund status (pending / rejected / voided) and the refund note are not in `accounts_mv`.

## To review

- **222 data columns are loaded but unused** (no visual or DAX uses them; mostly `accounts_mv` and `leads_tunda`). Trimming them needs a *Kept used columns* step in each query, as on Ug Sales v2.
- **Bidirectional relationships:** `accounts_mv` ↔ `calendar`, ↔ `Department Forecasts`, ↔ `target`, ↔ `leads_tunda` (`STANDARDS.md` asks for single direction unless needed).
- **Leads trend** (Lead Details) groups by month name only, so the same month of different years is added together (as before the cleanup). A Year-Month axis would read as a real trend.
- **Hard-coded holidays** in `calendar[IsWorkingDay]`: Good Friday / Easter / Eid are fixed to 2025 dates and apply to the current year.
