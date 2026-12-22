# Sales Dashboard - Ug

**Status:** in build. Not published yet. Changes are logged in [CHANGELOG.md](CHANGELOG.md).

`Sales Dashboard - Ug(v2).pbip` covers Uganda sales, leads, agents and refunds. It is built from the latest `Sales Dashboard - Ug.pbix` (kept in this folder locally, not committed); the earlier version and its review are in [`../v1_20261021/`](../v1_20261021/).

| | |
|---|---|
| Owner | BI team (TBC) |
| Audience | Uganda sales (TBC) |
| Data sources | Power BI dataflows (`accounts_mv`, `leads_tunda`, `vw_employees`, `refunds`, `refund_categories`, targets `Sheet1`) |
| Refresh | TBC |
| Workspace | not published |

## Pages

| Page | Main tables |
|---|---|
| Sales Overview - Ug | `accounts`, `Calculations`, `calendar`, `calendar2` |
| Sales Analysis - Ug | `accounts`, `Calculations`, `calendar`, `calendar2` |
| Refunds - Ug | `refunds` |
| Leads Analysis - Ug | `leads_validation`, `calendarNEW` |
| Monthly Sales Analysis - Ug | `accounts`, `Calculations`, `calendar2` |
| Weekly Sales Tracker - Ug | `accounts`, `leads_validation`, `Calendar L&S` |
| Sellling vs Working Agents | `accounts`, `leads_validation`, `Calendar L&S`, `Month on Month Leads + Sales` |
| LGAs/Super agents | `accounts`, `SupervisorsNew`, `Calendar L&S` |
| Ipos Leads Analysis - Ug | `leads_validation`, `calendarNEW` |
| Ipos Sales Analysis - Ug | `accounts`, `leads_validation`, `calendar` |

`SupervisorsNew` (agent → supervisor / department) is used as a slicer source on most pages. Custom visuals: *Text Filter* (2 visuals).

## Model

Import mode, TMDL. **13 tables, 49 measures, 13 relationships. Auto date/time is off.**

| Table | Type | Source | Notes |
|---|---|---|---|
| `accounts` | Fact | dataflow `accounts_mv` | Uganda only, de-duplicated on `account_id`, excludes *Insurance UG*, *TSR Uganda*, *UG AfterSales*, *UG Extra Items*. 30 source columns loaded (query ends with *Kept used columns*), plus 6 calculated columns. |
| `leads_validation` | Fact | dataflow `leads_tunda` | `companyRegionId = 3`. |
| `refunds` | Fact | dataflow `accounts_mv` | Uganda accounts with a refund date and no sale date. `Refund Year` / `Refund Month` replace the auto date hierarchy. |
| `vw_refunds` | Lookup | dataflow `refunds` | 3 columns; joins to `refunds[account_id]`. |
| `refund_categories` | Lookup | dataflow `refund_categories` | Used by DAX only. |
| `SupervisorsNew` | Dimension | dataflow `vw_employees` | Agent, supervisor, department. |
| `Targets` | Targets | dataflow, entity `Sheet1` | `period`, `target`. Relationships to `calendar` and `calendar2` are inactive; measures activate them. |
| `Calculations` | Measures | — | 30 measures. |
| `Month on Month Leads + Sales` | Calculated table | DAX | Leads and sales by `Year Month Sort`. |
| `calendar`, `calendar2`, `calendarNEW`, `Calendar L&S` | Date | DAX | Four date tables, each serving different pages (see below). |

### Date tables

| Table | Joined to | Used for |
|---|---|---|
| `calendar` | `accounts[date]` (both directions); `Targets[period]` via `MonthYear` (inactive) | Sales Overview, Sales Analysis, iPos Sales |
| `calendar2` | `accounts[sale_date]`; `Targets[period]` (inactive) | Year / Quarter / Month / Day slicers and matrix rows. `MonthNo`, `Month`, `Quarter`, `Day` replace the auto date hierarchy. |
| `calendarNEW` | `leads_validation[createdAt]` | Leads pages. `Month` sorts by `MonthNo`. |
| `Calendar L&S` | `accounts[sale_date]`, `leads_validation[createdAt]` | Weekly tracker, agents pages; `Year Month Sort` links to `Month on Month Leads + Sales`. |

## To review

- **Four date tables.** `STANDARDS.md` asks for one. They filter different fact columns, so merging them changes what some visuals show; it needs a page-by-page check.
- **Bidirectional relationships:** `accounts` ↔ `calendar`, `leads_validation` ↔ `accounts` (many-to-many on ID number), `refunds` ↔ `accounts`, `calendar` ↔ `Targets`.
- **Not yet on the template:** SunCulture theme, header layout and navigation sidebar (`_templates/BRAND.md`, `tools/sidebar_nav.py`).
- Page name *Sellling vs Working Agents* has a typo; renaming it is left for the layout pass.
