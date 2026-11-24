# Changelog: Sales Dashboard - Ug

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
