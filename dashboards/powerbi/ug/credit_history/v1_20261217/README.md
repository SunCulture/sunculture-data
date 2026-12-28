# Credit History - Ug

## Table of Contents

- [Overview](#overview)
- [Review](#review)
  - [Review - v1_20261217](#review---v1_20261217)
    - [Findings](#findings)
    - [Standards check](#standards-check)
    - [Model](#model)
    - [Open Questions](#open-questions)
    - [To Do](#to-do)
- [Resources](#resources)

## Overview

Monthly credit performance of the Uganda PAYG book: credit history, collection officer performance, receivables aging, amortisation, wallet installment payments (by month, region and account), outstanding receivables, unit economics, MFR, and retention, attrition and reactivation by cohort.

| | |
|---|---|
| Project | `Credit History - Ug.pbip` (report in PBIR, model in TMDL) |
| Source file | `Credit History - UG.pbix` (same folder; kept locally, not committed) |
| Owner | BI team (TBC) |
| Audience | Credit, collections, finance |
| Data sources | Power BI dataflows in workspace `6b82f3d7…`: `vw_credit_schedule` (live, `9f956b30…`) plus a monthly snapshot (`c0688259…`), `installment_payments` (`ba27ca22…`), `installment_schedules` (`ac0db57c…`), `accounts_mv` (`e6f716db…`) |
| Refresh | TBC |
| Workspace | not published from this project |

Change history: [CHANGELOG.md](CHANGELOG.md).

# Review

Status values: **Done** (fixed in the `.pbip`, see CHANGELOG) · **Open** (not yet fixed) · **Decision** (needs an answer from the owner).

## Review - v1_20261217

Contributors: Rodgers · Reviewed: 2026-12-17 · Source: `Credit History - UG.pbix`

### Findings

1. **Pages**: 13 (8 shown, 5 hidden), all 1920 × 1080
	1. Monthly Credit History: 33 visuals, 13 slicers
	2. Collection Officer Performance: 33 visuals, 13 slicers
	3. Receivables Aging Monthly: 34 visuals, 11 slicers
	4. Amortization Schedule: 32 visuals, 11 slicers
	5. Wallet Installment Payments: 28 visuals, 6 slicers
	6. Outstanding Receivables: 31 visuals, 8 slicers
	7. Credit & Unit Economics: 26 visuals, 5 slicers
	8. MFR Analysis: 31 visuals, 8 slicers
	9. Glossary (hidden): 37 visuals. Status: **Done** (deleted: the sidebar replaces it, along with the 12 "Glossary" buttons on the other pages)
	10. Cohort Status (hidden): 30 visuals, 9 slicers
	11. Aging Monthly (hidden): 28 visuals, 7 slicers
	12. FPD Analysis (hidden): 27 visuals, 2 slicers
	13. PAR 30 Over Time (hidden): 23 visuals, 3 slicers

	The Glossary was the only page using `_Measures[Greeting]` (deleted) and `_Measures[Last refreshed]` (now the header's "Data refreshed" card, in EAT).

	Most of each page's visuals were chrome: a 1920 × 150 header, a slide-out filter pane of slicers opened and closed by bookmarks, and page buttons. The content is 1–5 tables or charts per page.

	Recommendation: decide on the 4 remaining hidden pages (Status: **Decision**). Redesign to `BRAND.md`: 1280 × 720, sidebar, header, ≤ 6 slicers per page (Status: **Done**: 10–13 visuals per page plus the sidebar; 32 slicers moved to the filter pane)

2. **Tables**
	1. Count: 60 (7 data tables + 53 hidden auto date/time tables)
	2. Model size: 190.5 MB in memory (pbix 52 MB on disk). Auto-date tables: 9.5 MB.
	3. Largest: `installment_schedules` 146.6 MB (77% of the model, 2.49M rows, **all countries**). It feeds only two lookups, `CH[expected_date]` and `CH[payment_sequence]` (`RELATED()`). Then `accounts_mv` 21.1 MB, `CH` 7.0 MB, `schedule` 6.1 MB.
	4. Unused: 49 of the 53 auto-date tables; the other 4 were used through Year → Month date hierarchies on 13 visuals.
	5. Broken: none in the model.
	6. Recommendations: turn auto date/time off and point the 13 visuals at real month columns. Status: **Done**. Bring `expectedDate` and `paymentSequence` into `CH` in Power Query (or upstream) and drop `installment_schedules`, or at least filter it to Uganda. Status: **Open**

3. **Relationships**
	1. Count: 56 (4 between data tables, 52 to auto-date tables)
	2. Issues: `calendar3[EndofMonth]` → `schedule[end_month]` is many-to-many and filters both ways; there is no single marked Date table.
	3. Recommendation: remove auto-date relationships (Status: **Done**); replace `calendar3` with one Date table, one-way, many-to-one (Status: **Open**)

4. **Measures**
	1. Count: 63 (58 on `schedule`, 2 on `CH`, 1 on `installment_schedules`, 2 on `Last Refresh1`)
	2. Unused (6): `schedule[%collection_rate unit]`, `schedule[deposit_amount]`, `schedule[Amount Due]`, `CH[%collected]`, `CH[total_amt_paid]`, `installment_schedules[total_expected_amount]`
	3. Broken: none
	4. Other: no measure has a description; 12 have no format string (`expected_amount_cum`, `average_credit_period`, `average_monthly_revenue_user`, `average_total_expected_revenue`, `effective_credit_period`, `outstanding_receivables`, `outstanding_receivables_growth_rate`, `remaining_credit_period`, `repossession_rate`, `write_off_rate`, `Greeting`, `Last refreshed`); 5 divide with `/` instead of `DIVIDE()` (`% Repaid`, `% PAR15`, `% PAR60`, `% PAR90`, `% PAR120`).
	5. Recommendation: delete the unused 6 and move the rest into `_Measures` with display folders (Status: **Done**). Add descriptions and format strings, and switch to `DIVIDE()` (Status: **Open**)

5. **Calculated Columns**
	1. Count: 39 (27 on `schedule`, 12 on `CH`; auto-date table columns not counted)
	2. Unused (10): `schedule[aging_movement_sort]`, `schedule[Total Sequence]`, `schedule[>90_>90]`, `schedule[>90_<90]`, `schedule[<90_>90]`, `schedule[Amount Due Column]`, `CH[amt_paid_advance]`, `CH[amt_paid_arrears]`, `CH[amt_paid_current]`, `CH[end_of_month]`
	3. Broken: none
	4. Other: row-by-row `CALCULATE` in `schedule[month_installment_paid]`, `schedule[first_status_change]` and `schedule[actual_payment_allocated]`; month keys built with `FORMAT(date, "yyyymm")` in `schedule[month_year_no]`, `schedule[current_month_before]` and `CH[Month Year]`.
	5. Recommendation: delete the unused 10 (Status: **Done**). Move the row-by-row logic and month keys upstream or to a Date table (Status: **Open**)

6. **Data Columns**
	1. Count: 282 imported
	2. Unused: 202 (205 after the cleanup and layout: `calendar3[Date]` was only used by a date hierarchy, `schedule[paid_date]` and `accounts_mv[companyRegion]` only by visuals or bookmarks removed in the layout pass; the list below predates those two). By table: `accounts_mv` 137 of 141, `schedule` 17 of 73, `CH` 17 of 27, `installment_schedules` 17 of 20, `calendar3` 15 of 17.
	3. `accounts_mv` loads personal data that no visual uses: phone numbers, next-of-kin name and phone, referral name and phone, national ID photo, credit score. After the layout pass the report reads none of its columns directly (calculated columns on `schedule` use it through `RELATED()`).
	4. Recommendation: keep only the columns the report needs (Power Query `Table.SelectColumns`), starting with the personal data in `accounts_mv`. Status: **Open**

<details><summary>Unused data columns by table (203)</summary>

- `accounts_mv` (137): `_generated_at`, `account_balance`, `accountRef`, `accountType`, `actual_balance`, `arrears`, `assigned_by_name`, `available_balance`, `boqcreatedAt`, `boqdate`, `cash_value`, `category`, `cds1_date`, `cds2_date`, `comment`, `country_name`, `createdAt`, `creditCheck`, `creditCheckCustomer`, `creditCheckStatus`, `creditScore`, `creditScoreDate`, `customer_name`, `customer_preferred_date`, `customer_preferred_schedule_type`, `customer_preferred_status`, `customerId`, `customerType`, `customerTypeId`, `customerWalletIsMigrated`, `days_late_current`, `Department_name`, `device_id`, `deviceId`, `discountAmount`, `discountCode`, `discountContext`, `discountName`, `dispatchDate`, `District`, `dob`, `documentType`, `downpayment_amount`, `employee_createdAt`, `employee_gender`, `employee_id`, `employee_identificationNumber`, `employee_name`, `employee_phoneNumber`, `employee_status`, `employeePrimaryRole`, `end_date`, `engineer_recommendation`, `expected_number_of_payments`, `expected_payment_amount`, `expected_payments_number`, `externalId`, `first_payment_date`, `Full_Deposit_Date`, `fullDepositDate`, `funnel_status`, `gender`, `gps`, `has_signed_carbon_form`, `identification_number`, `installment_amount`, `installment_date`, `jsf_completed_date`, `jsf_date`, `jsf_engineer`, `jsf_id`, `jsf_status`, `jsf_type`, `jsfDate`, `kyc_status`, `last_modified`, `last_payment_date`, `last_updated_at`, `lastPaymentAmount`, `latitude`, `leadCreatedAt`, `leadId`, `LeadSource`, `longitude`, `nationalIdFrontPic`, `netsuite_account_id`, `Next_of_Kin_Name__c`, `Next_of_Kin_Phone_Number__c`, `outcome_reason`, `parentAccountId`, `parish`, `payg_contract1`, `payg_contract_number`, `payplan_id`, `phoneNumber`, `PowerBI_balance`, `premise_id`, `product`, `productId`, `productQty`, `Referral_ID__c`, `Referral_Name__c`, `Referral_Phone_Number__c`, `referralType`, `refundAmount`, `RefundDate`, `Region`, `region 1`, `repossession_amount`, `Repossession_created_at`, `Repossession_type`, `repossessions_reason`, `RSM`, `RSM_id`, `sale_date`, `Sales_channel`, `salesAgents`, `salesOrderNumber`, `state_type`, `status`, `subcounty`, `supervisor_id`, `supervisor_name`, `ticket_comment`, `ticket_number`, `total_number_payments`, `Total_Paid`, `total_payment_minus_deposit`, `Total_Price`, `town`, `tranche`, `updatedAt`, `village`, `warranty_card_pic`, `warranty_expiry_date`, `writeOffReason`, `writeoffs_amount`
- `schedule` (17): `_generated_at`, `aging_current`, `aging_current_index`, `aging_paid_parent`, `aging_previous`, `classification`, `collections_due`, `days_late_previous_month`, `days_to_pay`, `has_schedule`, `month_installment_payment`, `payment_status`, `percent_repaid`, `product_name`, `refresh_time`, `snapshot_day`, `source`
- `CH` (17): `_generated_at`, `accountType`, `companyRegion`, `createdAt`, `createdBy`, `customerId`, `discountRefunds`, `id`, `ledgerEntryID`, `old_account_id`, `old_instalment_schedule_id`, `old_payment_id`, `paymentId`, `paymentType`, `rnk`, `updatedAt`, `updatedBy`
- `installment_schedules` (17): `accountId`, `comment`, `createdAt`, `createdBy`, `customerId`, `expectedAmount`, `installmentType`, `isActive`, `isRevised`, `ledgerEntryID`, `payPlanId`, `rn`, `status`, `subscription_plan_id`, `sync_at`, `updatedAt`, `updatedBy`
- `calendar3` (15): `Date`, `Month`, `MonthNo`, `Quarter`, `StartofMonth`, `Week`, `Weekday`, `WeekdayNo`, `WeekEndDate`, `WeekInMonth`, `WeekNo`, `WeekstartDate`, `Year`, `YearMonthNo`, `YearWeekNo`

`schedule[days_late_previous_month]` was used only by the removed `>90_…` calculated columns. `CH[companyRegion]` is used by the Power Query Uganda filter, so it must stay in the query even if it is not loaded.

</details>

7. **Report**
	1. Custom visuals: 1 registered (`navigationCard`), not used by any visual. Status: **Done** (removed)
	2. Date hierarchies: 13 visuals on 4 pages (Receivables Aging Monthly, Credit & Unit Economics, FPD Analysis, PAR 30 Over Time) used Year → Month auto date hierarchies; 2 visuals on FPD Analysis pointed at an auto-date table that no longer existed. Status: **Done** (now `calendar3[EndofMonth]`, `schedule[end_month]`, `schedule[month_started]`, `schedule[month_year_no]`)
	3. Bookmarks: 29, all show/hide toggles for the slide-out filter panes, with no data state. 21 of them still name tables that are not in the model (`payg`, `cum`, `payments`, `calendar`, `CH2`). Status: **Done** (all deleted with the filter panes; slicers now sit in a visible filter row)
	4. Filters: 499 empty visual-level filter cards. Status: **Open**
	5. Theme: an older `SunCulture_Official` theme file, not `_templates/themes/sunculture.json`. Status: **Done**
	6. Hidden visuals: 2 tables (Monthly Credit History, Wallet Installment Payments) were always hidden. Status: **Done** (deleted)
	7. Refresh time: `Last Refresh1` stored `DateTime.LocalNow()` as text, which is UTC in the Service. Status: **Done** (now a datetime in EAT; the card reads "Data refreshed d mmm yyyy, HH:mm EAT")
	8. Personal data on pages: customer names in the Wallet Installment Payments slicer and in Table 2 on Collection Officer Performance (`BRAND.md`: show account references). Status: **Decision**
	9. Live vs month-end snapshot: `schedule` holds both copies (29,786 live rows as of the refresh time, 29,052 as of the previous month-end). Only Monthly Credit History picks one (Snapshot = "Latest (Live)"). The other 7 shown pages (and 4 hidden ones) use a multi-select "Snapshot date" (`as_of`) slicer with nothing selected, as in the source pbix, so until a date is picked amounts add both copies: e.g. `outstanding_receivables` 64.9bn instead of 33.5bn (live) or 31.4bn (month-end); `expected_amount` 6.37bn instead of 3.23bn. Counts of distinct clients and the % measures are barely affected. A saved `as_of` pick would not last: the live value is the refresh time and changes every refresh. Recommendation: use the `snapshot_selection` slicer (single select, default "Latest (Live)") on every page instead of `as_of`. Status: **Done** (2026-12-21, all 11 pages on `schedule`; `as_of` and `snapshot_date` are in the filter pane)

### Standards check

Against [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md). v1 = the source pbix; Now = the `.pbip` after the cleanup.

| # | Item | v1 | Now |
|---|---|---|---|
| 1 | Saved as `.pbip`, README next to it | Fail | Pass (not yet committed) |
| 2 | All tables from dataflows | Pass | Pass |
| 3 | No hard-coded data | Fail (`analysis_type` is a `DATATABLE`) | Fail |
| 4 | Business logic upstream | Fail (snapshot selection, Uganda filter and joins in Power Query) | Fail |
| 5 | Only needed columns; no unneeded personal data | Fail (202 unused, personal data in `accounts_mv`) | Fail |
| 6 | Auto date/time off | Fail | Pass |
| 7 | One marked Date table, one-way relationships | Fail | Fail |
| 8 | No row-by-row lookups in calculated columns | Fail | Fail |
| 9 | All measures in `_Measures` with display folders | Fail | Pass |
| 10 | Every measure has a description and a format string | Fail | Fail |
| 11 | No unused tables, measures or calculated columns | Fail | Pass (data columns still open) |
| 12 | `DIVIDE()` for division | Fail (5 measures) | Fail |
| 13 | No `FORMAT(date, "yyyymm")` time logic | Fail (3 columns) | Fail |
| 14 | Theme from `_templates` | Fail | Pass |
| 15 | Canvas 1280 × 720 | Fail (1920 × 1080) | Pass |
| 16 | Sidebar navigation, no navigation bookmarks | Fail | Pass |
| 17 | ≤ 6 slicers per page | Fail (8 pages over) | Pass |
| 18 | ≤ ~20 visuals per page | Fail (all pages 23–37) | Pass (10–13, plus the sidebar) |
| 19 | "Last refreshed" card on the first page | Fail (hidden pages only) | Pass (header, every page) |
| 20 | No unused custom visuals | Fail | Pass |
| 21 | No visuals or filters on missing fields | Fail | Pass |
| 22 | RLS where the audience goes beyond the team | Not set | Not set (TBC) |

### Model

State after this review's cleanup: 8 tables, 71 measures (all in `_Measures`), 31 calculated columns, 4 relationships, Import mode, auto date/time off.

Tables renamed 2026-12-21 to match their dataflow tables (Findings above use the old names): `schedule` → `credit_schedule`, `CH` → `installment_payments`, `calendar3` → `Date`, `Last Refresh1` → `Last Refresh`.

| # | Table | Grain | Notes |
|---|---|---|---|
| 1 | `credit_schedule` | One row per account per month | Main fact table; dataflow `vw_credit_schedule` (live) appended to `credit_schedule` (previous month-end snapshot), filtered to Uganda in Power Query. |
| 2 | `installment_payments` | One row per installment payment | Dataflow `installment_payments` joined to `accounts_mv`, filtered to Uganda. |
| 3 | `installment_schedules` | One row per expected installment | All countries (see Findings). |
| 4 | `accounts_mv` | One row per account | Filtered to Uganda. |
| 5 | `Date` | One row per day | Calculated; joined on `EndofMonth` → `credit_schedule[end_month]`; `MonthYear` sorts by `EndofMonth`. |
| 6 | `analysis_type` | Lookup | Calculated (`DATATABLE`). |
| 7 | `Last Refresh` | One row | Refresh time in EAT. |
| 8 | `_Measures` | — | All measures, in display folders: Accounts, Collections, Portfolio at Risk, Aging, Receivables & Growth, Unit Economics, FPD, Transitions, Report Info. |

### Open Questions

1. **Hidden pages**: keep, show or delete Cohort Status, Aging Monthly, FPD Analysis and PAR 30 Over Time? (Glossary deleted 2026-12-17.)
2. **`installment_schedules`**: can the dataflow provide `expectedDate` and `paymentSequence` with the payments (or a Uganda-only view), so the 146.6 MB all-country table can go?
3. **Personal data in `accounts_mv`**: is any of it needed? If not, drop it in Power Query.
4. **Owner, refresh schedule and workspace** for the Overview table.
5. **Customer names**: keep the Customer name slicer (Wallet Installment Payments) and Table 2 by customer (Collection Officer Performance), or show account references only?
6. **Refresh time upstream**: the dataflows are shared with Credit History - Ke, so they cannot be filtered to one country. Which of these is possible?
	1. Turn on the enhanced compute engine for the dataflows (a workspace setting), so the Uganda filter and column list fold into the dataflow and only those rows and columns download.
	2. Add Uganda-only tables next to the shared ones (in the same dataflow, or a small new one that reads from it); Ke keeps the shared tables unchanged.
	3. Incremental refresh once published (helps the Service refresh, not Desktop).
7. **Months across the top**: Receivables Aging Monthly, Credit & Unit Economics (Table 1) and MFR Analysis (Tables 2 and 3) show the oldest month first. The newest-first order is saved in the report, but Desktop does not apply it to matrix columns.

### To Do

Refresh time: about 30 minutes in Desktop (2026-12-17). Reads: `schedule` 3.09 GB, `installment_schedules` 320 MB, `CH` 282 MB, `accounts_mv` 185 MB. Loaded model: 176.9 MB, of which `installment_schedules` 142.2 MB (2.49M rows, all countries). All four steps change this dashboard's own queries only, not the shared dataflows.

1. **`schedule`**: filter the live and the snapshot data to Uganda straight after reading them, before the added columns and the append (today the filter is the last step).
2. **Only used columns**: right after reading each table, keep only the columns the report and model use (`Table.SelectColumns`, list from `_scripts/model_usage.py`); this drops the unused data columns (Findings 6), including the personal data in `accounts_mv`.
3. **`installment_schedules`**: keep only Uganda accounts (it has no region column; join on account id to the Uganda accounts in `accounts_mv`), or replace it with `expectedDate` and `paymentSequence` on `CH` (Findings 2).
4. **`CH`**: merge with a small Uganda-only list of accounts (id plus the 8 fields it expands) instead of the whole `accounts_mv` query, which is read a second time for the merge today.
5. **Check**: `_scripts/validate.ps1`, `model_usage.py`; refresh in Desktop and compare time and size with the figures above; `measure_check.ps1` before and after, values must match.

# Resources

1. [CHANGELOG.md](CHANGELOG.md): changes per version
2. [`_templates/STANDARDS.md`](../../../_templates/STANDARDS.md): review checklist
3. [`_templates/BRAND.md`](../../../_templates/BRAND.md): layout, colours, sidebar
4. [`layout.json`](layout.json) and [`nav.json`](nav.json): the page layout (slicers kept per page, titles, grid) and the sidebar; apply with `_scripts/layout.py` and `_scripts/sidebar_nav.py`
5. [`_scripts/README.md`](../../../_scripts/README.md): the review, cleanup, layout and check scripts used for this review
6. Ke equivalent: [`ke/credit_history/v1_20261217`](../../../ke/credit_history/v1_20261217/README.md)
