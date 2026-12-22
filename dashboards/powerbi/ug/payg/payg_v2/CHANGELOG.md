# Changelog

## 2026-12-21

First version. Merges *PAYG Analysis - Ug (6)* and the FPD page of *PAYG Overview - Ug (5)*. Reasons are in the [review](review/2026-12-21_payg-dashboards-ug_review.md).

### Numbers that will look different

| Page | Number | Before | Now | Why |
|---|---|---:|---:|---|
| Overview | PAYG accounts | 1,612 | 1,924 | Opens on all projects, and counts only accounts that have paid |
| FPD, PAYG Clients (filter) | First payment defaults (all paid accounts) | 124 | 201 | One FPD rule: behind at the end of the first due month |
| FPD | FPD, % of balance (no slicers) | 2.2% | 19.3% | The old denominator counted each balance once per month |
| FPD | Defaults with *Active* selected | 166 | 23 | *Account status* (was *Status Change*) is now the status today |
| Expected Payments | Default period | 1 Jan – 16 Dec 2025 | This month | The saved date range was out of date |

### Pages

- **Removed** Aging Analysis, PAR30 and PAR60, including the aging chart on Overview. They are in *Credit History - UG*.
- **Removed** officer performance: the relationship manager chart on Overview, three tables on PAYG Analysis and one on FPD. The relationship manager slicer stays.
- **Removed** first payment default figures from Overview, PAYG Analysis and Expected Payments. They are only on the FPD page, so readers see one set of numbers. PAYG Clients keeps its *First payment default* slicer.
- **Changed** the sidebar heading *Collections* to *Repayments*.

### Slicers and columns

Slicers, column headings and column order are the same as in the original report, except:

| Page | Difference | Why |
|---|---|---|
| All | No *Aging 30 days* slicer and no PAR columns | Aging and PAR are in *Credit History - UG* |
| Overview | Also has *Region*, *Relationship Manager* and *Year of Joining* slicers | Added in this version |
| PAYG Analysis | No *Amount Due (>30 Days Late)*, PAR or FPD columns | PAR and FPD are elsewhere |
| PAYG Clients | No *Contract Number*, *gps*, *Next of Kin* or *Next of Kin Phone Number* columns | Contract numbers are empty; GPS and next of kin are personal data nobody needs here |
| Expected Payments | *Due Month* (default *This month*) instead of a date range | The saved date range was out of date |
| Expected Payments | Also has a *Relationship Manager* slicer | Added in this version |
| Expected Payments | *Customer Name* and *Account ID* are searchable dropdowns, not text boxes | The text filter was a custom visual |
| FPD | Defaults by relationship manager table removed | Officer performance is in *Credit History - UG* |
| FPD | *Check Date*, *Accounts Assessed* and *% FPD (accounts)* columns added at the end | They show which month an account was judged in, and the rate by accounts |
- **Changed** Overview to the landing page and the only visible tab; the other pages open from the sidebar.
- **Added** FPD page, with defaults by month and by account.
- **Added** SunCulture theme, sidebar and *Filter here* pane; every page is now 1920 × 1080 and opens at *Fit to width*.
- **Changed** all text to Calibri (the template uses Arial).
- **Changed** Expected Payments from a matrix to a table, one row per installment, and counts accounts instead of schedule rows.
- **Changed** *# Overdue Accounts* to count arrears of UGX 10 or more (was more than 10), to match *Late* on the other pages.
- **Changed** the late/current donut: late accounts were also counted inside the total.
- **Changed** the status funnel to a column chart.
- **Changed** blank regions to *Not recorded* and blank relationship managers to *No manager*.
- **Removed** PAYG Contracts (no contract numbers in the source), PAYG Portfolio, Account Balances Per Customer and Reserve.
- **Removed** GPS, next of kin and contract number from PAYG Clients.
- **Removed** Turaco Insurance; it is now a [separate restricted report](../turaco_insurance_v2/README.md).

### Model

- **Changed** 26 tables to 9, 73 measures to 40, 106 calculated columns to 35, and 23 relationships (17 bidirectional) to 5 (none bidirectional).
- **Changed** every table to load Uganda rows and used columns only.
- **Changed** installments due to use the source's count, not a 28-day month.
- **Changed** relationship manager to come from the account, so accounts without a schedule are included.
- **Fixed** advance payments on installments not due yet: overpaid installments were left out (11 installments, UGX 1,155,000).
- **Added** `fpd_accounts`, one `Date` table, a `_Measures` table, and a description on every measure.
- **Removed** `JSF` and `PAYG-UG`, which had stopped refreshing, auto date/time tables and unused custom visuals.
- **Removed** the PAR measures and the aging band table.
