# PAYG Analysis – Uganda (v2)

**Status (2026-12-21):** built and refreshed in Power BI Desktop. Not published yet. See [Before publishing](#before-publishing).

One report for the Uganda PAYG book. It replaces **PAYG Analysis - Ug** and takes the **FPD** (first payment default) page from **PAYG Overview - Ug**. The findings behind it are in the [review](review/2026-12-21_payg-dashboards-ug_review.md); what each number means is in the [metric guide](METRIC_GUIDE.md).

| | |
|---|---|
| Purpose | Track sales on credit, repayment, arrears and first payment default in Uganda |
| Owner | BI team (TBC) |
| Audience | Credit, collections and sales management |
| Data sources | Power BI dataflows in workspace `6b82f3d7…`: `accounts_mv`, `installment_schedules`, `installment_payments`, `account_status_change`, `ptps` |
| Refresh | TBC. A full refresh takes 1 to 2 minutes in Desktop. |
| Workspace | Not published |
| Personal data | Customer names and phone numbers on *PAYG Clients*, *Expected Payments* and *FPD*. No row-level security. |

## Pages

| Section | Page | Question it answers | Opens on |
|---|---|---|---|
| (top) | Overview | How is the book doing today? | All accounts that have paid |
| PORTFOLIO | PAYG Analysis | How do products compare? | Active accounts |
| PORTFOLIO | PAYG Clients | What is the state of each account? | All accounts except No Deposit |
| REPAYMENTS | Expected Payments | Which installments are due, and were they paid? | Installments due this month |
| REPAYMENTS | FPD | Who missed the first installment? | All assessed accounts |

*Overview* is the landing page and the only visible page tab. The other pages are hidden, and readers reach them from the sidebar. Hiding a page tidies the page list; it does not restrict access.

Every page is 1920 × 1080. The template standard is 1280 × 720, so this is a deliberate exception; text and spacing are scaled 1.5 times to match. Pages open at *Fit to width*. All text is Calibri; the template uses Arial, so this is also a deliberate exception.

Each page has the same slicers as the original report, with the same labels, behind **Filter here**. Pages with more than six slicers show them in four columns. The number beside the button is how many are in use. Fixed page filters, such as *accounts that have paid*, are in Power BI's Filters pane.

Table columns and headings follow the original report, in the same order. The exceptions are listed in the [changelog](CHANGELOG.md#slicers-and-columns).

**Not carried over**

- *Aging, PAR30, PAR60 and officer performance*: use the *Credit History - UG* report (pages *Receivables Aging Monthly*, *Credit & Unit Economics* and *Collection Officer Performance*). Relationship manager is still a slicer and a column here.
- *PAYG Contracts*: every contract number is empty in the source. Bring the page back once that is fixed.
- *Turaco Insurance*: now a [separate restricted report](../turaco_insurance_v2/README.md), because it shows ID numbers, dates of birth and next of kin.
- *PAYG Portfolio*, *Account Balances Per Customer*, *Reserve*: hidden pages.
- The other five PAYG Overview pages.

## Data model

Import mode, 9 tables, 40 measures, no auto date/time. Every table holds Uganda PAYG rows only.

```mermaid
flowchart LR
    IP[installment_payments] --> IS[installment_schedules]
    IS --> PC[payg_clients]
    IS --> D[Date]
    FPD[fpd_accounts] --> PC
    FPD --> D
```

All five relationships are many-to-one and single-direction.

| Table | One row per | Source | Rows (21 Dec 2026) |
|---|---|---|---:|
| `payg_clients` | Account | `accounts_mv` | 3,736 |
| `installment_schedules` | Scheduled installment | `installment_schedules` | 24,552 |
| `installment_payments` (hidden) | Payment on an installment | `installment_payments` | 26,683 |
| `account_status_change` (hidden) | Account | `account_status_change` | 3,576 |
| `ptps` (hidden) | Promise to pay | `ptps` | 579 |
| `fpd_accounts` | Account whose first installment has fallen due | DAX | 1,254 |
| `Date` | Day | DAX | |
| `Last Refresh` (hidden) | Refresh | Power Query | 1 |
| `_Measures` | | | |

- `UG_accounts` is a shared query that lists the Uganda PAYG accounts. The other tables join to it, so rows from other countries never load.
- `account_status_change` and `ptps` have no relationship. Calculated columns on `payg_clients` look them up.
- `Date` filters installments by due date, and FPD by the month the first installment was due. It does not filter the snapshot figures on the other pages.

## Checks

Refreshed 21 Dec 2026 and compared with the two original files.

| Check | Original | This report |
|---|---:|---:|
| Accounts that have paid | 1,924 | 1,924 |
| Net credit, UGX | 4,813,068,798 | 4,813,068,798 |
| Balance, UGX | 3,076,232,482 | 3,076,232,482 |
| Arrears, UGX | 745,498,216 | 745,498,216 |
| First payment defaults | 201 | 201 |
| FPD arrears, UGX | 25,400,185 | 25,400,185 |
| FPD balance, UGX | 561,201,333 | 561,201,333 |

Installment arrears are UGX 152,573 lower than in the original file. Two payments for that amount arrived after the original was refreshed.

## Before publishing

1. The metric owner confirms the [changed numbers](CHANGELOG.md#numbers-that-will-look-different).
2. Check lineage in the Power BI Service for reports that read the current *PAYG Analysis - Ug* model. This model drops tables and renames measures, so those reports would break.
3. Publish to a dev workspace first, then set the refresh schedule.
4. Add row-level security if the audience goes beyond credit and collections.

## Changing the report

- Edit `PAYG Analysis - Ug.pbip` in Power BI Desktop. The first time you open it, press **Refresh now** to load the data.
- The sidebar is drawn from `nav.json` by [`sidebar_nav.py`](../../../_templates/tools/sidebar_nav.py). The script draws for a 1280-wide page, so after running it again, scale the sidebar 1.5 times to fit these pages.
- When a slicer is added to a filter pane, add it to that page's `Active Filters` measure and *Reset filters* bookmark.
- Record every change in the [changelog](CHANGELOG.md).
