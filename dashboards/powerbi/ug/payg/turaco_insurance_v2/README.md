# Turaco Insurance – Uganda (v2)

**Status (2026-12-21):** built and refreshed in Power BI Desktop. Not published yet.

**Restricted.** This report shows customer names, phone numbers, ID numbers, dates of birth and next of kin. Publish it only to a workspace limited to the people who manage the insurance.

It lists the Uganda BGFA customers covered by Turaco insurance. It used to be a page in *PAYG Analysis - Ug*; the [main report](../payg_v2/README.md) no longer holds this data.

| | |
|---|---|
| Owner | BI team (TBC) |
| Audience | Insurance team only (TBC) |
| Data sources | Power BI dataflows in workspace `6b82f3d7…`: `accounts_mv`, `customer_survey_mv` |
| Refresh | TBC |
| Workspace | Not published |

## Who is on the list

An account is listed when all of these are true:

1. It is a Uganda PAYG account on a BGFA payplan.
2. It has a JSF date, shown as the loan disbursement date.
3. At least one installment has fallen due.
4. It is not a first payment default under the **old** rule: paid less than one installment since the deposit, in arrears, with status Arrears, Repossession or Pending Repossession.

The main report now uses a different FPD rule. This one was kept so that nobody gains or loses cover because of a reporting change.

## Numbers

| Number | Calculation | 21 Dec 2026 |
|---|---|---:|
| Insured customers | Accounts on the list | 366 |
| Loan amount | Net credit (installment × number of installments) | UGX 940.6M |
| Premium | Fixed amount per product | UGX 24.3M |

## Known gaps

- **Premiums are typed into the model.** 7 listed customers have a product with no premium, so the total is too low. Move the price list to a maintained source.
- **Next of kin is missing for 228 of the 366 customers.** The customer survey has no answer for them.

## Data model

`payg_clients` (one row per account) looks up survey answers from the hidden `Customer Data Survey` table. There are no relationships. The page filters apply the rules above.
