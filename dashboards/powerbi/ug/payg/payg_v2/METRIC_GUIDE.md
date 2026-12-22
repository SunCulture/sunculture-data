# PAYG Analysis – Uganda: what every number means

Every number covers Uganda PAYG accounts and follows the slicers. Amounts are in UGX. Unless it says otherwise, a number is a snapshot of today.

## Terms

- **Account that has paid**: total payments above 0. All pages except *PAYG Clients* and *FPD* count only these; the FPD rule has the same condition built in.
- **Net credit**: installment × number of installments. The deposit is not included.
- **Credit sale**: deposit + net credit.
- **Account status** (`status_change`; *Status Change* in the old reports): groups the detailed status.
  - *Active*: repaying.
  - *Inactive*: repossessed, written off, or completed before this month.
  - *Unassigned*: not started, refunded or on hold.

## Portfolio

| Number | Calculation |
|---|---|
| Balance | Credit sale − everything paid, never below 0 |
| Amount due | Net credit − payments after the deposit, never below 0. This is what is left on the whole plan, not what is due now. |
| Net repaid | Payments after the deposit |
| Expected to date | Installment × installments that have fallen due |
| % repaid | Net repaid ÷ net credit |

## Arrears

| Number | Calculation |
|---|---|
| Arrears | Overdue amount, from the source |
| Late account | Arrears of UGX 10 or more |
| % arrears on balance | Arrears ÷ balance |
| % arrears on due | Arrears ÷ expected to date |

Aging bands, PAR30 and PAR60 are in the *Credit History - UG* report.

## First payment default (FPD)

**Did the customer pay the first installment by the end of the month it was due?** The figures are only on the *FPD* page. The *FPD clients* slicer on *PAYG Clients* uses the same rule.

1. The first installment is due one month after the installment date.
2. An account is assessed once that due date has passed. It must have paid something, have an installment date and a product, and not be refunded or rejected.
3. On the last day of the due month, FPD arrears = first installment − payments after the deposit up to that day.
4. The account is a default if FPD arrears are above UGX 10.

An account stays a default even if the customer pays later.

| Number | Calculation | 21 Dec 2026 |
|---|---|---:|
| Accounts assessed | Accounts whose first due date has passed | 1,254 |
| First payment defaults | Assessed accounts that defaulted | 201 |
| FPD, % of accounts | Defaults ÷ assessed | 16.0% |
| FPD balance | Balance of the defaulted accounts at the end of the first due month | 561.2M |
| First due balance | The same for all assessed accounts | 2,903.4M |
| FPD, % of balance | FPD balance ÷ first due balance | 19.3% |

**Reading the FPD page**

- **The current month is not final.** Its defaults can still fall until the last day of the month.
- **Account status is the status today.** *Active* shows 23 of the 201 defaults, because 176 of the accounts are now inactive. The old page used the status in the first due month, so *Active* showed 166.

## Expected Payments

One row per installment, for the month chosen in *Due month*. *This month* moves on by itself. The page covers accounts with a JSF date and status Current, Arrears, Advance or Complete - Over Paid.

| Number | Calculation |
|---|---|
| Accounts due | Different accounts with an installment due in the month |
| Expected | Installments due in the month |
| Paid | Paid against installments already due, up to the installment amount |
| Arrears | Unpaid part of installments already due |
| Paid ahead | Paid against installments not due yet |
| Advance payers | Accounts that paid more than UGX 1,000 ahead |

Expected = paid + arrears + paid ahead + what is still to come this month.
