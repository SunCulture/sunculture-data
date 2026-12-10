# Repayment obligation investigation — 11 November 2026

The complete 712-account assessment remains unresolved. The additional source investigation explains why an old account `firstInstallmentDate` cannot be substituted for a schedule due date.

## New evidence

The new SELECT-only audit is retained in ignored `data/fpd_obligation_audit_20261111_095912/`, including original records and query hashes. The follow-up extracts are in its `followup/` subfolder. Original FPD and cohort extracts were preserved.

- All 27 accounts are marked migrated. None has a parent account ID; no child/replacement accounts were found through `parentAccountId`.
- 21 have a non-null account `firstInstallmentDate`. Every one matches a legacy `installment_payments.paidDate`.
- For 15 of those 21, `UPDATE_FIRST_INSTALLMENT_DATE_SUCCESS` logs explicitly record the same date as `fulfillmentDate`, `paymentSource=legacy`, and describe setting the field after cumulative payments fulfilled the amount. There are 21 such events across those 15 accounts. This establishes payment-fulfilment semantics in those records; a payment-date match alone is weaker evidence for the other six.
- All 790 retrieved schedule rows, including obsolete and revised rows, have null `expectedDate`. This extends the original first-schedule check: no dated repayment schedule was recovered from this source history. The deletion audit was retrieved; these counts describe all retrieved rows, not an assertion that obsolete rows are current obligations.
- All 32 linked FMA installation JSF rows say `Not Installed`; none says `Installed`. These were joined through account → assignment → schedule → JSF identifiers. This supports the recorded lifecycle but does not independently prove a contractual repayment obligation never existed.
- Wallet allocations exist for all 27. The raw schedule join has first-instalment allocations on seven accounts. Cash receipts alone cannot establish whether they were due on time when no contractual due date is available.
- Account-status records were retrieved. They do not provide a complete immutable activation/contract history and do not resolve a contractual due date.

## Classification decision

Keep all 27 as **unresolved contractual obligation / missing schedule dates**. Do not assign FPD, non-FPD, future-due or no-obligation status from these records. The old account dates are not verified due dates. No historical score-timing exclusions or additional installation gate are introduced.

The remaining evidence request to AMT/Credit is precise: for each of these account IDs, recover the signed repayment schedule and activation record, or confirm with the source owner that no repayment obligation was activated. Link by account/contract/schedule identifiers. The ignored audit extract is the case list; no customer records are embedded in this document.

## Coverage across all six bands

The original 16,716 IDs and scores remain fixed. There are 13,472 classified outcomes and 3,244 unavailable outcomes. Of the latter, 885 have a source summary row with a null FPD flag and a future scheduled first date; these are not yet due under the retained production metric on 11 November. The other 2,359 have no summary row and remain unavailable; lifecycle status does not settle their obligation. The focused historical audit covers the 27 high-score cases, not all 2,359 missing-summary cases.

The six-band table now shows original accounts, FPD, non-FPD, unavailable outcomes and coverage. This is an available-result comparison, not a reconciled full-cohort risk estimate. The greater missingness in the large 0.40–0.50 band can affect comparisons.

The two production latest-allocation-date overflags remain a separate metric limitation: 323/685 production FPD versus 321/685 in the prior cash-by-due diagnostic. This investigation does not silently change the reporting definition or claim a fresh historical cash/refund audit.

## Reproduce the additional offline review

`python analysis_and_insights/04_presale_model/reconcile_fpd_obligations.py`

The script reads the retained audit snapshot, checks the date matches and writes aggregate evidence/hashes to ignored `output/`. `audit_fpd_obligations.py` performs a new connected SELECT-only audit into a new timestamped data directory. Connection settings come from the ignored sibling `.env`; `SUNCULTURE_ROOT` can override the sibling-repository base. It never changes source tables. The production FPD refresh is now pinned to the reviewed source revision; its `today()` observation date remains dynamic and must be labelled on any refresh.
