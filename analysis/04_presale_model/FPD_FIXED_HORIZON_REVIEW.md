# FPD equal-follow-up assessment — 11 November 2026

**Result:** with equal 365-day follow-up, 30.0% of classified FPD accounts had a recorded repo/write-off event versus 7.5% without FPD: 4.0 times the rate. The warning identified 70.0% of counted losses. This supports an early follow-up pilot; it is a retrospective assessment, not a preserved prospective-alert validation.

## Equal-time comparisons

| Follow-up after day 1 | FPD events / accounts | FPD rate | Non-FPD events / accounts | Non-FPD rate | Risk ratio | Losses flagged |
|---|---:|---:|---:|---:|---:|---:|
| 180 days | 2,303 / 16,420 | 14.0% | 485 / 27,505 | 1.8% | 7.95 | 82.6% |
| 365 days | 4,116 / 13,727 | 30.0% | 1,766 / 23,661 | 7.5% | 4.02 | 70.0% |

## Cohort flow

|   horizon_days |   all_payg |   reporting_fpd_available |   usable_day1_signal |   not_yet_full_followup |   mature |   loss_before_or_on_day1 |   eligible_including_unknown_outcomes |   unknown_outcome_date |   classified |
|---------------:|-----------:|--------------------------:|---------------------:|------------------------:|---------:|-------------------------:|--------------------------------------:|-----------------------:|-------------:|
|            180 |     122679 |                     50570 |                50541 |                    5445 |    45096 |                       49 |                                 45047 |                   1122 |        43925 |
|            365 |     122679 |                     50570 |                50541 |                   12323 |    38218 |                       40 |                                 38178 |                    790 |        37388 |

The full current PAYG universe is 122,679 accounts across company regions. 50,570 have a production FPD result. Of these, 50,541 have a usable due-day signal; 29 are unresolved. Warning eligibility does not use lifecycle status or installation evidence. No score timestamps are used.

For 365 days: 38,218 have enough follow-up; 40 have recorded recovery before/on the warning day and are excluded from future prediction; 790 have missing/conflicting outcome business dates; 37,388 enter the classified test. The 790 are retained in the accounting rather than labelled non-loss.

## Day-1 signal and temporal ordering

- Landmark is the scheduled first due date + one calendar day. The first instalment is FPD if its allocated cash was short at the end of its due day, after recorded refunds due by then.
- Count an outcome only strictly after that landmark and through landmark + 180 or 365 days inclusive. Require the entire window to end by 11 November 2026.
- Endpoint is any recorded repossession/write-off event, including histories of accounts no longer in current loss status. This differs from the earlier 12,949 current-status cases.
- Mart repossessionDate and writeOffDate were traced in the local origin/main source definition to raw record createdAt. The original timing pass using those fields is superseded. They are never substituted for business dates in this test.
- Business dates come from account status_date, explicit write-off woDate, active successful repossession form dates and completed/approved recovery JSFs. Earliest dates per source/kind are compared. If overlapping sources disagree by any calendar day, the account stays unresolved. If any evidenced recovery kind lacks a date, it stays unresolved. Current loss status and undated raw event records establish uncertainty rather than a made-up event date.
- In the classified 365-day FPD loss cases, median warning lead is 191 days. In the 180-day cases it is 108 days. These lead times are conditional on a loss being observed inside the window, not predictions for all FPD accounts.

## Robustness

365-day Kenya-only rates are 30.3% versus 7.5%; first-due-from-2025 rates are 33.2% versus 8.9%. Country × first-due-quarter standardization retains 13,580/13,727 FPD cases (98.9%) across 41 cells; rates are 30.1% versus a 7.7% peer reference, a 3.91 ratio. Cells require at least 20 in each group. The peer reference is weighted to the FPD group distribution. These checks are not independent holdouts.

With every identified unknown outcome assigned either a loss or no loss, the 365-day risk range is 29.1%–32.1% for FPD and 7.4%–8.8% for non-FPD. This shows separation under the identified missing-date uncertainty. It does not protect against wholly unrecorded events, errors in allegedly valid dates or retrospective changes to source payments/schedules.

## Operational meaning

At 365 days, FPD flags 13,727/37,388 (36.7%) accounts, including 4,116/5,882 (70.0%) losses. It misses 1,766 losses. A further 9,611 flagged accounts have no recorded loss inside that window. A day-1 follow-up queue therefore requires staffing and prioritization, not an automatic decline rule. Evaluate contact cost, cure, repeat arrears and later loss against a monitored control.

## What is still unresolved

Historical day-1 alerts were not preserved; signals were reconstructed from current schedule/payment/refund versions. Business-event history is incomplete and may have amended dates. Source records cannot by themselves establish a causal effect of FPD or manual overrides. Do not describe this as prospective validation or as a fully reconciled full-portfolio assessment. Original 27 high-score unresolved obligations remain unresolved; no FPD was imputed to them.

## Presentation

`FPD_Early_Warning_and_PreSale_Review_2026-11-11.pptx` (15 slides, with speaker notes). The deck covers the all-PAYG count questions, equal-time tests, warning capture/workload, lead time, robustness, date unknowns, separate dashboard cohort, score-band coverage and first-payment settlement delays. A PDF copy is supplied.

## Reproduce

`python analysis_and_insights/04_presale_model/analyze_fpd_fixed_horizons.py`

Retained evidence lives in the ignored sibling `pre-sale-model-v2/analysis/outputs/fpd_recovery_warning_20261111_113543/`. Connected source scripts are retained separately; do not overwrite reviewed extracts without preserving their hashes. PRESALE_SOURCE_ROOT overrides the sibling path. A clean clone does not include customer data.
