# FPD method and source reconciliation

Use [FINDINGS.md](FINDINGS.md) for the answer to Walter. This method supersedes the earlier installation-gated calculation and timing sensitivity.

## Established FPD status

The production definition is versioned in `data-pipeline-v2`, at `dagster_pipeline/schemas/clickhouse/marts/mart_accounts_fpd_summary.yml`, revision `f046dc27cd6aa44f93c52c2b1569d2c28149de2a`. The adapted SQL is retained in [queries/fpd_status_full_cohort.sql](queries/fpd_status_full_cohort.sql).

It deduplicates schedules and wallet allocations by ID/update time and removes source-deleted records. For each first-installment schedule group (`paymentSequence=1`), it sums net allocated payments and records the latest payment date. The flag is null when the first installment is not yet due; zero when the full expected amount has been paid and the latest allocation date is no later than the expected date; otherwise one. Multiple first-installment groups roll up using the maximum flag. First expected date must be present for a schedule to enter the final account summary.

The production filters retain PAYG and exclude specified deposit/refund/rejected stages. There is **no separate successful-installation evidence gate**. `is_fpd_amount` disregards payment timing and is not interchangeable with `is_fpd`.

The only adaptations are restriction to the frozen 16,716 IDs and removal of `companyRegion='kenya'`, because the screenshot includes Uganda. Calculation time is 11 November 2026; `today()` in the retained definition therefore means that date. No 10 November payment-cutoff claim is attached to this reporting-status calculation. The existing Kenya mart was generated at 03:15:12 UTC that day; the full-scope query ran at 09:39 UTC.

## Why the initial exclusions were wrong

The initial code added a separate installation requirement and excluded due-before-installation/duplicate records. Those are not gates in the production FPD definition. Its 34 unclassified high-score cases comprised 27 missing sequence-1 schedule due dates, six unmatched successful-installation records and one due-before-installation case. Account-level evidence already contained account-level first-installment dates for 21 of the 27 schedule-date cases. A missing selected schedule date is not equivalent to missing all due-date evidence.

With the production logic, the six installation-match cases and the due-before-installation case are classified FPD. The remaining **27** are 25 pending installation and two full deposit, with no FPD result. The full 712 reconcile as 323 FPD + 362 not FPD + 27 unclassified. The Kenya mart alone omits the one Uganda Complete account; extending scope correctly includes it as not FPD.

Direct follow-up on the 27 cases confirms that all lack schedule `expectedDate`, but 21 pending-installation accounts have account `firstInstallmentDate` between 7 April and 15 October 2025. Four pending-installation and both full-deposit accounts have no account first-installment date. These are unresolved account-date/schedule-date inconsistencies, not verified not-yet-due cases. Neither lifecycle status nor the missing reporting flag proves whether repayment was contractually due.

The initial code also did not exclude deleted schedules. Matching the production deletion rules is necessary before interpreting duplicate or obsolete schedule records.

## Why the initial score-timing interpretation was wrong

The selected high-score records contain 706 Salesforce migration records and six nonmigrated Sales App records. 705 accounts share the identical stored score timestamp `2025-11-16 22:02:40`, with `is_migrated=1` and `cdsSource=SALESFORCE`. This batch value cannot be treated as the original onboarding scoring timestamp. Original scoring during onboarding is consistent with Kevin's description; the raw migration dates do not disprove it. Original historical timestamps were not recovered, and CDS2 dates are not silently substituted as score dates. No timing-based restriction or claim of rescoring appears in the final comparison.

## Checks and limitations

All original account totals and displayed status counts reconcile to the frozen screenshot cohort. Source account IDs and both FPD summary sources are unique. The full-scope calculation reproduces `is_fpd` exactly on 13,744 accounts common to the Kenya mart. Two Kenya mart rows are absent from the later rebuild; snapshot-time membership can change. The primary flag has no disagreement on the overlap. Ten current amount-only flags changed from unpaid to paid between the sources; those are retained as a reconciliation detail, not mixed into historical FPD.

`validate_fpd.py` independently counts the six bands using CSV and Python's standard library. `run_fpd.py` checks cohort reconciliation, source uniqueness, flag values, denominator accounting and the Kenya overlap, and generates Wilson rate intervals, a Newcombe interval for the pooled rate difference and a Fisher test. These treat accounts independently, without country/origination adjustment; there are 16,709 customers across 16,716 accounts.

**Definition caveat:** latest allocation date can be after due even when sufficient money arrived on time. Two high-score accounts show this behaviour. The earlier raw allocation extract gives 321/685 due-day shortfalls versus 323 production flags. Both are documented; the main table answers the requested FPD-status question using the established reporting definition. Current source versions and refund netting can also differ from an immutable historical cash reconstruction. No causal attribution to manual overrides is made.

## Rebuild and refresh

From the repository root:

```powershell
python analysis_and_insights/04_presale_model/run_fpd.py
python analysis_and_insights/04_presale_model/validate_fpd.py
```

These are offline and require the authorized saved CSV inputs. For a connected refresh of the same cohort:

```powershell
python analysis_and_insights/04_presale_model/extend_fpd_scope.py
python analysis_and_insights/04_presale_model/run_fpd.py
python analysis_and_insights/04_presale_model/validate_fpd.py
```

The refresh reads connection settings from the sibling ignored `.env`, reads production logic from the sibling pipeline Git revision, and executes SELECT only. On a future date, cohort and reporting timestamps must be updated and documented; offline assertions reflect this reviewed snapshot. Customer records/query text containing IDs remain in ignored `data/`; aggregates, hashes and manifests are in ignored `output/`. Generated outputs are overwritten on rebuild. The original raw allocation diagnostic is retained for the two-account cash-by-due check.

## Additional obligation audit

See [OBLIGATION_REVIEW.md](OBLIGATION_REVIEW.md): the past account dates match legacy payment dates, with explicit fulfilment logs for 15 accounts. No contractual schedule due dates were recovered. The 27 remain unresolved. `firstInstallmentDate` is not substituted for `expectedDate`. The six-band outputs now disclose unavailable outcomes and coverage.
