# Kilimo Boost — accounts, scores and repayment

**Latest snapshot:** account, schedule, payment and CRB marts refreshed **11 December 2026**. Repayment is measured through **10 December**. The latest saved score is from **11 November**; the score view last synced **24 November**. Account **164979** remains excluded because it has no positive instalment schedule.

## At a glance

- **916 Kilimo Boost accounts, 820 customers.** Of these accounts, 556 joined before May and 360 from May.
- **Repayment needs attention:** 157 of 609 accounts past their final due date have instalment gaps (**25.8%**), totalling **1,486,069**. Pending Repossession accounts hold **65%** of that amount.
- **November scoring reached 79%:** 704 of 892 onboarded accounts received a score; **188 did not**. The latest saved score in the mart is dated 11 November.
- **Saved score flags early trouble better in the older group:** AUC was **0.708 before May** (**32 of 152** were 30+ days late at the three-month review) versus **0.598 from May** (**10 of 118** were late). The later estimate rests on only **10 late cases**.
- **Model head-to-head:** On the same **74** mature Kilimo Boost customers, the saved score reached **0.725 AUC** versus **0.702** for the CRB challenger. The challenger reached **0.650** across all **385** mature customers; that larger-group result is a separate test.

**Decision:** Keep the saved score as the benchmark while improving scoring coverage and CRB capture, then retest on later Kilimo Boost accounts.

## 1. Portfolio and score coverage

### Cohort size

| Onboarding group  |      Accounts |            Share |
| ----------------- | ------------: | ---------------: |
| Before 1 May 2026 |           556 |            60.7% |
| From 1 May 2026   |           360 |            39.3% |
| **Total**   | **916** | **100.0%** |

The account mart contains **917** Kilimo Boost accounts as of 11 December; the tables include **916** after the agreed exclusion of account 164979. There are **820 first-Kilimo Boost** and **96 repeat-Kilimo Boost** accounts. One included No Deposit account, **202662**, has no active positive instalment schedule. [Account scope](evidence/model_snapshot_20261211/scope.json).

### Current account status

Latest status in the account mart on **11 December 2026**. A zero means no included account currently holds that status.

| Latest account status |    Before May |      From May |         Total |
| --------------------- | ------------: | ------------: | ------------: |
| No Deposit            |             0 |            10 |            10 |
| Partial Deposit       |             0 |             0 |             0 |
| Full Deposit          |             0 |             2 |             2 |
| Pending Installation  |             0 |             0 |             0 |
| On Hold               |             0 |             0 |             0 |
| Current               |             0 |           203 |           203 |
| Advance               |             0 |            21 |            21 |
| Arrears               |            57 |            76 |           133 |
| Pending Repossession  |            76 |             3 |            79 |
| Repossession On Hold  |             0 |             0 |             0 |
| Repossession          |             0 |             0 |             0 |
| Write-Off             |             0 |             0 |             0 |
| Complete              |           422 |            44 |           466 |
| Complete - Over Paid  |             1 |             0 |             1 |
| Refunded              |             0 |             1 |             1 |
| InActive              |             0 |             0 |             0 |
| **Total**       | **556** | **360** | **916** |

In the portfolio grouping, **357** accounts are ACTIVE, **547** INACTIVE and **12** UNASSIGNED. The later cohort has **300 active accounts**; many have not reached final due, so a status comparison alone does not establish better repayment.

### Scheduled loan length and repeat accounts

| Positive instalments | Accounts | First payment missed / due |
| -------------------- | -------: | -------------------------: |
| 5                    |      265 |            164/258 (63.6%) |
| 6                    |      122 |             90/119 (75.6%) |
| 7                    |      528 |            314/464 (67.7%) |
| No positive schedule |        1 |                         — |

Repeat Kilimo Boost accounts: **52 before May** and **44 from May**. Repeat means a second or later Kilimo Boost account for the same customer in this account mart; it does not count earlier non-Kilimo Boost products.

### Monthly score coverage

Each account counts once per month if a score was saved after its Kilimo Boost onboarding. The denominator is accounts onboarded by that month-end.

| Score month | Saved score dates | Accounts onboarded | Scored accounts | Share |
| ----------- | ----------------- | -----------------: | --------------: | ----: |
| Mar 2026    | 13 Mar            |                422 |             214 | 50.7% |
| Apr 2026    | —                |                556 |               0 |  0.0% |
| May 2026    | 19–31 May        |                633 |              12 |  1.9% |
| Jun 2026    | 1–27 Jun         |                673 |              39 |  5.8% |
| Jul 2026    | 5–29 Jul         |                708 |              62 |  8.8% |
| Aug 2026    | 3 Aug             |                737 |             596 | 80.9% |
| Sep 2026    | 2–23 Sep         |                776 |             621 | 80.0% |
| Oct 2026    | 7–27 Oct         |                833 |             665 | 79.8% |
| Nov 2026    | 4–11 Nov         |                892 |             704 | 78.9% |

The November gap is **188 accounts**. The manual rerun script starts from a saved-assessment export, which cannot include customers who never had an assessment; its contribution to this gap has not been measured. [Score evidence](evidence/model_snapshot_20261211/analysis_summary.json).

### Score distribution

Higher scores indicate higher predicted risk. Buckets use numeric score thresholds, not stored risk labels.

| Score month | Below 0.10 | 0.10–<0.20 | 0.20–<0.40 | ≥0.40 |
| ----------- | ---------: | ----------: | ----------: | -----: |
| Aug         |        202 |         115 |         127 |    152 |
| Sep         |        213 |         119 |         119 |    170 |
| Oct         |        244 |         129 |         124 |    168 |
| Nov         |        317 |         140 |         178 |     69 |

The ≥0.40 share fell from **25.3% in October** to **9.8% in November**. Of **664** accounts scored in both months, **110** moved by more than 0.20. An earlier investigation linked large score movements to zero-to-nonzero telemetry. Confirm that link for the current 110 before treating these movements as a change in customer risk.

## 2. Repayment and recovery

### First payment at its due date

| Cohort     | First payment due | Missed first payment |  Rate |
| ---------- | ----------------: | -------------------: | ----: |
| Before May |               556 |                  418 | 75.2% |
| From May   |               285 |                  150 | 52.6% |

### Completion against final due date

At 10 December, compare each account's latest recorded final instalment date with allocations to its active instalments.

| Account measure                     |            Before May |             From May |
| ----------------------------------- | --------------------: | -------------------: |
| Accounts in comparison              |                   556 |                  360 |
| Final due date passed               |         **553** |         **56** |
| Of these: instalments cleared       |           420 (75.9%) |           32 (57.1%) |
| Of these: instalment allocation gap | **133 (24.1%)** | **24 (42.9%)** |
| Final due date still ahead          |                     3 |                  285 |
| Schedule missing or incomplete      |                     0 |                   19 |

The later cohort has only **56** accounts past final due. Its higher gap rate should therefore be read as an early signal, not a final cohort verdict.

### Instalment gaps and recovery

| Cohort          | Accounts past final due with gap |      Instalment gap |
| --------------- | -------------------------------: | ------------------: |
| Before May      |                              133 |           1,321,286 |
| From May        |                               24 |             164,783 |
| **Total** |                    **157** | **1,486,069** |

| Days past final due | Accounts with gap |    Instalment gap |
| ------------------- | ----------------: | ----------------: |
| 1–30               |                33 |           300,676 |
| 31–60              |                32 |        319,340.50 |
| 61–90              |                32 |        296,337.50 |
| Over 90             |      **60** | **569,715** |

| Current status of accounts with gap |      Accounts |      Instalment gap |
| ----------------------------------- | ------------: | ------------------: |
| Pending Repossession                |            77 |             967,053 |
| Arrears                             |            78 |             516,363 |
| Complete                            |             2 |               2,653 |
| **Total**                     | **157** | **1,486,069** |

Pending Repossession accounts hold **65.1%** of the measured gap. The two Complete accounts need allocation reconciliation; a positive instalment gap is not by itself confirmed customer debt.

### Score available before Kilimo Boost onboarding

Among the 157 accounts with a gap, the latest saved score **before onboarding** was:

| Prior score          | Accounts with gap |       Instalment gap |
| -------------------- | ----------------: | -------------------: |
| ≥0.40               |                18 |           145,922.50 |
| <0.40                |                48 |           354,985.50 |
| No saved prior score |      **91** | **985,161.00** |

The 0.40 cut is a descriptive risk flag; this table does not establish that the score was used in approval.

A **read-only local model run** scored all **34** previously never-assessed customers with eligible history at the November cutoff; **no assessments were saved**. The new all-account-customer selector includes those 34 and all **105** customers without eligible history. The latter **105/105 failed** the current credit-history rule, so expanding selection alone does not make them scoreable. [Local check](evidence/model_snapshot_20261211/eligible34_local_scoring.json) · [no-history check](evidence/model_snapshot_20261211/no_history105_local_scoring.json) · [selector coverage](evidence/model_snapshot_20261211/selector_coverage.json).

## 3. Model performance and features

The tests below answer **two different questions**. **Early PAR30** checks whether a first Kilimo Boost account was 30+ days late at the three-month review. **Contract PAR60** checks whether any instalment remained underpaid 60 days after it was due, once the final due date plus 60 days had passed. AUC measures how well higher scores rank customers who had the outcome above those who did not: **0.5 is chance; 1.0 is perfect**.

### Saved score

| Outcome and cohort | Customers tested | Customers with outcome | AUC |
| --- | ---: | ---: | ---: |
| Early PAR30, before May | 152 | 32 | **0.708** |
| Early PAR30, from May | 118 | 10 | **0.598** |
| Contract PAR60, score saved before Kilimo Boost | 74 | 25 | **0.725** |

The later early-warning result has only **10 cases**. Only **74** mature customers had a saved score before Kilimo Boost for the contract test, so its **0.725** is not a like-for-like comparison with the 385-customer challenger below.

### CRB challenger: contract PAR60

This research test covers **385** mature first-Kilimo Boost customers, including **163 PAR60 cases**. Each customer is linked to their **latest usable CRB report** in the 11 December mart, with no report-age limit. **103/385** have a linked report; customers without one remain in the test. The table shows five-fold out-of-fold results on the same 385 customers.

| Inputs | AUC | Average precision | PAR60 cases among 77 highest-risk customers |
| --- | ---: | ---: | ---: |
| Kilimo Boost account terms only | 0.612 | 0.503 | 41 |
| Terms + Metro score | **0.650** | **0.565** | **46** |
| Terms + Metro + CRB account count and balance | 0.642 | 0.552 | 45 |

**Result:** Metro improves this exploratory challenger from **0.612 to 0.650 AUC**. Adding CRB account count and balance does not improve it further. **Seven** linked reports in the mature test were obtained after Kilimo Boost onboarding; **four** were dated after the outcome window. Treat these AUCs as retrospective research. A live score must use the latest report available **at scoring time**.

An older, separate wider PAYG-trained test on 358 Kilimo Boost customers scored **0.596** with account terms and **0.576** with CRB. It is not the current challenger test.

### Incumbent versus challenger on the same customers

These **74** mature first-Kilimo Boost customers had a saved score **before** joining; **25** had contract PAR60. Only **24** had a linked CRB report. The challenger predictions are out-of-fold, and none of those 24 reports were obtained after onboarding.

| Model on the same 74 customers | AUC | Average precision |
| --- | ---: | ---: |
| Saved score | **0.725** | **0.598** |
| Kilimo Boost terms + latest Metro | 0.702 | 0.579 |

**The saved score ranks risk better in this paired test.** The difference is small and the group has only 25 PAR60 cases. The challenger's **0.650 on all 385** is a different population and should not be compared directly with 0.725. [Paired evidence](evidence/model_snapshot_20261211/paired_incumbent_latest_crb_comparison.csv).

### Complete challenger feature ranking

The **best challenger (0.650 AUC)** uses **five inputs**. All five are ranked below. Importance is the average change in held-out AUC when the input is shuffled; a larger positive drop means the model relied on it more.

| Rank | Input | What it measures | AUC drop when shuffled |
| ---: | --- | --- | ---: |
| 1 | `log_total_expected` | Total scheduled instalment amount | +0.022 |
| 2 | `log_first_expected` | First scheduled instalment amount | +0.020 |
| 3 | `has_crb` | Whether a usable customer CRB report was linked | +0.020 |
| 4 | `metro_score` | Metro credit score in the latest linked report | +0.016 |
| 5 | `instalments` | Number of scheduled Kilimo Boost instalments | -0.001 |

The **seven-input variant (0.642 AUC)** also includes CRB account count and outstanding balance. Here is its complete ranking:

| Rank | Input | What it measures | AUC drop when shuffled |
| ---: | --- | --- | ---: |
| 1 | `log_first_expected` | First scheduled instalment amount | +0.023 |
| 2 | `log_total_expected` | Total scheduled instalment amount | +0.023 |
| 3 | `log_balance` | Outstanding balance in that CRB report | +0.012 |
| 4 | `metro_score` | Metro credit score in the latest linked report | +0.010 |
| 5 | `has_crb` | Whether a usable customer CRB report was linked | +0.009 |
| 6 | `instalments` | Number of scheduled Kilimo Boost instalments | +0.003 |
| 7 | `log_accounts` | Number of accounts in that CRB report | +0.002 |

The `log_` inputs are log-transformed amounts or counts. Preprocessing also creates missing-value flags. A near-zero or negative drop means little measurable benefit in this test. [Challenger results](evidence/model_snapshot_20261211/latest_customer_crb_challenger.csv) · [importance evidence](evidence/model_snapshot_20261211/latest_customer_crb_permutation_importance.csv).

### All 63 saved-model inputs

This is the **October 2025 research refit's** absolute SHAP share, not a production weight or a Kilimo Boost-only explanation. **22 inputs had nonzero importance; 41 had 0.00%.** Its two largest drivers were total payment amount (**32.6%**) and average days late (**26.5%**).

| Input | SHAP share |
| --- | ---: |
| `total_payment_amount` | 32.56% |
| `avg_days_late` | 26.49% |
| `payment_amount_per_month` | 7.14% |
| `months_with_telemetry` | 7.14% |
| `total_payplan_amount` | 7.06% |
| `months_with_payments` | 6.17% |
| `payments_per_month` | 2.24% |
| `longitude_final` | 1.58% |
| `deposit_amount` | 1.26% |
| `telemetry_records` | 1.24% |
| `total_energy_kwh` | 1.11% |
| `months_on_book` | 1.03% |
| `total_paid` | 1.02% |
| `avg_days_with_data` | 0.70% |
| `latitude_final` | 0.52% |
| `avg_payment_amount` | 0.49% |
| `geo_value` | 0.46% |
| `total_payment_count` | 0.42% |
| `max_payment_amount` | 0.36% |
| `max_days_with_data` | 0.35% |
| `avg_energy_kwh` | 0.35% |
| `energy_per_month` | 0.31% |
| `amount_left_after_monthly_expenses_c` | 0.00% |
| `amount_paid_for_getting_water_each_week__c` | 0.00% |
| `amount_paid_for_water_other_pump_usage__c` | 0.00% |
| `avg_overdue_balance` | 0.00% |
| `been_living_in_the_same_location_for__c` | 0.00% |
| `compensation_for_the_help_provided__c` | 0.00% |
| `currently_have_any_outstanding_loans_c` | 0.00% |
| `customergender` | 0.00% |
| `do_you_have_animals_c` | 0.00% |
| `farm_acreage_c` | 0.00% |
| `fully_paid_ratio` | 0.00% |
| `harvest_cycle_per_year__c` | 0.00% |
| `hours_spent_fetching_water_every_week__c` | 0.00% |
| `how_long_have_you_been_a_farmer__c` | 0.00% |
| `how_long_have_you_had_the_same_phone_no__c` | 0.00% |
| `installment_amount` | 0.00% |
| `main_purpose_of_acquiring_the_pump_c` | 0.00% |
| `main_source_of_income_c` | 0.00% |
| `max_overdue_balance` | 0.00% |
| `n_installments` | 0.00% |
| `no_of_family_members_friends_helping_c` | 0.00% |
| `no_of_months_to_finish_paying_loan_s_c` | 0.00% |
| `number_of_cows_c` | 0.00% |
| `number_of_financial_dependants__c` | 0.00% |
| `number_of_goats_c` | 0.00% |
| `number_of_household_members__c` | 0.00% |
| `number_of_pensioners_living_in_the_hh__c` | 0.00% |
| `number_of_pigs_c` | 0.00% |
| `number_of_sheep_c` | 0.00% |
| `number_of_working_age_adults_in_the_hh__c` | 0.00% |
| `other_sources_of_water_c` | 0.00% |
| `own_the_land_for_product_installation__c` | 0.00% |
| `pest_disease_control_pest_type_usage_c` | 0.00% |
| `primary_decision_maker_to_buy_product_c` | 0.00% |
| `quantity_of_water_usage_per_week__c` | 0.00% |
| `total_amount_of_outstanding_loan_s_c` | 0.00% |
| `total_due` | 0.00% |
| `total_expenses__c` | 0.00% |
| `total_income__c` | 0.00% |
| `type_of_fruits_and_vegetables_grown_` | 0.00% |
| `types_of_crops_grown_c` | 0.00% |

[Full incumbent ranking](evidence/model_snapshot_20261211/incumbent_63_importance.csv).

## 4. Priorities

| Priority                                        | Next action                                                                                                                                             |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **1. Reconcile source changes**           | Restore or explain the three missing account-mart rows; investigate the 19 incomplete schedules and three revised PAR30 outcomes.                       |
| **2. Close the scoring gap**              | Use all-customer selection to reach the 34 eligible but unscored customers; define a separate route for the 105 without eligible history, and verify the next assessment sync.                                              |
| **3. Validate a Kilimo Boost challenger** | Use the latest customer CRB report available at scoring and retest on later mature Kilimo Boost accounts. |

**Conclusion:** Kilimo Boost account terms and Metro show a research signal, while the recorded score remains the benchmark. The decision is to improve source completeness and run a later, decision-time Kilimo Boost comparison before changing the model.
