# Pre-sale score and repayment risk: Credit review

**Credit review | Portfolio extract: 10 December 2026 | Research update: 15 December 2026**

## Objectives

SunCulture scores PAYG applicants before sale. This review covers:

- Account outcomes and the current score's ranking of later repayment trouble.
- CDS2 question value and data quality.
- Disagreement between the pre-sale model and CRB.
- Results from adding CRB to the risk model.

The primary pre-sale v2 model uses **16 CDS2 questions plus Metro**. Keep current approval rules while validating on fresh outcomes.

## Context

The latest extract covers **17,577 booked PAYG accounts** (17,570 customers) with sale and recorded score dates from 1 February 2025, read on 10 December 2026 at 11:54 EAT. The filter uses `creditScoreDate`. Scores **above 0.50** trigger Credit review, not automatic rejection.

## Key Highlights

- **Most remain active:** 11,672/17,577 (66.4%) are active; 4,801 are in arrears. Another 2,878 (16.4%) are in the broader inactive/recovery group, including pending repossession.
- **Ranking is weak:** on later accounts, the pre-sale score's six-month AUC was **0.550**. Put simply, when comparing one customer who later became 60+ days late with one who did not, the score ranked the later payer as riskier about **55%** of the time; chance is 50%.
- **The >0.50 group receives intervention:** 712 booked accounts crossed the exception threshold. **291/712 (40.9%)** are now inactive/in recovery, while **2,587** such cases sit at or below 0.50. These outcomes do not measure the effect of Credit's intervention.
- **Primary v2 model.** We removed the three remaining self-reported loan questions because of inconsistent answers. The [registered CatBoost model](https://mlflow.sunculture.io/#/experiments/732564881174835768/runs/15f7c67787354e2c878bc133a821905c) is version 3 of `presale_cds2_metro_research` (alias `main`). Live deployment is separate.
- **Trade-off.** Holdout AUC fell from 0.629 to 0.616. At the same review capacity, the shorter model identified 10 PAR60 cases versus 8. Both versions achieved 98.3% answer coverage when allowing one missing answer.
- **Secondary PPI arm:** on a separate chronological test, Metro + account count + balance + PPI reached **0.607 AUC** versus **0.568** for Metro, finding **148 vs 147** PAR60 cases in 362 reviews.

## 1. Outcomes after scoring

| Status at 10 Dec 2026               |         Accounts | Share of 17,577 |
| :---------------------------------- | ---------------: | --------------: |
| Active: current or advance          |            6,871 |           39.1% |
| Active: arrears                     |            4,801 |           27.3% |
| **Active total**              | **11,672** | **66.4%** |
| Repossessed or repossession on hold |            2,244 |           12.8% |
| Pending repossession                |              611 |            3.5% |
| Written off                         |               23 |            0.1% |
| **Inactive / recovery total** |  **2,878** | **16.4%** |
| **Complete**                  |    **257** |  **1.5%** |
| Onboarding or other                 |            2,770 |           15.8% |

*Active, inactive/recovery, complete and other sum to 17,577. ***Takeaway:** 257 accounts are complete.

| Recorded score band                    |  Booked accounts |          Active arrears |     Inactive / recovery |             Complete |
| :------------------------------------- | ---------------: | ----------------------: | ----------------------: | -------------------: |
| 0.00–0.10                             |              273 |              59 (21.6%) |              67 (24.5%) |           37 (13.6%) |
| >0.10–0.20                            |              772 |             199 (25.8%) |             225 (29.1%) |           78 (10.1%) |
| >0.20–0.30                            |              910 |             231 (25.4%) |             308 (33.8%) |            71 (7.8%) |
| >0.30–0.40                            |            3,524 |             905 (25.7%) |             521 (14.8%) |            35 (1.0%) |
| >0.40–0.50                            |           11,386 |           3,217 (28.3%) |           1,466 (12.9%) |            23 (0.2%) |
| >0.50: Credit exception                |              712 |             190 (26.7%) |             291 (40.9%) |            13 (1.8%) |
| **At or below 0.50: booked**     | **16,865** | **4,611 (27.3%)** | **2,587 (15.3%)** | **244 (1.4%)** |
| **Total booked scored accounts** | **17,577** | **4,801 (27.3%)** | **2,878 (16.4%)** | **257 (1.5%)** |

*Percentages are within each score band. Inactive/recovery includes pending repossession, repossession on hold, repossession and write-off. The at-or-below-0.50 row is a booked group, not a verified approval count. Bands have unequal sale ages.*

### At or below 0.50: the large booked group

Of **16,865** booked accounts at or below 0.50, **2,587 (15.3%)** are now inactive/in recovery, including **2,030** repossessions or write-offs. ***This group contains most recovery cases.***

### Above 0.50: Credit's exception group

Of **712** booked accounts above 0.50, **291 (40.9%)** are now inactive/in recovery, including **219** repossessions or write-offs.

On a separate later-sales test of six-month PAR60 risk, the recorded score reached **AUC 0.550**.

## 2. CDS2 question value and data quality

It has **36 questions**; the current model uses **29 inputs**. Twelve names align after normalization, while income and expenses are calculated from several answers. Five inputs came from **CDS1**. Only **4,074/16,716 accounts (24.4%)** had all 36 answers in then-linked records. These records do not contain every original scoring input.

### What the current model learned historically

The registered model's **29 inputs**, ranked by their share of historical model importance:

| Rank | Current model input        | Historical importance |
| ---: | :------------------------- | --------------------: |
|    1 | Product                    |                 8.77% |
|    2 | Birth date / age           |                 8.61% |
|    3 | Total income               |                 7.77% |
|    4 | Pensioners in household    |                 7.73% |
|    5 | Pump purchase purpose      |                 7.71% |
|    6 | Main income source         |                 5.71% |
|    7 | Total expenses             |                 5.56% |
|    8 | Compensation for help      |                 4.38% |
|    9 | Farming tenure             |                 3.54% |
|   10 | Crops grown                |                 3.44% |
|   11 | Land ownership             |                 3.19% |
|   12 | Next-of-kin relationship   |                 3.00% |
|   13 | Gender                     |                 2.98% |
|   14 | Working-age adults         |                 2.91% |
|   15 | Other water sources        |                 2.84% |
|   16 | Purchase decision maker    |                 2.55% |
|   17 | Overall risk assessment    |                 2.54% |
|   18 | Amount left after expenses |                 2.34% |
|   19 | Has outstanding loans      |                 2.31% |
|   20 | Weekly water use           |                 2.28% |
|   21 | Other water spending       |                 2.01% |
|   22 | Weekly water spending      |                 1.68% |
|   23 | Outstanding loan amount    |                 1.47% |
|   24 | Farm acreage               |                 1.28% |
|   25 | Financial dependants       |                 1.07% |
|   26 | Family or friends helping  |                 0.75% |
|   27 | Harvest cycles per year    |                 0.69% |
|   28 | Owns livestock             |                 0.63% |
|   29 | Household members          |                 0.27% |

*Importance describes the current model's use of each field, not its correlation with default or the AUC gained by keeping it.* Livestock ranks low (**0.63%**).

**How multiple answers become one input in the research reconstruction:**

| Model input           | CDS2 answers combined                                                                                                                                                                                                                                                                                                                                                                   |
| :-------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Total_Income__c`   | Agriculture (`total_amount_from_agriculture_c`); government salary (`total_amount_from_salary_government_c`); private salary (`total_amt_from_salary_private_inst_c`); trade (`total_amount_from_commerce_and_trade_c`); services (`total_amount_from_provision_of_services_c`); remittances (`total_amount_from_remittances_c`); pension (`total_amount_from_pension_c`) |
| `Total_Expenses__c` | Rent (`amount_spent_on_rent_c`); food (`amount_spent_on_food_c`); farm inputs (`amount_spent_on_farm_inputs_c`); school fees (`amount_spent_on_school_fees_c`); loan repayments (`amount_spent_on_loans_c`); other expenses (`amount_spent_on_other_c`)                                                                                                                     |

Each total is the **sum of its listed answers** when every component is present and nonnegative; otherwise the research total is missing.

### CDS2 question coverage and answer concentration

Recorded answers in the audit are uneven. The last column shows the most common answer among accounts with one unambiguous value; it measures answer concentration, not predictive value.

| Question                | Recorded accounts | Most common answer share |
| :---------------------- | ----------------: | -----------------------: |
| Household size          |   16,711 (99.97%) |     2,670/11,127 (24.0%) |
| Purchase purpose        |    16,488 (98.6%) |     9,807/16,463 (59.6%) |
| Average monthly income  |    13,986 (83.7%) |     3,798/10,812 (35.1%) |
| Has outstanding loans   |    11,537 (69.0%) |    10,762/11,535 (93.3%) |
| Outstanding debt        |    11,539 (69.0%) |    11,049/11,538 (95.8%) |
| Rent expense            |    12,151 (72.7%) |    11,859/12,151 (97.6%) |
| Remittances income      |    12,150 (72.7%) |    12,110/12,150 (99.7%) |
| Harvest cycles per year |     4,572 (27.4%) |      2,163/4,572 (47.3%) |

Fifteen questions have the same answer from at least **90%** of unambiguous respondents, often zero for an income, expense or debt component..

**Questions needing review.**

| Question group                            | What the audit found                                                                                                                                                                                                                              |
| :---------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **Income, expenses and budget**     | In a separate **5,754-account form audit**, **1,338 of 5,431** complete, timely Kenya income/expense/budget triples differed by more than KES 5,000 from income minus expenses. The audit does not establish the cause of these gaps. |
| **Loan answers**                    | A targeted review of **416 flagged accounts** found **415** still had a debt-answer inconsistency in their latest whole submission.                                                                                                  |
| **Sparse and additional questions** | Harvest cycles, a current input, is recorded for **4,572/16,716 (27.4%)**. Water tank and energy source cover **5,819/16,716 (34.8%)** and **6,572/16,716 (39.3%)**, but are **not direct current inputs**.               |

Check affordability calculations, loan contradictions and conflicting household sizes. Section 4 compares the effect of removing self-reported loan questions from the shorter model.

## 3. Pre-sale model and CRB disagreement

The direct comparison still uses **188 booked accounts** with **55 six-month PAR60 cases**. Simulating a review of each score's highest-risk 38 accounts, the recorded pre-sale score and Metro CRB agree on only **8**; Metro selects **30** others, including **10** later PAR60 cases. Both miss **33** cases; all 188 saved pre-sale scores were below the >0.50 exception threshold.

| Simulated top-20% review lists | Accounts | PAR60 cases |
| :----------------------------- | -------: | ----------: |
| Selected by both               |        8 |           4 |
| Pre-sale only                  |       30 |           8 |
| Metro only                     |       30 |          10 |
| Selected by neither            |      120 |          33 |

On these same 188 accounts, Metro's AUC was **0.633** versus **0.498** for the saved pre-sale score.

## 4. CRB linkage and feature tests

| CRB linkage in the 17,577-account extract            | Accounts | Share |
| :--------------------------------------------------- | -------: | ----: |
| Any linked CRB report                                |    6,815 | 38.8% |
| Latest report with usable Metro score                |    6,026 | 34.3% |
| Linked CRB plus classifiable six-month PAR60 outcome |    4,100 | 23.3% |
| Usable latest Metro plus classifiable outcome        |    3,674 | 20.9% |

Among **6,815** linked accounts, **4,070** are active, **1,401** inactive/in recovery, **126** complete and **1,218** in onboarding/other status on 10 December. Of the **4,100** with a classifiable six-month outcome through 29 November, **1,257** became PAR60. The model test below uses its separate chronological cohort.

We compared the two CRB models using the same 362 review slots.

| CRB model                             |             AUC | PAR60 cases in 362 reviews |
| :------------------------------------ | --------------: | -------------------------: |
| Metro alone                           |           0.568 |                        147 |
| Metro + account count + balance + PPI | **0.607** |              **148** |

For this **CRB-only** challenger, learned feature importance was: balance **29.1%**, account count **22.5%**, balance per account **19.7%**, Metro **14.5%** and PPI **14.1%**.

**CDS2 + CRB (separate retrospective test).** We compared models on the same booked Kenya accounts with at least 18 CDS2 answers, a usable Metro score and a six-month outcome. All recorded scores were at or below 0.50. We reviewed the highest-risk 20% for each model.

| Inputs                                       |    CatBoost AUC | Cases / 22 | XGBoost AUC |   Cases / 22 |
| :------------------------------------------- | --------------: | ---------: | ----------: | -----------: |
| CDS2 questions only                          |           0.585 |          9 |       0.596 |           10 |
| CDS2 + Metro                                 | **0.636** |         10 |       0.607 | **11** |
| CDS2 + Metro + account count + balance + PPI |           0.616 |         10 |       0.619 |           10 |

CatBoost + Metro had the highest AUC; XGBoost + Metro found one more case in one fixed XGBoost setup. Adding count, balance and PPI did not increase cases for either algorithm. The shorter questionnaire experiment below checks submission timing against the first recorded credit score.

**Feature importance: full CDS2 combination (CatBoost)**

| Input                   | Importance |
| :---------------------- | ---------: |
| Metro score             |      10.6% |
| Pump purchase purpose   |       9.8% |
| Financial dependants    |       7.6% |
| Other water sources     |       7.0% |
| Food spending           |       5.6% |
| Main income source      |       5.5% |
| Existing loans          |       5.2% |
| Outstanding balance     |       4.9% |
| Purchase decision maker |       4.4% |
| PPI                     |       4.3% |
| Account count           |       2.2% |
| Other 29 CDS2 inputs    |      32.9% |

For the **CatBoost full model**, the 36 CDS2 questions account for **77.9%** of learned importance and the CRB fields for **22.1%**. These are model-use shares, not fixed weights. The CRB-only test used a separate group of customers.

The incumbent reached **0.550 AUC** on a separate test. In the matched comparison in Section 3, the incumbent scored **0.498 AUC** and Metro scored **0.633**.

**Keep review rules unchanged.** PPI found one extra case. The earlier-data selection rule chose a bureau-PD model that also found **147** cases. On the original benchmark, PPI found **106** cases versus Metro's **109** at the same 20% capacity.

Keep Metro as the benchmark; test CDS2 + Metro first and the full combination as a secondary arm on new mature customers with decision-time inputs.

### Shortening CDS2 at the first recorded credit score

The primary model uses 16 of the original 36 CDS2 questions and Metro. We retrained it after removing three questions from the 19-question version. Those asked whether the customer had outstanding loans, how many loans they took in the last two years and how many were still outstanding.

| Fixed form with Metro | Minimum answers | Coverage | Holdout AUC | PAR60 in top 21 | Mean validation AUC | Average PAR60 in 72 reviews |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous 19 questions | 18 | 98.3% | 0.629 | 8 | 0.617 | 33.5 |
| **Selected 16 questions** | **15** | **98.3%** | **0.616** | **10** | **0.613** | **34.0** |

Both models used the same splits and two repeats of three-fold validation. The paired 95% bootstrap interval for the change in holdout AUC ran from -0.072 to +0.046. The evidence allows both a loss and a gain. We chose the shorter form to reduce reliance on inconsistent disclosures. The two extra cases in the holdout need confirmation on fresh data.

We included questionnaires submitted by the first valid `creditScoreDate` and matched CRB reports dated within the preceding 90 days. The historical extract lacks the time the CRB response arrived. We retained the original training and test assignments. The full 36-question model scored **0.622 AUC** with this timing filter and **0.636** in the original test.

#### Earlier comparisons using an 18-answer minimum

Each model includes Metro. We selected 22 questions by importance on the training accounts, then dropped the three most frequently unanswered questions one at a time. The final step dropped the lowest-ranked remaining question.

| CDS2 questions | Change from previous row                |        Test AUC | PAR60 cases in top 21 | Accounts with at least 18 answers |
| -------------: | :-------------------------------------- | --------------: | --------------------: | --------------------------------: |
|             36 | Full challenger                         |           0.622 |                     9 |                    100% |
|             22 | Keep the 22 highest-ranked questions    |           0.612 |                     9 |                   98.3% |
|             21 | Remove water tank capacity              |           0.618 |                     8 |                   98.3% |
|             20 | Remove household energy source          |           0.628 |                     8 |                   98.3% |
|   **19** | **Remove average monthly income** | **0.629** |           **8** |         **98.3%** |
|             18 | Remove number of sheep                  |           0.614 |                    10 |                   96.3% |

All models scored the same holdout accounts offline. Every holdout account met the 18-answer minimum with 19 questions. The 18-question results include some accounts that would fail that check. Removing the lowest-importance questions first reduced eligibility to 38.5% at 19 questions.

The paired 95% bootstrap interval for the 19-question AUC change versus 22 questions ran from −0.033 to +0.065. The interval includes zero, so the ranking improvement remains uncertain.

#### Earlier experiments with question selection inside each fold

We ran three-fold cross-validation twice. Each fold selected questions using its own training accounts. Each repeat allocated 72 reviews across the three folds.

| Model                                                                            |     Holdout AUC | Mean cross-validation AUC | Average PAR60 cases in 72 reviews |
| :------------------------------------------------------------------------------- | --------------: | ------------------------: | --------------------------------: |
| 36 questions + Metro                                                             |           0.622 |                     0.609 |                              33.0 |
| **22 ranked questions + Metro**                                            | **0.612** |           **0.613** |                    **32.5** |
| 22 questions excluding all six loan questions + Metro                            |           0.629 |                     0.594 |                              33.5 |
| 25 questions excluding all six loan questions + Metro, account count and balance |           0.634 |                     0.598 |                              30.5 |

The 22-question selection caught 33 and 32 cases across the two repeats. Excluding all six loan questions lowered average AUC but caught one more case per repeat on average at the same review capacity. These comparisons reuse the research cohort.

#### Which features remain?

CatBoost's `PredictionValuesChange` measures how much each input influenced the fitted model. We calculated these percentages separately for each model. Metro contributed the largest share in the selected version. The three loan questions accounted for 10.38% in the previous version.

| Feature                     | 22 questions + Metro | 19 questions + Metro | 16 questions + Metro |
| :-------------------------- | -------------------: | -------------------: | ---: |
| Metro score (CRB)           |             13.5810% |              16.252% | 18.765% |
| Purchase purpose            |             10.0221% |               7.404% | 3.828% |
| Main income source          |              7.1868% |               6.737% | 8.909% |
| Financial dependants        |              6.0267% |               8.465% | 8.694% |
| Purchase decision maker     |              6.0173% |               6.391% | 8.248% |
| Food expense                |              5.9738% |               6.272% | 5.924% |
| Other expense               |              5.5882% |               4.342% | 7.415% |
| Water source                |              5.4379% |               9.821% | 9.547% |
| Income left after expenses  |              4.5391% |               6.148% | 5.248% |
| Services income             |              4.5082% |               4.566% | 5.018% |
| Household energy source     |              4.2562% |              Removed | Removed |
| Loans in the last two years |              4.2315% |               3.084% | Removed |
| Has outstanding loans       |              3.4584% |               6.180% | Removed |
| Water tank capacity         |              3.0016% |              Removed | Removed |
| Farm size                   |              2.8994% |               3.870% | 2.642% |
| Number of goats             |              2.7176% |               2.913% | 5.696% |
| Previously owned a pump     |              2.4094% |               2.950% | 3.790% |
| School-fee expense          |              2.3728% |               1.158% | 1.927% |
| Household size              |              1.8025% |               0.711% | 1.611% |
| Number of cows              |              1.4904% |               1.019% | 1.932% |
| Average monthly income      |              1.1396% |              Removed | Removed |
| Number of outstanding loans |              0.7251% |               1.111% | Removed |
| Number of sheep             |              0.6143% |               0.605% | 0.805% |

## 5. Conclusion and decision path

Keep the **>0.50 Credit exception**. Most inactive/recovery cases are in the larger group at or below 0.50; test a fixed-size review queue there before changing routing.

The original 36-question CatBoost model reached 0.636 AUC before the score-time filter. Use the matched comparison above to assess the change from 19 to 16 questions.

1. Use **16 CDS2 questions plus Metro** as the primary v2 model. Keep Metro alone as the benchmark and the model with account count, balance and PPI as a secondary comparison.
2. Track the share answering at least 15 of the 16 questions. Check submitted answers against the actual scoring payload and flag unexpected defaults.
3. Verify CRB availability at scoring, wait for six-month outcomes and compare PAR60 cases in the same 20% review queue before changing live decisions.
