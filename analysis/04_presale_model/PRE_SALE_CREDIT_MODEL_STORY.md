# Pre-sale score and repayment risk: Credit review

**Credit review | Portfolio extract: 10 December 2026 | Research update: 10 December 2026**

## Objectives

SunCulture scores PAYG applicants before sale. This review covers:

- Account outcomes and the current score's ranking of later repayment trouble.
- CDS2 question value and data quality.
- Disagreement between the pre-sale model and CRB.
- Results from adding CRB to the risk model.

Decision: improve question capture and run a shadow challenger. Keep current approval rules.

## Context

The latest extract covers **17,577 booked PAYG accounts** (17,570 customers) with sale and recorded score dates from 1 February 2025, read on 10 December 2026 at 11:54 EAT. The filter uses `creditScoreDate`. Scores **above 0.50** trigger Credit review, not automatic rejection.

## Key Highlights

- **Most remain active:** 11,672/17,577 (66.4%) are active; 4,801 are in arrears. Another 2,878 (16.4%) are in the broader inactive/recovery group, including pending repossession.
- **Ranking is weak:** on 1,721 later accounts, the pre-sale score's six-month AUC was **0.550**. Put simply, when comparing one customer who later became 60+ days late with one who did not, the score ranked the later payer as riskier about **55%** of the time; chance is 50%.
- **The >0.50 group receives intervention:** 712 booked accounts crossed the exception threshold. **291/712 (40.9%)** are now inactive/in recovery, while **2,587** such cases sit at or below 0.50. These outcomes do not measure the effect of Credit's intervention.
- **Primary shadow challenger:** CDS2 + Metro CatBoost reached **0.636 AUC** on a **108-account** test.
- **Secondary PPI arm:** on a separate **1,806-customer** test, Metro + account count + balance + PPI reached **0.607 AUC** versus **0.568** for Metro, finding **148 vs 147** PAR60 cases in 362 reviews.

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

On a separate later-sales test of **1,721 accounts and 501 six-month PAR60 events**, the recorded score reached **AUC 0.550**.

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

**Takeaway:** check affordability calculations, loan contradictions and conflicting household-size answers. ***The removal experiments found no reliable benefit from dropping questions.***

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

Of **1,806 later customers**, **534** became PAR60. Both models filled the same **362 review slots**; the cases found below are within those slots:

| CRB model                             |             AUC | PAR60 cases in 362 reviews |
| :------------------------------------ | --------------: | -------------------------: |
| Metro alone                           |           0.568 |                        147 |
| Metro + account count + balance + PPI | **0.607** |              **148** |

For this **CRB-only** challenger, learned feature importance was: balance **29.1%**, account count **22.5%**, balance per account **19.7%**, Metro **14.5%** and PPI **14.1%**.

**CDS2 + CRB (separate retrospective test).** The 359 booked Kenya accounts each had at least 18 CDS2 answers, a usable Metro score and a six-month outcome; their saved scores were all at or below 0.50. Each model trained on 251 accounts and tested on the same 108 (**33 PAR60 cases**), with **22 review slots** (20%).

| Inputs                                       |    CatBoost AUC | Cases / 22 | XGBoost AUC |   Cases / 22 |
| :------------------------------------------- | --------------: | ---------: | ----------: | -----------: |
| CDS2 questions only                          |           0.585 |          9 |       0.596 |           10 |
| CDS2 + Metro                                 | **0.636** |         10 |       0.607 | **11** |
| CDS2 + Metro + account count + balance + PPI |           0.616 |         10 |       0.619 |           10 |

CatBoost + Metro had the highest AUC; XGBoost + Metro found one more case in one fixed XGBoost setup. Adding count, balance and PPI did not increase cases for either algorithm. This test is retrospective: **351/359** CDS2 completion dates followed sale.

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

For the **CatBoost full model**, the 36 CDS2 questions account for **77.9%** of learned importance and the CRB fields for **22.1%**. These are model-use shares, not fixed weights. This 108-account test is separate from the 1,806-customer CRB-only test.

The recorded incumbent score had **0.550 AUC on a separate 1,721-account test**. Its direct matched comparison is with Metro on 188 accounts (**0.498 versus 0.633 AUC**, Section 3).

**Keep review rules unchanged.** PPI found one extra case. The earlier-data selection rule chose a bureau-PD model that also found **147** cases. On the original 1,405-customer benchmark, PPI found **106** cases versus Metro's **109** at the same 20% capacity.

Keep Metro as the benchmark; test CDS2 + Metro first and the full combination as a secondary arm on new mature customers with decision-time inputs.

## 5. Conclusion and decision path

Keep the **>0.50 Credit exception**. Most inactive/recovery cases are in the larger group at or below 0.50; test a fixed-size review queue there before changing routing.

The highest CDS2 challenger AUC was **0.636** for CatBoost with CDS2 + Metro (108-account test). The separate CRB-only PPI challenger reached **0.607 AUC** (1,806-customer test). These results use different customers.

1. **Primary challenger:** CDS2 + Metro, with Metro alone as the benchmark. Compare CatBoost and XGBoost on the same customers. Keep account count, balance and PPI as a secondary.
2. **Validation gate:** capture CDS2 answers and CRB data at scoring, wait for six-month outcomes, and compare PAR60 cases found in the same 20% review queue. Change routing only if the challenger finds more cases at equal capacity.
