# Employees Who Are Also Customers — Uganda

## Key Highlights

- **176 employees are also customers, mostly commission sales agents.** They hold 207 accounts (156 sold); 53 are installed PAYG sales, the base for the repayment comparison.
- **Employee-customers are repossessed more often than other customers.** 32.1% against 21.4% of installed PAYG accounts sold.
- **Employees who have left are the highest risk.** 45.2% of their accounts repossessed or written off, against 13.6% for active employees.

## Section 1: Who They Are

**Table 1.1: Employee-customers and their accounts by the employee's role**

| Employee role | Employee-customers | Accounts (any status) | Sold | PAYG sold |
|:---|---:|---:|---:|---:|
| FieldSales Agent | 168 | 197 | 151 | 68 |
| Other roles | 8 | 10 | 5 | 0 |
| All employee-customers | 176 | 207 | 156 | 68 |

*Every account they hold, any type or status; the full list is employee_customer_accounts_202611181246_2.csv.*

**Takeaway:** 176 employees hold 207 accounts as customers, of which 156 became a sale; the rest are leads or orders that never closed. 168 (95.5%) of these employees are FieldSales Agents, so they are mostly commission sales agents buying for themselves rather than office staff.

## Section 2: Repayment Against Other Customers

**Table 2.1: Employee-customers against other customers**

| Customers | Accounts sold | Repossessed (% of sold) | Written off (% of sold) | Repo + WO (% of sold) | Pending repossession (% of sold) | Median / avg. % paid at repossession | In arrears (% of sold) | Complete (% of sold) |
|:---|---:|---:|---:|---:|---:|---:|---:|---:|
| Employee-customers | 53 | 16 (30.2%) | 1 (1.9%) | 17 (32.1%) | 0 (0.0%) | 39% / 44% | 9 (17.0%) | 22 (41.5%) |
| Other customers | 1,108 | 235 (21.2%) | 2 (0.2%) | 237 (21.4%) | 36 (3.2%) | 26% / 34% | 154 (13.9%) | 382 (34.5%) |
| Sold to themselves | 2 | 2 (100.0%) | 0 (0.0%) | 2 (100.0%) | 0 (0.0%) | 39% / 39% | 0 (0.0%) | 0 (0.0%) |

*Installed PAYG accounts sold.*

**Table 2.2: Repo + WO rate by year of sale — employee-customers against other customers**

| Sale year | Employee-customer accounts sold | Employee-customers: Repo + WO (% of sold) | Other customers: Repo + WO (% of sold) |
|:---|---:|---:|---:|
| 2024 | 32 | 10 (31.2%) | 112 (26.0%) |

*Sale years with 20+ employee-customer accounts.*

**Takeaway:** 32.1% of employee-customers' 53 installed PAYG accounts are repossessed or written off, against 21.4% for other customers (small numbers, so read the rates with care), with 17.0% in arrears against 13.9%.

## Section 3: By Role and Employee Status

**Table 3.1: Employee-customers by the employee's role**

| Employee role | Accounts sold | Repossessed (% of sold) | Written off (% of sold) | Repo + WO (% of sold) | Pending repossession (% of sold) | Median / avg. % paid at repossession | In arrears (% of sold) | Complete (% of sold) |
|:---|---:|---:|---:|---:|---:|---:|---:|---:|
| FieldSales Agent | 53 | 16 (30.2%) | 1 (1.9%) | 17 (32.1%) | 0 (0.0%) | 39% / 44% | 9 (17.0%) | 22 (41.5%) |

**Table 3.2: Employee-customers by employee status**

| Employee status | Accounts sold | Repossessed (% of sold) | Written off (% of sold) | Repo + WO (% of sold) | Pending repossession (% of sold) | Median / avg. % paid at repossession | In arrears (% of sold) | Complete (% of sold) |
|:---|---:|---:|---:|---:|---:|---:|---:|---:|
| Inactive | 31 | 13 (41.9%) | 1 (3.2%) | 14 (45.2%) | 0 (0.0%) | 31% / 42% | 5 (16.1%) | 9 (29.0%) |
| Active | 22 | 3 (13.6%) | 0 (0.0%) | 3 (13.6%) | 0 (0.0%) | 47% / 50% | 4 (18.2%) | 13 (59.1%) |

**Takeaway:** Employees who have left are the clearest risk: 45.2% of their accounts are repossessed or written off, against 13.6% for active employees, which may suggest that collection weakens once an employee leaves.

## Methodology

**Employee-customers:** accounts whose identification_number matches an employee's identificationNumber in amt.employees (latest record; one employee per ID number, the most recently created; IDs of 5 characters or fewer left out). Employees include commission sales agents  
**Role / status:** the employee's primary role (amt.view_types) and status (Active / Inactive) in AMT  
**Repayment comparison:** installed PAYG accounts with a sale date (a completed installation job sheet: jsf_date, jsf_type INSTALLATION, engineer_recommendation Installed), against all other installed PAYG accounts in the country  
**Outcomes:** status today: Repossession, Write Off, Pending (Pending Repossession / Repossession On Hold), Arrears, Complete (Complete / Over Paid); shares of accounts sold  
**% paid at repossession:** Total_Paid ÷ Total_Price on the repossessed accounts; median / average  
**Sold to themselves:** the employee is also the selling agent (salesAgents) on the account  
**List:** employee_customer_accounts_202611181246_2.csv: every employee-customer account with names and ID numbers (git-ignored; share with care)  
**Data:** ClickHouse snapshot 18 Nov 2026 12:46 (202611181246); ID numbers hashed for the comparison  

**Prepared by:** Data Team  
**Date:** Nov. 18, 2026  
**Period Covered:** April 13, 2023 – November 18, 2026
