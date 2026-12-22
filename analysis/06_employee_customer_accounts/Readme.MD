# Analysis 6 - Employees Who Are Also Customers

Employees who also hold accounts as customers, and how they repay compared with other customers. One report per country (Kenya, Uganda), plus the full list of their accounts as a CSV.

A customer is an employee-customer when the account's `identification_number` matches an employee's `identificationNumber` in `amt.employees` (latest record per employee; one employee per ID number, the most recently created; IDs of 5 characters or fewer left out as placeholders). The employee's role comes from `amt.view_types` via `primaryRoleId`. Most "employees" in AMT are commission sales agents (FieldSales, POP), not office staff.

## Report

| Section | What it shows |
|---|---|
| Key Highlights | The main findings |
| 1. Who They Are | Employee-customers and all their accounts (any type or status), by role |
| 2. Repayment Against Other Customers | Installed PAYG accounts sold: repossessed, written off, pending, in arrears, complete, % paid; overall and by sale year; accounts employees sold to themselves |
| 3. By Role and Employee Status | The same outcomes by the employee's role, and active vs inactive employees |
| Methodology | Definitions, matching rules, data snapshot |

## Folder layout

```
06_employee_customer_accounts/
├── queries/
│   ├── employees.sql                    one row per ID number: employee id, role, status (ID hashed)
│   ├── customer_accounts.sql            every account, customer ID number hashed (for the comparison)
│   └── employee_customer_accounts.sql   the list: every employee-customer account with names and ID numbers
├── scripts/
│   ├── extract.py                       runs the queries, saves / loads the data pulls
│   ├── builder.py                       cleaning and tables
│   └── generator.py                     report (reuses the 02 report layout)
└── output/
    ├── employee_customers_review_<country>_<stamp>.md / .docx
    ├── employee_customer_accounts_<stamp>.csv   the list (names and ID numbers: git-ignored, share with care)
    └── data/                                    data pulls (git-ignored)
```

## How to run

From the repo root, with the project virtual environment:

```powershell
uv run python analysis/06_employee_customer_accounts/scripts/builder.py --fresh --docx   # new pull, Markdown + Word
uv run python analysis/06_employee_customer_accounts/scripts/builder.py                  # latest saved pull
uv run python analysis/06_employee_customer_accounts/scripts/builder.py --country kenya
uv run python analysis/06_employee_customer_accounts/scripts/builder.py --snapshot 202611181246
uv run python analysis/06_employee_customer_accounts/scripts/builder.py --list-snapshots
uv run python analysis/06_employee_customer_accounts/scripts/extract.py                  # new pull only, no report
```

Every run writes a new list CSV and new reports named with the time of the run. The report layout (count (rate) columns, heatmaps in Word, fonts) comes from `analysis/02_repossesions_and_writeoffs/scripts/generator.py` and `analysis/_templates/docx_styles.py`.
