# Insurance (SunCulture Protect) monthly scripts

Two monthly pulls from ClickHouse that feed the SunCulture Protect / insurance work.

| Script | What it does | Output |
|---|---|---|
| `climate_insurance.py` | New PAYG customers to enrol on climate insurance: `marts.mart_accounts` rows with `accountType='PAYG'`, engineer recommendation `Installed`, `jsf_date` in the month and `sale_date` on or after `--sale-from` (default 2025-10-01). Adds next-of-kin relationship from `sales-service.next_of_kin_details`. One row per account (latest modified). | `climate_insurance_YYYY_MM.csv` |
| `new_insurance_report.py` | New insurance customers for the month from `soil_testing_prod.policies`: first successful policy starts in the month, or first successful policy is a climate product created in the month. Adds country, policy flags, active status and sale/installment dates from `mart_accounts`, and prints a summary. | `new_insurance_customers_YYYYMM.xlsx` |

## Run

```bash
pip install -r requirements.txt
python climate_insurance.py --year 2026 --month 11
python new_insurance_report.py --year 2026 --month 11
```

## Credentials

Read from a `.env` (repo root or this folder): `CLICKHOUSE_HOST`, `CLICKHOUSE_PORT`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_DATABASE` (default `marts`). Names are listed in the root `.env.example`. Never commit `.env`.

## Notes

- Outputs hold customer names, IDs and phone numbers. They are git-ignored; share them through the drive, not the repo.
- `constituency` is filled from `District` (set `DISTRICT_AS_CONSTITUENCY = False` in `climate_insurance.py` to drop it). Date of birth is not included (under 10% filled).
