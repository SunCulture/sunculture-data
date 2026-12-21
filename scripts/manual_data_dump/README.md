# manual_data_dump: Google Sheet → ClickHouse syncs

Each script reads a Google Sheet (or Drive file) with the Google service account and reloads a table in ClickHouse (`manual_data_dump`). The dataflows and dashboards read from those tables.

| Folder | Script | Source | ClickHouse table | Feeds | When to run |
|---|---|---|---|---|---|
| `ssc_form/` | `sync_to_clickhouse.py` | SSC form responses sheet, tab "Form Responses 1" | `ssc_cleanliness_assessment` (truncate and reload) | SSC dataflow → SSC Dashboard | After new form responses |
| `carbon_safeguards/` | `carbon_safeguards.py` | Training Log sheet; LSC Consultation Matrix (.xlsx in Drive) | `carbon_training_log`, `carbon_lsc_consultation_matrix` (swapped in through a staging table, never left empty) | Carbon Dashboard - KE (safeguards) | When the sheets change |
| `customer_contracts/` | `payg.py` | PAYG sheet (ManualSheet) and Cash Customers sheet | `customer_contracts_tracker` | Carbon Dashboard - KE (contracts) | Weekly: Sunday evening or Monday morning |

None of these is scheduled yet; they are run by hand.

## Run

```bash
pip install -r requirements.txt
python ssc_form/sync_to_clickhouse.py
python carbon_safeguards/carbon_safeguards.py
python customer_contracts/payg.py
```

## Credentials

Read from `.env` (repo root): `SC_CH_DB_HOST`, `SC_CH_DB_PORT`, `SC_CH_DB_USER`, `SC_CH_DB_PASSWORD` (a ClickHouse user that can write to `manual_data_dump`), and `GOOGLE_SERVICE_ACCOUNT_FILE` (path to the service-account JSON key; defaults to `credentials.json` in the working folder). The sheets must be shared with the service account's email. Never commit the key or `.env`.

Each script writes a `.log` file in the folder it is run from.
