# RBF register sync and recon

The RBF register is a Google Sheet with one tab per programme (BGFA, UECCC, Clasp Gender, GIZ, QCF, ENDEV RVO, ABINDEV, GreenMax, PUFF …) plus Unfunded tabs. These scripts load it into ClickHouse, where the [RBF Sales Tracker](../../dashboards/powerbi/global/rbf/rbf_sales_tracker_v2/) reads it (Power BI dataflow `accounts_under_rbf`).

## `rbf.py` – sync

- Reads the tabs listed in `INCLUDE_SHEETS` (a new tab is ignored until it is added there).
- Fixes mixed date formats (checked against `marts.mart_accounts`), header variations and swapped columns.
- Adds unfunded units from the mart automatically.
- Writes `manual_data_dump.accounts_under_rbf` and a dated copy in `manual_data_dump.accounts_under_rbf_history` (one snapshot per run).

```
python rbf.py            # full sync
python rbf.py --inspect  # print what it finds per tab, no writes
```

Needs `GOOGLE_SERVICE_ACCOUNT_FILE`, `RBF_SHEET_ID` and the `SC_CH_DB_*` variables for a ClickHouse user that can **write** to `manual_data_dump` (see [`../README.md`](../README.md)). Logs to `sync_rbf_accounts.log`.

## `run_rbf_sync.bat` – schedule

Runs `rbf.py` from this folder. Windows Task Scheduler runs it on the **15th** and at **month end** ("RBF sync - 15th", "RBF sync - month end"). Set `PYTHON` to a full `python.exe` path if `python` is not on the task's PATH. Output goes to `sync_rbf_scheduled.log`.

## SQL

| File | What it answers |
|---|---|
| `rbf_recon.sql` | Per programme: rows in the register vs what the dashboard can count, and why rows drop out |
| `rbf_history_queries.sql` | Which snapshots exist; what moved between two dates (e.g. left Unfunded, and where it went) |

## Notes

`RECON_NOTES_2026-12-11.md`: the 11 Dec 2026 reconciliation of the register against the dashboard.

Known register issues (Dec 2026): 41 repeated UECCC lines, and 4 register accounts not in `accounts_mv` (63107, 158664, 159575, 181537). The dashboard counts each account once and adds the 4 from the register.
