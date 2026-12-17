# CLASP device IDs → ClickHouse

Keep `adx.clasp_prospect_device_ids` in step with the CLASP device ID sheets.

| Script | Sheet |
|---|---|
| `clasp_dev_ids.py` | CLASP device IDs (Sheet1) |
| `clasp_dev_ids_next_for_integration.py` | "Next For Integration" tab |
| `clasp_dev_ids_remove.py` | Device IDs to remove (Sheet1) |

Credentials and setup are the same as `scripts/manual_data_dump/` (`SC_CH_DB_*` and `GOOGLE_SERVICE_ACCOUNT_FILE` in `.env`; requirements in `scripts/manual_data_dump/requirements.txt`). Run by hand: `python clasp_dev_ids.py`.
