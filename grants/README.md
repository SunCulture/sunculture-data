# Grants

Scripts used to prepare submissions and reconcile accounts for the results-based financing (RBF) grant programmes. Each folder has its own README.

| Folder | Programme | What the scripts do |
|---|---|---|
| [bgfa/](bgfa/) | BGFA | Format the Prospect upload (installations, payments, customers, agents) and remove double-dipped units |
| [clasp_gender/](clasp_gender/) | CLASP Gender | Force sales into the CLASP back-office template, check ID / contract photos with OCR, check rejected sales |
| [ueccc/](ueccc/) | UECCC | Build the UECCC claim upload: duplicates, price, photos, ID check with OCR, form rules |
| [rbf/](rbf/) | All RBF programmes | Sync the RBF Google Sheet to ClickHouse (feeds the RBF Sales Tracker dashboard) and reconcile it |

The RBF Sales Tracker dashboard is in [`dashboards/powerbi/global/rbf/rbf_sales_tracker_v2/`](../dashboards/powerbi/global/rbf/rbf_sales_tracker_v2/).

## Data stays out of git

Submissions, verdicts, ID photos, OCR caches and ledgers contain customer data (names, phone numbers, national IDs, photos). Keep them in the team's shared drive, not here. `grants/.gitignore` blocks the usual files; check `git status` before every commit. The only CSVs committed are the empty back-office templates (column names, field types and rules).

## Credentials

No script holds a password, key or sheet ID. They are read from environment variables, or from a `.env` file in the repo root (loaded automatically when `python-dotenv` is installed). Names are listed in the root `.env.example`.

| Variable | Used by |
|---|---|
| `SC_CH_DB_HOST`, `SC_CH_DB_PORT`, `SC_CH_DB_USER`, `SC_CH_DB_PASSWORD` | `bgfa/prospect_master_1.py` (read), `rbf/rbf.py` (read and **write** to `manual_data_dump`: needs a user with write access) |
| `GOOGLE_SERVICE_ACCOUNT_FILE` | `rbf/rbf.py`: path to the service-account JSON that can read the RBF sheet |
| `RBF_SHEET_ID` | `rbf/rbf.py`: ID of the RBF Google Sheet |
| `GCP_VISION_KEY_FILE` (or `GOOGLE_APPLICATION_CREDENTIALS`) | `ueccc/ueccc.py --provider vision`: path to the Google Cloud Vision key JSON |
| `ANTHROPIC_API_KEY` | `ueccc/ueccc.py` (default provider) and `clasp_gender/ocr/rejected_sales/review_check.py` (optional vision) |
| `GEMINI_API_KEY` | `ueccc/ueccc.py --provider gemini` |

## Setup

```
pip install pandas numpy openpyxl requests rapidfuzz easyocr clickhouse-connect gspread google-auth python-dotenv
```

Extra packages for the OCR scripts are in each folder's `requirements.txt`.
