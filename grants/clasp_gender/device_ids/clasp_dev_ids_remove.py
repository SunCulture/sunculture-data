import pandas as pd
import gspread
import clickhouse_connect
from google.oauth2.service_account import Credentials
import logging
import os
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# ===============================
# CONFIG
# ===============================
SERVICE_ACCOUNT_FILE = os.environ.get('GOOGLE_SERVICE_ACCOUNT_FILE', 'credentials.json')
GOOGLE_SHEET_ID      = '143zRC125X7EaW94Uj9aq2lAR9ggRrTW4CMteKPbpNdg'
SHEET_NAME           = 'Sheet1'
CLICKHOUSE_HOST      = os.environ['SC_CH_DB_HOST']
CLICKHOUSE_PORT      = int(os.environ.get('SC_CH_DB_PORT', '8443'))
CLICKHOUSE_USER      = os.environ['SC_CH_DB_USER']
CLICKHOUSE_PASS      = os.environ['SC_CH_DB_PASSWORD']
CLICKHOUSE_DB        = 'adx'
CLICKHOUSE_TABLE     = 'clasp_prospect_device_ids'

# ===============================
# LOGGING
# ===============================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('sync_clasp_device_ids_remove.log'),
    ]
)

# ===============================
# GOOGLE SHEETS -> DATAFRAME
# ===============================
logging.info('Connecting to Google Sheets...')

scopes = ['https://www.googleapis.com/auth/spreadsheets.readonly']
creds  = Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE, scopes=scopes)
gc     = gspread.authorize(creds)

worksheet = gc.open_by_key(GOOGLE_SHEET_ID).sheet1
df        = pd.DataFrame(worksheet.get_all_records())

logging.info(f'Fetched {len(df)} rows from Google Sheets.')

# ===============================
# CLEANUP
# ===============================
df['deviceId'] = df['deviceId'].astype(str).str.strip()
df = df[df['deviceId'] != '']

# Drop duplicate device_ids within the sheet itself, keep first occurrence
before_dedup = len(df)
df = df.drop_duplicates(subset='deviceId', keep='first')
if before_dedup - len(df) > 0:
    logging.warning(f'Dropped {before_dedup - len(df)} duplicate deviceId rows from sheet.')

device_ids_to_remove = df['deviceId'].tolist()

logging.info(f'{len(device_ids_to_remove)} unique device_ids to remove from sheet.')

# ===============================
# CLICKHOUSE CONNECTION
# ===============================
logging.info('Connecting to ClickHouse...')

ch = clickhouse_connect.get_client(
    host=CLICKHOUSE_HOST,
    port=CLICKHOUSE_PORT,
    username=CLICKHOUSE_USER,
    password=CLICKHOUSE_PASS,
    database=CLICKHOUSE_DB,
    secure=True
)

# ===============================
# ONLY REMOVE DEVICE_IDS THAT EXIST
# ===============================
existing_ids = {row[0] for row in ch.query(
    f"SELECT device_id FROM {CLICKHOUSE_DB}.{CLICKHOUSE_TABLE}"
).result_rows}
logging.info(f'{len(existing_ids)} device_ids currently present in ClickHouse.')

ids_to_delete = [d for d in device_ids_to_remove if d in existing_ids]
logging.info(f'{len(ids_to_delete)} device_ids from the sheet match existing rows and will be removed.')

if len(ids_to_delete) > 0:
    ch.command(
        f"ALTER TABLE {CLICKHOUSE_DB}.{CLICKHOUSE_TABLE} DELETE WHERE device_id IN {{ids:Array(String)}}",
        parameters={'ids': ids_to_delete}
    )
    logging.info(f'Successfully queued removal of {len(ids_to_delete)} rows from {CLICKHOUSE_TABLE}')
    print(f'Successfully queued removal of {len(ids_to_delete)} rows from {CLICKHOUSE_TABLE}')
else:
    logging.info('No matching device_ids found in ClickHouse. Nothing to do.')
    print('No matching device_ids found in ClickHouse. Nothing to do.')

# python "SSC FORMs\clasp_dev_ids_remove.py"