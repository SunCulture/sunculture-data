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
GOOGLE_SHEET_ID      = '1iKzKUt5FlPeR309wnj6ci5BpvgEJzU7AfFhUgwP0ATE'
WORKSHEET_GID        = 1518595219  # 'Next For Intergrataion (80)' tab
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
        logging.FileHandler('sync_clasp_dev_ids_next_for_integration.log'),
    ]
)

# ===============================
# GOOGLE SHEETS -> DATAFRAME
# ===============================
logging.info('Connecting to Google Sheets...')

scopes = ['https://www.googleapis.com/auth/spreadsheets.readonly']
creds  = Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE, scopes=scopes)
gc     = gspread.authorize(creds)

worksheet = gc.open_by_key(GOOGLE_SHEET_ID).get_worksheet_by_id(WORKSHEET_GID)
df        = pd.DataFrame(worksheet.get_all_records())

logging.info(f'Fetched {len(df)} rows from Google Sheets.')

# ===============================
# CLEANUP
# ===============================
df['device_id'] = df['serial_number'].astype(str).str.strip()
df = df[df['device_id'] != '']

# Drop duplicate device_ids within the sheet itself, keep first occurrence
before_dedup = len(df)
df = df.drop_duplicates(subset='device_id', keep='first')
if before_dedup - len(df) > 0:
    logging.warning(f'Dropped {before_dedup - len(df)} duplicate device_id rows from sheet.')

# added_date: default to today (Africa/Nairobi)
today_nairobi = pd.Timestamp.now(tz='Africa/Nairobi').date()
df['added_date'] = today_nairobi

# added_by / notes: default values
df['added_by'] = 'Austin'
df['notes'] = ''

df = df[['device_id', 'added_date', 'added_by', 'notes']]

logging.info(f'Data cleaned. {len(df)} unique device_id rows in sheet.')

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
# ONLY INSERT NEW DEVICE_IDS
# ===============================
existing_ids = {row[0] for row in ch.query(
    f"SELECT device_id FROM {CLICKHOUSE_DB}.{CLICKHOUSE_TABLE}"
).result_rows}
logging.info(f'{len(existing_ids)} device_ids already present in ClickHouse.')

new_df = df[~df['device_id'].isin(existing_ids)]
logging.info(f'{len(new_df)} new device_ids to insert.')

if len(new_df) > 0:
    ch.insert_df(
        table=f"{CLICKHOUSE_DB}.{CLICKHOUSE_TABLE}",
        df=new_df
    )
    logging.info(f'Successfully inserted {len(new_df)} new rows into {CLICKHOUSE_TABLE}')
    print(f'Successfully inserted {len(new_df)} new rows into {CLICKHOUSE_TABLE}')
else:
    logging.info('No new device_ids to insert. Nothing to do.')
    print('No new device_ids to insert. Nothing to do.')

# python "SSC FORMs\clasp_dev_ids_next_for_integration.py"
