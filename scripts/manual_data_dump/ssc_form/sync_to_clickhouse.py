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
GOOGLE_SHEET_ID = '10LA9WmOxkhAZntbh0vcB3olXDaUNU6qvipBljpHYFXs'
SHEET_NAME           = 'Form Responses 1'
CLICKHOUSE_HOST      = os.environ['SC_CH_DB_HOST']
CLICKHOUSE_PORT      = int(os.environ.get('SC_CH_DB_PORT', '8443'))
CLICKHOUSE_USER      = os.environ['SC_CH_DB_USER']
CLICKHOUSE_PASS      = os.environ['SC_CH_DB_PASSWORD']
CLICKHOUSE_DB        = 'manual_data_dump'
CLICKHOUSE_TABLE     = 'ssc_cleanliness_assessment'

# ===============================
# LOGGING
# ===============================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
    logging.FileHandler('sync.log'),
    ]
)

# ===============================
# GOOGLE SHEETS → DATAFRAME
# ===============================
logging.info('Connecting to Google Sheets...')

scopes = ['https://www.googleapis.com/auth/spreadsheets.readonly']
creds  = Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE, scopes=scopes)
gc     = gspread.authorize(creds)

worksheet = gc.open_by_key(GOOGLE_SHEET_ID).worksheet(SHEET_NAME)
df        = pd.DataFrame(worksheet.get_all_records())

logging.info(f'Fetched {len(df)} rows from Google Sheets.')

# ===============================
# CLEANUP
# ===============================
# Rename columns: replace spaces and special characters with underscores
df = df.rename(columns={
    'Timestamp':                                                              'Timestamp',
    'Rate the cleanliness of countertops, shelves, and floors.':             'Rate_the_cleanliness_of_countertops_shelves_and_floors',
    'Rate how well products are organized and displayed.':                   'Rate_how_well_products_are_organized_and_displayed',
    'Rate the orderliness of storage spaces and stock rooms.':               'Rate_the_orderliness_of_storage_spaces_and_stock_rooms',
    'Rate the proper disposal of waste and adherence to recycling.':         'Rate_the_proper_disposal_of_waste_and_adherence_to_recycling',
    'Rate the general impression and ambiance of the shop.':                 'Rate_the_general_impression_and_ambiance_of_the_shop',
    'SSC location.':                                                         'SSC_location'
})

# Convert timestamp to datetime
df['Timestamp'] = pd.to_datetime(df['Timestamp'], errors='coerce')

# Drop rows where timestamp is null
initial_rows = len(df)
df = df[df['Timestamp'].notnull()]
dropped_rows = initial_rows - len(df)
if dropped_rows > 0:
    logging.warning(f'Dropped {dropped_rows} rows because timestamp was null')

# Replace NaN with None for ClickHouse
df = df.where(pd.notnull(df), None)

# Ensure string columns are strings
string_cols = [
    'Rate_the_cleanliness_of_countertops_shelves_and_floors',
    'Rate_how_well_products_are_organized_and_displayed',
    'Rate_the_orderliness_of_storage_spaces_and_stock_rooms',
    'Rate_the_proper_disposal_of_waste_and_adherence_to_recycling',
    'Rate_the_general_impression_and_ambiance_of_the_shop',
    'SSC_location'
]
for col in string_cols:
    if col in df.columns:
        df[col] = df[col].apply(lambda x: str(x) if x is not None else None)

logging.info(f'Data cleaned. {len(df)} rows ready to insert.')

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
# CREATE TABLE IF NOT EXISTS
# ===============================
ch.command(f"""
CREATE TABLE IF NOT EXISTS {CLICKHOUSE_DB}.{CLICKHOUSE_TABLE} (
    Timestamp                                               DateTime('Africa/Nairobi'),
    Rate_the_cleanliness_of_countertops_shelves_and_floors  Nullable(String),
    Rate_how_well_products_are_organized_and_displayed      Nullable(String),
    Rate_the_orderliness_of_storage_spaces_and_stock_rooms  Nullable(String),
    Rate_the_proper_disposal_of_waste_and_adherence_to_recycling Nullable(String),
    Rate_the_general_impression_and_ambiance_of_the_shop    Nullable(String),
    SSC_location                                            Nullable(String),
    synced_at                                               DateTime('Africa/Nairobi') DEFAULT now()
)
ENGINE = ReplacingMergeTree(synced_at)
ORDER BY Timestamp
""")

# ===============================
# TRUNCATE AND RELOAD
# ===============================
logging.info('Truncating existing data...')
ch.command(f"TRUNCATE TABLE IF EXISTS {CLICKHOUSE_DB}.{CLICKHOUSE_TABLE}")

logging.info('Inserting new data...')
ch.insert_df(
    table=f"{CLICKHOUSE_DB}.{CLICKHOUSE_TABLE}",
    df=df
)

logging.info(f'Successfully loaded {len(df)} rows into {CLICKHOUSE_TABLE}')
print(f'Successfully loaded {len(df)} rows into {CLICKHOUSE_TABLE}')