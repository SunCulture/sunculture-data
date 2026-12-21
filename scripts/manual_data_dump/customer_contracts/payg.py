# python payg.py
import time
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
GOOGLE_SHEET_ID_PAYG = '17EmLOpKQ824H5j9C5se46fmxqfhNw5Q5Hn3ikF5lffI'
GOOGLE_SHEET_ID_CASH = '1ijctsMCTu_LcXHaLfm43JpOQyyapf5T04Sni0axSqcY'
SHEET_NAME      = 'ManualSheet'
SHEET_NAME_CASH  = 'Cash Customers'
CLICKHOUSE_HOST  = os.environ['SC_CH_DB_HOST']
CLICKHOUSE_PORT  = int(os.environ.get('SC_CH_DB_PORT', '8443'))
CLICKHOUSE_USER  = os.environ['SC_CH_DB_USER']
CLICKHOUSE_PASS  = os.environ['SC_CH_DB_PASSWORD']
CLICKHOUSE_DB    = 'manual_data_dump'
CLICKHOUSE_TABLE = 'customer_contracts_tracker'

# ===============================
# LOGGING
# ===============================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('sync_manual_sheet.log'),
        logging.StreamHandler()
    ]
)


def connect_clickhouse(retries=12, delay=10):
    """Connecting wakes an idle ClickHouse Cloud service; retry until it's up."""
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            client = clickhouse_connect.get_client(
                host=CLICKHOUSE_HOST,
                port=CLICKHOUSE_PORT,
                username=CLICKHOUSE_USER,
                password=CLICKHOUSE_PASS,
                database=CLICKHOUSE_DB,
                secure=True,
                connect_timeout=15,
                send_receive_timeout=600,
            )
            client.command("SELECT 1")  # confirm it's actually awake
            logging.info(f"Connected to ClickHouse on attempt {attempt}.")
            return client
        except Exception as e:
            last_err = e
            logging.info(f"ClickHouse connect attempt {attempt}/{retries} failed "
                         f"(service may be waking up). Retrying in {delay}s...")
            time.sleep(delay)
    raise ConnectionError(f"Could not connect to ClickHouse after {retries} attempts: {last_err}")

# ===============================
# REQUIRED COLUMNS
# ===============================
# Sheet header -> table column. Only these are taken from each sheet; any other
# columns added to the sheets are ignored. If one of these headers is renamed or
# removed, the sync stops with an error instead of loading incomplete data.
REQUIRED_COLUMNS = {
    'Account Ref':        'Account_Ref',
    'Customer Names':     'Customer_Names',
    'Product':            'Product',
    'Credit Sale':        'Credit_Sale',
    'Deposits':           'Deposits',
    'Installment Amount': 'Installment_Amount',
    'JSF Date':           'JSF_Date',
    'JSF Engineer':       'JSF_Engineer',
    '/':                  'Slash',
    'Received':           'Received',
    'Date Recorded':      'Date_Recorded',
    'Month':              'Month',
    'Year':               'Year',
    'Account Type':       'Account_Type',
}


def load_sheet(gc, sheet_id, worksheet_name, source):
    """Fetch a worksheet and return only the required columns, renamed for the table."""
    logging.info(f'Fetching {source} sheet: {worksheet_name}...')
    rows = gc.open_by_key(sheet_id).worksheet(worksheet_name).get_values()
    headers = [h.strip() for h in rows[0]]

    missing = [h for h in REQUIRED_COLUMNS if h not in headers]
    if missing:
        raise ValueError(
            f"{source} sheet '{worksheet_name}' is missing required column(s) {missing}. "
            f"Current headers: {headers}. Restore these header names in the sheet and re-run."
        )

    # Read by position so blank, duplicate or extra headers elsewhere don't matter
    positions = {h: headers.index(h) for h in REQUIRED_COLUMNS}
    data = [[row[i] if i < len(row) else '' for i in positions.values()] for row in rows[1:]]
    df = pd.DataFrame(data, columns=list(REQUIRED_COLUMNS.values()))
    df['source'] = source

    extra = [h for h in headers if h and h not in REQUIRED_COLUMNS]
    if extra:
        logging.info(f'{source}: ignoring extra columns {extra}')
    logging.info(f'Fetched {len(df)} rows from {source} sheet.')
    return df


# ===============================
# GOOGLE SHEETS → DATAFRAME
# ===============================
logging.info('Connecting to Google Sheets...')

scopes = ['https://www.googleapis.com/auth/spreadsheets.readonly']
creds  = Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE, scopes=scopes)
gc     = gspread.authorize(creds)

df_payg = load_sheet(gc, GOOGLE_SHEET_ID_PAYG, SHEET_NAME, 'PAYG')
df_cash = load_sheet(gc, GOOGLE_SHEET_ID_CASH, SHEET_NAME_CASH, 'CASH')

# --- Combine ---
df = pd.concat([df_payg, df_cash], ignore_index=True)
logging.info(f'Combined total: {len(df)} rows.')

# ===============================
# LOAD SUMMARY
# ===============================
payg_count = len(df_payg)
cash_count = len(df_cash)
total = payg_count + cash_count
logging.info(f'Added {payg_count} PAYG customers and {cash_count} CASH customers. Total entries in table: {total}.')
print(f'Added {payg_count} PAYG customers and {cash_count} CASH customers. Total entries in table: {total}.')

# ===============================
# CLEANUP
# ===============================
# Convert date columns
for date_col in ['JSF_Date', 'Date_Recorded']:
    if date_col in df.columns:
        df[date_col] = pd.to_datetime(df[date_col], errors='coerce')

# Convert numeric columns — strip commas first
for num_col in ['Credit_Sale', 'Deposits', 'Installment_Amount', 'Year']:
    if num_col in df.columns:
        df[num_col] = df[num_col].astype(str).str.replace(',', '').str.strip()
        df[num_col] = pd.to_numeric(df[num_col], errors='coerce').fillna(0)
 
# Drop rows where both Account_Ref and Customer_Names are empty
initial_rows = len(df)
df = df[~((df['Account_Ref'].replace('', None).isnull()) & (df['Customer_Names'].replace('', None).isnull()))]
dropped_rows = initial_rows - len(df)
if dropped_rows > 0:
    logging.warning(f'Dropped {dropped_rows} empty rows.')

# Replace NaN with None for ClickHouse
df = df.where(pd.notnull(df), None)

# Fill string columns with empty string
string_cols = ['Account_Ref', 'Customer_Names', 'Product', 'JSF_Engineer', 'Slash', 'Month', 'Received', 'Account_Type', 'source']
for col in string_cols:
    if col in df.columns:
        df[col] = df[col].apply(lambda x: str(x) if x is not None else '').fillna('')

logging.info(f'Data cleaned. {len(df)} rows ready to insert.')

# ===============================
# CLICKHOUSE CONNECTION
# ===============================
logging.info('Connecting to ClickHouse...')

ch = connect_clickhouse()

# ===============================
# DROP AND RECREATE TABLE
# ===============================
logging.info('Recreating table...')
ch.command(f"DROP TABLE IF EXISTS {CLICKHOUSE_DB}.{CLICKHOUSE_TABLE}")

ch.command(f"""
CREATE TABLE {CLICKHOUSE_DB}.{CLICKHOUSE_TABLE} (
    Account_Ref         String,
    Customer_Names      String,
    Product             String,
    Credit_Sale         Float64,
    Deposits            Float64,
    Installment_Amount  Float64,
    JSF_Date            Nullable(Date),
    JSF_Engineer        String,
    Slash               String,
    Received            String,
    Date_Recorded       Nullable(Date),
    Month               String,
    Year                Int32,
    Account_Type        String,
    source              String,
    synced_at           DateTime('Africa/Nairobi') DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY tuple()
""")

# ===============================
# INSERT DATA (chunked, with retries)
# ===============================
logging.info('Inserting new data...')

BATCH_SIZE = 5000
table_name = f"{CLICKHOUSE_DB}.{CLICKHOUSE_TABLE}"

for start in range(0, len(df), BATCH_SIZE):
    batch = df.iloc[start:start + BATCH_SIZE]
    for attempt in range(1, 4):
        try:
            ch.insert_df(table=table_name, df=batch)
            break
        except Exception as e:
            if attempt == 3:
                raise
            logging.warning(f"Insert failed for rows {start}-{start + len(batch)} "
                             f"(attempt {attempt}/3): {e}. Retrying in 10s...")
            time.sleep(10)
    logging.info(f'Inserted rows {start}-{start + len(batch)} of {len(df)}.')

logging.info(f'Successfully loaded {len(df)} rows into {CLICKHOUSE_TABLE}')
print(f'Successfully loaded {len(df)} rows into {CLICKHOUSE_TABLE}')
# python payg.py