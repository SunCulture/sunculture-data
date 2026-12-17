import io
import datetime
import logging

import pandas as pd
import gspread
import requests
import clickhouse_connect
from google.oauth2.service_account import Credentials
from google.auth.transport.requests import Request
import openpyxl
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

TRAINING_LOG_SHEET_ID = '1QKG7RBRPLTjY2cIxzeXWsc8ljaSZ9ABVneL3KaRjxIo'   # native Google Sheet
TRAINING_LOG_TAB      = 'Training Log'

LSC_MATRIX_FILE_ID    = '1pCw9YleSXGkQ6cLDGx6oePm69dbuPA2m'             # uploaded .xlsx in Drive
LSC_MATRIX_SHEET_NAME = 'LSC Consultation Matrix'

CLICKHOUSE_HOST = os.environ['SC_CH_DB_HOST']
CLICKHOUSE_PORT = int(os.environ.get('SC_CH_DB_PORT', '8443'))
CLICKHOUSE_USER = os.environ['SC_CH_DB_USER']
CLICKHOUSE_PASS = os.environ['SC_CH_DB_PASSWORD']
CLICKHOUSE_DB   = 'manual_data_dump'

# ===============================
# LOGGING
# ===============================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.FileHandler('carbon_safeguards.log')],
)


def clean_xlsx_cell(v):
    """Render an openpyxl cell value as landing-layer text: whole-number floats
    lose their trailing .0, dates render ISO, everything else is stripped text."""
    if v is None:
        return ''
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() else str(v)
    if isinstance(v, int):
        return str(v)
    if isinstance(v, datetime.datetime):
        return v.date().isoformat()
    if isinstance(v, datetime.date):
        return v.isoformat()
    return str(v).strip()


def looks_numeric(v):
    if v is None:
        return False
    if isinstance(v, (int, float)):
        return True
    try:
        float(str(v).strip())
        return True
    except ValueError:
        return False


def atomic_refresh(ch, database, table, create_ddl, df):
    """Load df into <table> without ever leaving it empty or half-written:
    build a fresh staging twin, insert into that, then atomically swap it in."""
    staging = f'{table}_staging'
    ch.command(f'CREATE TABLE IF NOT EXISTS {database}.{table} {create_ddl}')
    ch.command(f'DROP TABLE IF EXISTS {database}.{staging}')
    ch.command(f'CREATE TABLE {database}.{staging} AS {database}.{table}')
    if len(df) > 0:
        ch.insert_df(table=f'{database}.{staging}', df=df)
    ch.command(f'EXCHANGE TABLES {database}.{table} AND {database}.{staging}')
    ch.command(f'DROP TABLE IF EXISTS {database}.{staging}')


# ===============================
# GOOGLE AUTH (Sheets + Drive)
# ===============================
logging.info('Authenticating with Google...')
creds = Credentials.from_service_account_file(
    SERVICE_ACCOUNT_FILE,
    scopes=[
        'https://www.googleapis.com/auth/spreadsheets.readonly',
        'https://www.googleapis.com/auth/drive.readonly',
    ],
)
gc = gspread.authorize(creds)

# ===============================
# CLICKHOUSE CONNECTION
# ===============================
logging.info('Connecting to ClickHouse...')
ch = clickhouse_connect.get_client(
    host=CLICKHOUSE_HOST,
    port=CLICKHOUSE_PORT,
    username=CLICKHOUSE_USER,
    password=CLICKHOUSE_PASS,
    secure=True,
)
ch.command(f'CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DB}')

loaded_at = datetime.datetime.now(tz=datetime.timezone.utc).replace(microsecond=0)

# ===============================
# TRAINING LOG (native Google Sheet, header row 4, data row 5+)
# ===============================
logging.info('Fetching Training Log...')
ws = gc.open_by_key(TRAINING_LOG_SHEET_ID).worksheet(TRAINING_LOG_TAB)
values = ws.get_all_values()

training_columns = [
    'Index', 'Division', 'Department / Team', 'Team Lead', 'Training Date',
    'Status', 'Quarter', 'Session Type', 'KE Carbon Ambassador',
    'UG Carbon Ambassador', 'Notes/Details',
]

rows = []
for i, raw_row in enumerate(values[4:], start=5):  # data starts row 5
    padded = (raw_row + [''] * len(training_columns))[:len(training_columns)]
    if padded[2].strip() == '':  # Department / Team empty -> skip
        continue
    record = dict(zip(training_columns, (c.strip() for c in padded)))
    record['_row_num'] = i
    rows.append(record)

training_df = pd.DataFrame(rows, columns=training_columns + ['_row_num'])
training_df['_source_file'] = 'Training Log (Google Sheet)'
training_df['_sheet'] = TRAINING_LOG_TAB
training_df['_loaded_at'] = loaded_at
logging.info(f'Training Log: {len(training_df)} data rows kept.')

training_ddl = """
(
    `Index` String,
    `Division` String,
    `Department / Team` String,
    `Team Lead` String,
    `Training Date` String,
    `Status` String,
    `Quarter` String,
    `Session Type` String,
    `KE Carbon Ambassador` String,
    `UG Carbon Ambassador` String,
    `Notes/Details` String,
    `_row_num` UInt32,
    `_source_file` String,
    `_sheet` String,
    `_loaded_at` DateTime
)
ENGINE = MergeTree
ORDER BY _row_num
"""

# ===============================
# LSC CONSULTATION MATRIX (.xlsx living in Drive, header row 4, data row 5+)
# ===============================
logging.info('Downloading LSC Consultation Matrix workbook from Drive...')
creds.refresh(Request())
resp = requests.get(
    f'https://www.googleapis.com/drive/v3/files/{LSC_MATRIX_FILE_ID}',
    params={'alt': 'media'},
    headers={'Authorization': f'Bearer {creds.token}'},
)
resp.raise_for_status()
wb = openpyxl.load_workbook(io.BytesIO(resp.content), data_only=True, read_only=False)
lsc_ws = wb[LSC_MATRIX_SHEET_NAME]

# Some cells (e.g. "Key Issues" for consecutive events from the same LSC round)
# are merged in the source sheet: only the top-left cell of the merge holds a
# value, the rest read as None. Build a lookup so those rows inherit the
# merged value instead of landing blank.
merged_fill = {}
for mr in lsc_ws.merged_cells.ranges:
    anchor = lsc_ws.cell(row=mr.min_row, column=mr.min_col).value
    for r in range(mr.min_row, mr.max_row + 1):
        for c in range(mr.min_col, mr.max_col + 1):
            merged_fill[(r, c)] = anchor

lsc_columns = [
    '#', 'LSC Date(s)', 'SSC / Location', 'County', 'Male', 'Female', 'Total',
    'Key Issues Raised/Suggestions', 'SSC Support Team', 'Notes',
]

rows = []
for i in range(5, lsc_ws.max_row + 1):
    raw_row = [lsc_ws.cell(row=i, column=c).value for c in range(1, len(lsc_columns) + 1)]
    if not looks_numeric(raw_row[0]):  # column A must parse as a number
        continue
    raw_row = [
        v if v is not None else merged_fill.get((i, c))
        for c, v in enumerate(raw_row, start=1)
    ]
    cleaned = [clean_xlsx_cell(v) for v in raw_row]
    record = dict(zip(lsc_columns, cleaned))
    record['_row_num'] = i
    rows.append(record)
wb.close()

lsc_df = pd.DataFrame(rows, columns=lsc_columns + ['_row_num'])
lsc_df['_source_file'] = 'SunCulture_LSC_Matrix.xlsx (Drive)'
lsc_df['_sheet'] = LSC_MATRIX_SHEET_NAME
lsc_df['_loaded_at'] = loaded_at
logging.info(f'LSC Consultation Matrix: {len(lsc_df)} data rows kept.')

lsc_ddl = """
(
    `#` String,
    `LSC Date(s)` String,
    `SSC / Location` String,
    `County` String,
    `Male` String,
    `Female` String,
    `Total` String,
    `Key Issues Raised/Suggestions` String,
    `SSC Support Team` String,
    `Notes` String,
    `_row_num` UInt32,
    `_source_file` String,
    `_sheet` String,
    `_loaded_at` DateTime
)
ENGINE = MergeTree
ORDER BY _row_num
"""

# ===============================
# LOAD (atomic staging swap for each table)
# ===============================
logging.info('Loading Training Log into ClickHouse...')
atomic_refresh(ch, CLICKHOUSE_DB, 'carbon_training_log', training_ddl, training_df)
logging.info(f'carbon_training_log refreshed: {len(training_df)} rows.')
print(f'carbon_training_log refreshed: {len(training_df)} rows.')

logging.info('Loading LSC Consultation Matrix into ClickHouse...')
atomic_refresh(ch, CLICKHOUSE_DB, 'carbon_lsc_consultation_matrix', lsc_ddl, lsc_df)
logging.info(f'carbon_lsc_consultation_matrix refreshed: {len(lsc_df)} rows.')
print(f'carbon_lsc_consultation_matrix refreshed: {len(lsc_df)} rows.')
