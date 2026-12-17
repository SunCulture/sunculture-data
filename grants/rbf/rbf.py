# python rbf.py            -> full sync to ClickHouse
# python rbf.py --inspect  -> print discovered structure per tab, no ClickHouse writes
import os
import re
import sys
import time
import logging
from datetime import date, datetime

import gspread
import pandas as pd
import clickhouse_connect
from google.oauth2.service_account import Credentials
# Credentials come from the environment or a .env file (see grants/README.md); never put them in this file.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


# ===============================
# CONFIG
# ===============================

SERVICE_ACCOUNT_FILE = os.environ.get("GOOGLE_SERVICE_ACCOUNT_FILE", "")
GOOGLE_SHEET_ID_RBF  = os.environ.get("RBF_SHEET_ID", "")

CLICKHOUSE_HOST  = os.environ.get("SC_CH_DB_HOST", "")
CLICKHOUSE_PORT  = int(os.environ.get("SC_CH_DB_PORT", "8443"))
CLICKHOUSE_USER  = os.environ.get("SC_CH_DB_USER", "")
CLICKHOUSE_PASS  = os.environ.get("SC_CH_DB_PASSWORD", "")
CLICKHOUSE_DB    = 'manual_data_dump'
CLICKHOUSE_TABLE = 'accounts_under_rbf'

# Tabs to skip entirely (add any summary/notes tabs here).
# 'Consolidated' is a scratch tab holding a few jotted notes, not account data.
SKIP_SHEETS = {'Consolidated', 'Summary', 'Change Log'}

# Only these tabs are loaded (the set from the 2026-10-20 sync). Any tab added
# to the workbook since is ignored until it is added here.
INCLUDE_SHEETS = {
    'Unfunded RBF Units', 'Unfunded Sept-15th Oct', 'BGFA', 'UECCC',
    'clasp_Gender 1045', 'clasp_Gender 1135',  # same tab, renamed
    'GIZ (489)', 'QCF (4000) ', 'QCF-Internal Allocation',
    'ENDEV (RVO) 1149', 'ENDEV RVO-Internal Allocation', 'ABINDEV 575',
    'GreenMax (1600)', 'GreenMax-Internal Allocation', 'PUFF 2.0 Expanded (500)',
    'Round 2_ Greenmax (1190)', 'Round 2_QCF (20000)', 'GENEM 1724',
    # names used by the cleaned workbook (build_clean_workbook.py)
    'Clasp Gender', 'QCF (4000)',
}

# Every unfunded tab is reported as one programme under this name. Any tab with
# 'Unfunded' in its title is loaded, so new unfunded batches come in automatically.
UNFUNDED_PROGRAM = 'Unfunded Unit'

def is_unfunded_tab(title):
    return 'unfunded' in title.lower()

# Automatic unfunded intake from marts.mart_accounts, twice a month:
#   - a run on/after the 15th takes sales up to the 15th of that month;
#   - a run on the last day of the month takes sales up to that day;
#   - a run on any other day stops at the last of those two cut-offs that has
#     passed, so an ad-hoc run never adds a half-finished period.
# Every eligible sale from AUTO_UNFUNDED_START to the cut-off is taken on each
# run (not only the latest half-month), so a sale the mart captured late still
# comes in on the next run. Eligible = what the sheet's unfunded tabs hold:
# Kenya, category 'Unit', not a refurb. Anything that is (or later gets) on a
# programme tab - clasp, QCF, GreenMax... - is removed from unfunded by the
# step after this, so nobody has to delete it from unfunded by hand.
# The sheet's unfunded tabs cover sales up to 30 Nov 2026, hence the start.
AUTO_UNFUNDED_START  = date(2026, 12, 1)
AUTO_UNFUNDED_TAB    = 'Unfunded (auto from mart)'
AUTO_UNFUNDED_STATUS = 'Eligible - Unallocated'


def unfunded_cutoff(today):
    """Last day whose sales the automatic unfunded intake may include."""
    month_end = (pd.Timestamp(today) + pd.offsets.MonthEnd(0)).date()
    if today == month_end:
        return today
    if today.day >= 15:
        return today.replace(day=15)
    return (pd.Timestamp(today.replace(day=1)) - pd.Timedelta(days=1)).date()

# Clasp units that wouldn't fit below the clasp tab were pasted into this tab as
# a raw sales-portal export. They are added to the clasp programme by account id,
# and any of them still sitting in an unfunded tab is taken out of unfunded.
CLASP_TAB     = 'clasp_Gender 1135'  # old name; the clasp frame is found by programme name

# CLASP's verified standing. Every .xlsx in this folder lists device serial
# numbers CLASP has approved or that were resubmitted (2nd column, header row
# first). A clasp unit whose device is on none of these lists moves to
# CLASP_REJECTED_PROGRAM until it is resubmitted: drop the resubmission sheet
# into the same folder and those units return to clasp on the next run.
CLASP_STANDING_DIR     = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'clasp_standing')
CLASP_REJECTED_PROGRAM = 'Clasp -REJECTED'
CLASP_REJECTED_STATUS  = 'Rejected - pending resubmission'
CLASP_ADD_TAB = 'clasp add'          # matched with surrounding spaces stripped

# sales-portal export header -> shared column
CLASP_ADD_COLUMNS = {
    'account_external_id':            'accountId',
    'identification_number':          'accountRef',
    'model':                          'product',
    'serial_number':                  'amtDeviceId',
    'purchase_date':                  'saleDate',
    'payment_plan_category_detailed': 'accountType',
}

# Sheet columns to leave out, by normalised header. Both of these are empty in
# every tab and duplicate a column this script already produces: 'Program Name'
# repeats the program taken from the metadata block, and 'note' repeats remarks.
SKIP_COLUMNS = {'programname', 'note'}

# Units held back for internal reporting file under their own programme label,
# so they can be filtered on their own instead of inflating a paid programme.
# These two labels only annotate the log; the programme name carries the split.
PAID_STATUS     = 'Paid'
PENDING_STATUS  = 'Pending Submission'
PENDING_SUFFIX  = ' - Internal Allocation'

# Tabs holding not-yet-submitted units whose name doesn't say 'Allocation'.
PENDING_TABS = {'Unfunded RBF Units', 'Unfunded Sept-15th Oct'}

# Fallback programme name, used only if a tab's Program block is ever emptied.
# Keyed by tab name; the value matches the label the sheet itself uses.
# 'Unfunded Sept-15th Oct' has no Program block at all - its header is row 1.
PROGRAM_FALLBACKS = {
    'Unfunded RBF Units':     'Unfunded Unit',
    'Unfunded Sept-15th Oct': 'Unfunded Unit (Sept-15th Oct)',
}

# Only these sheet columns are loaded: the ones every programme actually has.
# Two groups are deliberately left out.
#  - The internal-allocation tabs carry ~20 further columns (gender, account
#    status, agent, GPS, ...) at a different grain from the account rows.
#  - identificationNumber, phoneNumber, units and jsfDeviceId exist only on the
#    donor-paid tabs, so they were empty for every pending programme (and
#    jsfDeviceId for GreenMax too) rather than merely sparse.
ALLOWED_COLUMNS = [
    'accountRef', 'accountId', 'customerNames', 'product', 'accountType',
    'saleDate', 'jsfDate', 'amtDeviceId', 'unitStatus',
]

# Read only so the units/accountType swap can still be spotted on the tabs that
# have both, then dropped before the frame is returned. Without this the swap
# goes undetected and GreenMax's accountType keeps its unit count instead.
SWAP_HELPER_COLUMNS = ['units']

# Metadata block sitting above the header row on every tab.
# label as written in the sheet -> column name in ClickHouse
META_LABELS = {
    'program':        'program',
    'start date':     'startDate',
    'end date':       'endDate',
    'program status': 'programStatus',
}
META_COLUMNS = ['program', 'startDate', 'endDate', 'programStatus']

# Canonical column names, keyed by the normalised header found in a tab.
# Tabs spell headers differently ('Jsf_date' vs 'JSF Date'); this folds the
# variants together AND gives the ClickHouse column a readable name.
CANONICAL_NAMES = {
    'accountref':           'accountRef',
    'accountid':            'accountId',
    'identificationnumber': 'identificationNumber',
    'idnumber':             'identificationNumber',
    'customernames':        'customerNames',
    'customername':         'customerNames',
    'phonenumber':          'phoneNumber',
    'phoneno':              'phoneNumber',
    'product':              'product',
    'units':                'units',
    'accounttype':          'accountType',
    'account':              'accountType',
    'saledate':             'saleDate',
    'jsfdate':              'jsfDate',
    'amtdeviceid':          'amtDeviceId',
    'jsfdeviceid':          'jsfDeviceId',
    # GreenMax labels its device column 'Serial Number' and the allocation tabs
    # label theirs 'Device Id'; both hold the AMT device ids the other tabs
    # carry, so they fold into that one column.
    'serialnumber':         'amtDeviceId',
    'deviceid':             'amtDeviceId',
    'deviceserialnumber':   'amtDeviceId',
    'device':               'device',
    # BGFA and UECCC were exported from a different system and name the shared
    # fields their own way.
    'model':                'product',
    'dateofsale':           'saleDate',
    'salesdate':            'saleDate',
    'paymenttype':          'accountType',
    # Each programme tracks at most one per-unit status, under its own heading.
    # They share one column, with unitStatusType saying which kind it is.
    'sustainabilitystatus': 'unitStatus',
    'uecccstatus':          'unitStatus',
}

# Heading a programme uses for its per-unit status -> what that status means.
UNIT_STATUS_LABELS = {
    'sustainabilitystatus': 'BGFA Sustainability',
    'uecccstatus':          'UECCC State',
}

# Vocabulary differing between programmes for the same idea.
VALUE_NORMALISATION = {
    'accountType': {'paygo': 'PAYG', 'upfront': 'CASH'},
}

# Date columns are stored as real dates (year-month-day, no time of day), and
# replace the sheet's text in place. Anything that isn't a date - blank, junk,
# '########' - lands as NULL, which reads as blank.
# Row-level dates. Each tab/column gets its day-first vs month-first convention
# inferred from its own data; the tabs do not agree with each other (see the
# DATE CONVENTION note further down).
DATE_COLUMNS = ['saleDate', 'jsfDate']
# Dates from the metadata block above the header row.
PROGRAM_DATE_COLUMNS = ['startDate', 'endDate']
ALL_DATE_COLUMNS = DATE_COLUMNS + PROGRAM_DATE_COLUMNS

# Audit columns, added here rather than read from the sheet. createdBy is
# stamped on every row; updatedBy, updatedAt and remarks are left blank.
CREATED_BY         = 'Austin'
AUDIT_COLUMNS      = ['createdBy', 'createdAt', 'updatedBy', 'updatedAt', 'remarks']
AUDIT_DATE_COLUMNS = ['createdAt', 'updatedAt']

# Values that mean "blank" in this workbook
NULL_TOKENS = {'', '#n/a', 'n/a', 'na', '-', '########', 'null', 'none'}

# How many rows from the top to search for the metadata block + header row
SCAN_DEPTH = 15

# A metadata row only ever has a label + a value; the header row is wide.
META_ROW_MAX_FILLED = 3

# ClickHouse DateTime range guard
MIN_YEAR, MAX_YEAR = 1970, 2105

# ===============================
# LOGGING
# ===============================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('sync_rbf_accounts.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)


# ===============================
# HELPERS
# ===============================
def norm_key(text):
    """Normalise a header cell to a comparison key: lowercase, alnum only."""
    return re.sub(r'[^a-z0-9]', '', str(text).strip().lower())


def canonical_name(header_cell):
    """Canonical, ClickHouse-safe column name for a header cell.

    Known headers get their name from CANONICAL_NAMES; anything new in the
    sheet keeps the sheet's wording, camelCased to match the rest of the table.
    """
    key = norm_key(header_cell)
    if not key:
        return ''
    if key in CANONICAL_NAMES:
        return CANONICAL_NAMES[key]
    words = [w for w in re.split(r'[^0-9a-zA-Z]+', str(header_cell).strip()) if w]
    if not words:
        return ''
    # an all-caps word is an acronym ('RBF', 'ID'), so case it as one word
    # rather than letter by letter, which would give 'rBF'
    def cased(word, first):
        word = word.lower() if word.isupper() else word
        return word[:1].lower() + word[1:] if first else word[:1].upper() + word[1:]

    name = cased(words[0], True) + ''.join(cased(w, False) for w in words[1:])
    if name[0].isdigit():
        name = 'c' + name[0].upper() + name[1:]
    return name


def is_blank(value):
    return str(value).strip().lower() in NULL_TOKENS


def to_date(value):
    """Reduce a parsed value to a plain date, or None if it isn't one.

    Everything lands as year-month-day with no time of day, so a cell that
    never held a date comes through as NULL rather than a guess.
    """
    if value is None or pd.isna(value):
        return None
    if isinstance(value, datetime):       # covers pandas Timestamp
        return value.date()
    if isinstance(value, date):
        return value
    return None


def parse_loose_date(value):
    """Parse dates written by hand, e.g. '20Th Oct 2025', '28th Feb 2029'."""
    if value is None or is_blank(value):
        return None
    # drop ordinal suffixes: 20Th -> 20, 1st -> 1
    text = re.sub(r'(?<=\d)\s*(st|nd|rd|th)\b', '', str(value).strip(),
                  flags=re.IGNORECASE)
    parsed = pd.to_datetime(text, errors='coerce', dayfirst=True)
    if pd.isna(parsed) or not (MIN_YEAR <= parsed.year <= MAX_YEAR):
        return None
    return parsed.date()


NUMERIC_DATE_RE = re.compile(
    r'^\s*(\d{1,2})[/-](\d{1,2})[/-](\d{2,4})'                  # d/m/y or m/d/y
    r'(?:[\s,]+(\d{1,2}):(\d{2})(?::(\d{2}))?\s*([AaPp][Mm])?)?\s*$'
)

ISO_DATE_RE = re.compile(r'^\s*(\d{4})-(\d{1,2})-(\d{1,2})(?:[ T].*)?$')

# Date cells that were given a plain-number format come back as the underlying
# Google Sheets serial, e.g. '45786' or '45664.31038' (the fraction is a time).
SERIAL_RE    = re.compile(r'^\d{4,6}(?:\.\d+)?$')
SHEETS_EPOCH = pd.Timestamp('1899-12-30')
SERIAL_MIN   = 20000   # 1954
SERIAL_MAX   = 60000   # 2064


def infer_dayfirst(values):
    """Work out whether a column is written day-first or month-first.

    Decided by the values that can only be read one way: a leading part above
    12 means day-first, a second part above 12 means month-first. The tabs in
    this workbook disagree with each other, and one tab even disagrees with
    itself between its two date columns, so this runs per tab per column.
    Returns (dayfirst, first_gt12, second_gt12).
    """
    first_gt12 = second_gt12 = 0
    for value in values:
        match = NUMERIC_DATE_RE.match(str(value).strip())
        if not match:
            continue
        first, second = int(match.group(1)), int(match.group(2))
        if first > 12:
            first_gt12 += 1
        if second > 12:
            second_gt12 += 1
    # majority wins; ties and no evidence fall back to day-first (KE default)
    return (first_gt12 >= second_gt12), first_gt12, second_gt12


def unswap(parsed, converted_dmy):
    """Undo Google Sheets' month/day flip on a value it converted itself.

    In a column people type day-first ('23/08/2025'), a date like 01/09/2025
    typed the same way was turned into a real date by Sheets reading it
    month-first - so it shows as 2025-01-09 or a serial for 9 Jan, when the
    sale was 1 Sep. Checked against marts.mart_accounts.sale_date: on ENDEV RVO
    and ABINDEV every such value matches the mart once day and month are swapped.
    """
    if (converted_dmy and parsed is not None and parsed.day <= 12
            and parsed.month <= 12 and parsed.day != parsed.month):
        return parsed.replace(month=parsed.day, day=parsed.month)
    return parsed


def is_sheet_converted(value):
    """A value Sheets turned into a date itself: ISO text or a serial number."""
    text = str(value).strip()
    return bool(ISO_DATE_RE.match(text) or SERIAL_RE.match(text))


# sheet column -> mart_accounts columns that hold the same date
MART_DATE_SOURCES = {
    'saleDate': ['sale_date'],
    'jsfDate':  ['jsfDate', 'jsf_date', 'jsf_completed_date'],
}


def mart_dates(account_ids):
    """account id -> {sheet column: set of dates} from marts.mart_accounts."""
    ids = sorted({int(a) for a in account_ids if str(a).strip().isdigit()})
    if not ids:
        return {}
    exprs, names = [], []
    for col, srcs in MART_DATE_SOURCES.items():
        for s in srcs:
            exprs.append(f'toDate(any({s}))')
            names.append(col)
    client = connect_clickhouse()
    rows = client.query(
        f'SELECT toString(account_id), {", ".join(exprs)} FROM marts.mart_accounts '
        f'WHERE account_id IN %(ids)s GROUP BY account_id', parameters={'ids': ids}).result_rows
    out = {}
    for acc, *vals in rows:
        d = out.setdefault(acc, {})
        for col, v in zip(names, vals):
            if v is not None and v.year > 1970:
                d.setdefault(col, set()).add(v)
    return out


def decide_flip(values, account_ids, col, dayfirst, first_gt12, mart):
    """Should Sheets-converted values in this column have day and month swapped?

    Votes on the ambiguous converted values (both parts <= 12) using the mart's
    date for the same account: as stored vs swapped. Ties or no mart evidence
    fall back to the format rule (column typed day-first -> swap).
    Returns (flip, as_is_votes, swapped_votes).
    """
    as_is = swapped = 0
    for v, acc in zip(values, account_ids):
        if is_blank(v) or not is_sheet_converted(v):
            continue
        p = to_date(parse_row_date(v, dayfirst, False))
        if p is None or p.day > 12 or p.day == p.month:
            continue
        truth = mart.get(str(acc).strip(), {}).get(col)
        if not truth:
            continue
        if p in truth:
            as_is += 1
        if p.replace(month=p.day, day=p.month) in truth:
            swapped += 1
    # Flip the whole column only on clear evidence; otherwise keep as stored.
    return (swapped >= FLIP_MIN_VOTES and swapped > as_is), as_is, swapped


FLIP_MIN_VOTES = 5


def resolve_date(value, acc, col, dayfirst, col_flip, mart):
    """Parse one cell, settling a Sheets-converted ambiguous date per account.

    A converted value whose day and month are both <= 12 could be either way
    round. If the mart has this account's date, the reading that matches it
    wins; otherwise the column's decision applies. A flip that would put the
    date in the future is not made.
    """
    as_stored = parse_row_date(value, dayfirst, False)
    if as_stored is None or not is_sheet_converted(value):
        return parse_row_date(value, dayfirst, col_flip)
    if as_stored.day > 12 or as_stored.day == as_stored.month:
        return as_stored
    flipped = as_stored.replace(month=as_stored.day, day=as_stored.month)
    truth = mart.get(str(acc).strip(), {}).get(col)
    if truth:
        if as_stored.date() in truth:
            return as_stored
        if flipped.date() in truth:
            return flipped
    choice = flipped if col_flip else as_stored
    other = as_stored if col_flip else flipped
    if choice.date() > date.today() and other.date() <= date.today():
        choice = other
    return choice


def parse_row_date(value, dayfirst, converted_dmy=False):
    """Parse one cell using the column's inferred convention.

    A value that is unambiguous on its own (a part above 12 can only be a day)
    is read that way whatever the column convention says, which recovers the
    stray rows typed the other way round. Genuinely ambiguous values follow the
    column. Anything left over becomes NULL rather than being guessed at - a
    wrong date is worse than no date.
    """
    if value is None or is_blank(value):
        return None
    text = str(value).strip()

    # Some date cells carry a plain-number format, so the sheet hands back the
    # raw Google Sheets serial (45786, or 45664.31038 with a time fraction).
    if SERIAL_RE.match(text):
        serial = float(text)
        if SERIAL_MIN <= serial <= SERIAL_MAX:
            parsed = SHEETS_EPOCH + pd.to_timedelta(serial, unit='D')
            parsed = parsed.round('s').to_pydatetime()
            if MIN_YEAR <= parsed.year <= MAX_YEAR:
                return unswap(parsed, converted_dmy)
        return None

    # ISO year-month-day ('2026-08-12') is unambiguous. pandas with dayfirst=True
    # would read it as 8 December, so it is parsed explicitly.
    iso = ISO_DATE_RE.match(text)
    if iso:
        try:
            parsed = datetime(int(iso.group(1)), int(iso.group(2)), int(iso.group(3)))
        except ValueError:
            return None
        return unswap(parsed, converted_dmy) if MIN_YEAR <= parsed.year <= MAX_YEAR else None

    match = NUMERIC_DATE_RE.match(text)
    if match:
        first, second = int(match.group(1)), int(match.group(2))
        year = int(match.group(3))
        if first > 12 and second <= 12:      # only a day can exceed 12
            day, month = first, second
        elif second > 12 and first <= 12:
            day, month = second, first
        else:
            day, month = (first, second) if dayfirst else (second, first)
        if year < 100:
            year += 2000
        hour = int(match.group(4)) if match.group(4) else 0
        minute = int(match.group(5)) if match.group(5) else 0
        secs = int(match.group(6)) if match.group(6) else 0
        meridiem = (match.group(7) or '').lower()
        if meridiem == 'pm' and hour < 12:
            hour += 12
        elif meridiem == 'am' and hour == 12:
            hour = 0
        try:
            parsed = datetime(year, month, day, hour, minute, secs)
        except ValueError:
            return None
    else:
        # text dates like '20 Oct 2025', or anything else pandas recognises
        loose = pd.to_datetime(text, errors='coerce', dayfirst=dayfirst)
        if pd.isna(loose):
            return None
        parsed = loose.to_pydatetime()

    if not (MIN_YEAR <= parsed.year <= MAX_YEAR):
        return None
    return parsed


def extract_metadata(rows):
    """Pull Program / Start Date / End Date / Program Status from the top block.

    Labels are matched anywhere in the first SCAN_DEPTH rows; the value is the
    first non-empty cell to the right of the label on the same row. Tabs carry
    different subsets of these labels, so missing ones stay empty.
    """
    meta = {col: '' for col in META_COLUMNS}
    for row in rows[:SCAN_DEPTH]:
        # Only the first two filled cells matter: label then value. A summary
        # pivot pasted to the right of the block (as on the clasp tab) would
        # otherwise make the row look like a wide header row.
        filled = [str(c).strip() for c in row if str(c).strip()]
        if len(filled) < 2:
            continue
        label = filled[0].lower().rstrip(':')
        if label in META_LABELS and not meta[META_LABELS[label]]:
            meta[META_LABELS[label]] = filled[1]
    return meta


def find_header_row(rows):
    """Locate the real header row: the widest row near the top of the tab.

    The metadata block is at most META_ROW_MAX_FILLED cells wide, so a row that
    is both narrow and carries a metadata label is skipped. A wide row is kept
    even if it contains the word 'Program', which is how the GENEM tab spells a
    real column header.
    """
    best_idx, best_count = None, 0
    for idx, row in enumerate(rows[:SCAN_DEPTH]):
        cells = [str(c).strip() for c in row]
        filled = [c for c in cells if c]
        is_meta_row = (len(filled) <= META_ROW_MAX_FILLED
                       and any(c.lower().rstrip(':') in META_LABELS for c in cells))
        if is_meta_row:
            continue
        if len(filled) > best_count:
            best_idx, best_count = idx, len(filled)
    if best_idx is None or best_count < 2:
        return None
    return best_idx


def fix_units_account_type_swap(df, title):
    """Undo the Units / Account Type mix-up some tabs were filled in with.

    In most tabs Units holds the count and Account Type holds PAYG/CASH. At
    least one tab has the two the wrong way round under the same headers, which
    would make both columns meaningless once every tab shares one table.
    """
    if 'units' not in df.columns or 'accountType' not in df.columns:
        return df

    units = [v for v in df['units'] if not is_blank(v)]
    types = [v for v in df['accountType'] if not is_blank(v)]
    if not units or not types:
        return df

    units_look_like_type = sum(
        1 for v in units if str(v).strip().upper() in ('PAYG', 'CASH')) / len(units)
    types_look_like_count = sum(
        1 for v in types if str(v).strip().isdigit()) / len(types)

    if units_look_like_type > 0.8 and types_look_like_count > 0.8:
        logging.warning(
            f'  [{title}] units/accountType are swapped in the sheet '
            f'({units_look_like_type:.0%} of units are PAYG/CASH, '
            f'{types_look_like_count:.0%} of accountType are numbers) - swapping back.')
        df['units'], df['accountType'] = df['accountType'].copy(), df['units'].copy()
    return df


def sheet_to_frame(worksheet):
    """Read one tab into a DataFrame, with the program metadata stamped on."""
    title = worksheet.title
    rows = worksheet.get_all_values()
    if not rows:
        logging.warning(f'  [{title}] empty tab, skipped.')
        return None

    meta = extract_metadata(rows)

    # Internal-allocation tabs hold units not yet submitted to the donor.
    is_pending = 'allocation' in title.lower() or is_unfunded_tab(title)
    if not meta['program']:
        meta['program'] = PROGRAM_FALLBACKS.get(title, '')
    # All unfunded tabs roll up into a single programme.
    if is_unfunded_tab(title):
        meta['program'] = UNFUNDED_PROGRAM
    # The sheet labels these distinctly itself, so the suffix is only a fallback
    # for an allocation tab that still reuses its parent programme's name - that
    # would otherwise be counted as part of the paid programme.
    if (is_pending and meta['program'] and not is_unfunded_tab(title)
            and 'allocation' not in meta['program'].lower()):
        meta['program'] += PENDING_SUFFIX

    # A real programme tab always names its programme in the block above the
    # header. Working copies and scratch tabs ('QCF previous', 'Sheet13', a
    # final-report export) carry no such block and have their own unrelated
    # columns, so they are left out rather than widening the shared table.
    if not meta['program']:
        logging.warning(f'  [{title}] no Program in the header block - '
                        f'not a programme tab, skipped.')
        return None

    header_idx = find_header_row(rows)
    if header_idx is None:
        logging.warning(f'  [{title}] no header row found, skipped.')
        return None

    header = rows[header_idx]
    data_rows = rows[header_idx + 1:]

    # Map each header cell to a canonical column, dropping blanks and keeping
    # the first occurrence when a tab repeats a header.
    columns, keep_positions, seen, dropped = [], [], set(), []
    unit_status_label = ''
    for pos, cell in enumerate(header):
        key = norm_key(cell)
        if key in SKIP_COLUMNS:
            continue
        if key in UNIT_STATUS_LABELS:
            unit_status_label = UNIT_STATUS_LABELS[key]
        name = canonical_name(cell)
        if not name or name in seen:
            continue
        if name not in ALLOWED_COLUMNS and name not in SWAP_HELPER_COLUMNS:
            dropped.append(name)
            continue
        seen.add(name)
        columns.append(name)
        keep_positions.append(pos)
    if dropped:
        logging.info(f'  [{title}] ignoring {len(dropped)} column(s) outside the '
                     f'shared structure: {", ".join(dropped)}')

    records = []
    for row in data_rows:
        values = [str(row[p]).strip() if p < len(row) else '' for p in keep_positions]
        if not any(values):
            continue
        records.append(values)

    if not records:
        logging.info(f'  [{title}] header row {header_idx + 1}, no data rows yet - skipped.')
        return None

    df = pd.DataFrame(records, columns=columns)
    df = fix_units_account_type_swap(df, title)
    df = df.drop(columns=[c for c in SWAP_HELPER_COLUMNS if c in df.columns])

    # Programmes exported from other systems spell the same value differently.
    for col, mapping in VALUE_NORMALISATION.items():
        if col in df.columns:
            df[col] = [mapping.get(str(v).strip().lower(), v) for v in df[col]]

    # Says which kind of per-unit status this tab's unitStatus column holds.
    df['unitStatusType'] = unit_status_label

    # Stamp the program metadata onto every row. A tab that carries these as
    # real per-row columns (rather than a header block) keeps its own values.
    for col in META_COLUMNS:
        if meta[col]:
            df[col] = meta[col]
        elif col not in df.columns:
            df[col] = ''

    logging.info(
        f'  [{title}] header row {header_idx + 1}, {len(df)} rows, '
        f'{len(columns)} columns, Program="{meta["program"]}" '
        f'({PENDING_STATUS if is_pending else PAID_STATUS})')
    return df


def mart_account_refs(account_ids):
    """account id -> accountRef from marts.mart_accounts (blank refs skipped)."""
    ids = sorted({int(a) for a in account_ids if str(a).strip().isdigit()})
    if not ids:
        return {}
    client = connect_clickhouse()
    rows = client.query(
        'SELECT toString(account_id), any(accountRef) FROM marts.mart_accounts '
        'WHERE account_id IN %(ids)s AND accountRef IS NOT NULL AND accountRef != \'\' '
        'GROUP BY account_id', parameters={'ids': ids}).result_rows
    return {a: str(r).strip() for a, r in rows}


def clasp_add_frame(worksheet, clasp_frame):
    """Read the 'clasp add' sales-portal export into the shared structure.

    The export has its own column names and no Program block, so its columns
    are mapped by CLASP_ADD_COLUMNS and the programme metadata is copied from
    the main clasp tab. Accounts already on the clasp tab are skipped.
    """
    title = worksheet.title
    rows = worksheet.get_all_values()
    if len(rows) < 2:
        return None
    header = [str(h).strip().lower() for h in rows[0]]
    pos = {h: i for i, h in enumerate(header) if h}

    def cell(row, name):
        i = pos.get(name)
        return str(row[i]).strip() if i is not None and i < len(row) else ''

    records = []
    for row in rows[1:]:
        rec = {col: cell(row, src) for src, col in CLASP_ADD_COLUMNS.items()}
        rec['customerNames'] = ' '.join(
            p for p in (cell(row, 'customer_firstname'), cell(row, 'customer_surname')) if p)
        if not rec['accountId']:
            continue
        records.append(rec)

    df = pd.DataFrame(records, columns=[c for c in ALLOWED_COLUMNS
                                        if c in set(CLASP_ADD_COLUMNS.values()) | {'customerNames'}])
    for col, mapping in VALUE_NORMALISATION.items():
        if col in df.columns:
            df[col] = [mapping.get(str(v).strip().lower(), v) for v in df[col]]

    # The export has no account ref, so take it from marts.mart_accounts by
    # account id. The identification number stays as a fallback for any id
    # the mart doesn't have.
    ref_lookup = mart_account_refs(df['accountId'].tolist())
    missing_ref = 0
    refs = []
    for acc, fallback in zip(df['accountId'], df['accountRef']):
        ref = ref_lookup.get(str(acc).strip(), '')
        if not ref:
            missing_ref += 1
            ref = fallback
        refs.append(ref)
    df['accountRef'] = refs
    logging.info(f'  [{title}] accountRef from mart_accounts for '
                 f'{len(df) - missing_ref}/{len(df)} rows'
                 + (f' ({missing_ref} fell back to identification_number)' if missing_ref else ''))

    already = set(clasp_frame['accountId'].astype(str).str.strip())
    dup = df['accountId'].isin(already)
    if dup.any():
        logging.info(f'  [{title}] {dup.sum()} account(s) already on {CLASP_TAB} - not added twice.')
    df = df[~dup].drop_duplicates(subset='accountId').reset_index(drop=True)

    df['unitStatusType'] = ''
    for col in META_COLUMNS:
        df[col] = clasp_frame[col].iloc[0] if col in clasp_frame.columns else ''
    logging.info(f'  [{title}] {len(df)} rows added to Program="{df["program"].iloc[0] if len(df) else ""}"')
    return df


def clasp_standing_serials():
    """Serials and account ids CLASP has approved / we (re)submitted.

    Reads every .xlsx / .csv in CLASP_STANDING_DIR:
      - a CLASP upload file (FORMATTED csv) has serial_number and
        account_external_id columns: both count, so an account resubmitted
        under a different serial than the RBF sheet shows still matches;
      - any other sheet (e.g. the 'current standing' list) has the serial in
        its 2nd column.
    Returns (serials, {account_id: serial}), or None when the folder has no files, so
    clasp is left untouched.
    """
    if not os.path.isdir(CLASP_STANDING_DIR):
        return None
    clean = lambda s: s.dropna().astype(str).str.strip().str.replace(r'\.0$', '', regex=True)
    serials, accounts = set(), {}
    files = sorted(f for f in os.listdir(CLASP_STANDING_DIR)
                   if f.lower().endswith(('.xlsx', '.csv')) and not f.startswith('~$'))
    for name in files:
        path = os.path.join(CLASP_STANDING_DIR, name)
        sheets = ({name: pd.read_csv(path, dtype=str)} if name.lower().endswith('.csv')
                  else pd.read_excel(path, sheet_name=None, dtype=str))
        n_ser = n_acc = 0
        for df in sheets.values():
            cols = {str(c).strip().lower(): c for c in df.columns}
            if 'serial_number' in cols:
                ser = clean(df[cols['serial_number']])
                if 'account_external_id' in cols:
                    pairs = pd.DataFrame({'a': df[cols['account_external_id']],
                                          's': df[cols['serial_number']]}).dropna()
                    for a, s in zip(clean(pairs['a']), clean(pairs['s'])):
                        if a:
                            accounts[a] = s
                            n_acc += 1
            elif df.shape[1] >= 2:
                ser = clean(df.iloc[:, 1])
            else:
                continue
            ser = ser[ser != '']
            serials.update(ser)
            n_ser += len(ser)
        logging.info(f'  clasp standing: {n_ser} serial(s), {n_acc} account id(s) from "{name}"')
    return (serials, accounts) if files else None


def mart_devices(account_ids):
    """account id -> every device serial the mart has for it (handles swaps)."""
    ids = sorted({int(a) for a in account_ids if str(a).strip().isdigit()})
    if not ids:
        return {}
    client = connect_clickhouse()
    rows = client.query(
        'SELECT toString(account_id), groupUniqArray(d) FROM marts.mart_accounts '
        'ARRAY JOIN [ifNull(device_id, \'\'), ifNull(deviceId, \'\')] AS d '
        'WHERE account_id IN %(ids)s AND d != \'\' GROUP BY account_id',
        parameters={'ids': ids}).result_rows
    return {a: {str(x).strip() for x in devs} for a, devs in rows}


def mart_unfunded_frame(start, cutoff, status):
    """Eligible sales from start to cutoff (inclusive), in the shared structure."""
    if cutoff < start:
        return None
    client = connect_clickhouse()
    rows = client.query(
        'SELECT toString(account_id), any(ifNull(accountRef, \'\')), '
        'any(ifNull(customer_name, \'\')), any(ifNull(product, \'\')), '
        'any(ifNull(accountType, \'\')), min(toDate(sale_date)), '
        'min(toDate(ifNull(jsfDate, jsf_date))), '
        'any(ifNull(nullIf(toString(device_id), \'\'), ifNull(toString(deviceId), \'\'))) '
        'FROM marts.mart_accounts '
        'WHERE category = \'Unit\' AND lower(companyRegion) = \'kenya\' AND isRefurb = 0 '
        'AND toDate(sale_date) BETWEEN %(start)s AND %(cutoff)s '
        'GROUP BY account_id ORDER BY account_id',
        parameters={'start': start, 'cutoff': cutoff}).result_rows
    df = pd.DataFrame(rows, columns=['accountId', 'accountRef', 'customerNames', 'product',
                                     'accountType', 'saleDate', 'jsfDate', 'amtDeviceId'])
    df['unitStatus'] = ''
    df['unitStatusType'] = ''
    df['program'] = UNFUNDED_PROGRAM
    df['startDate'] = ''
    df['endDate'] = ''
    df['programStatus'] = status
    df['remarks'] = f'Auto-added from mart_accounts (sales {start:%d %b %Y} - {cutoff:%d %b %Y})'
    return df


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
            logging.info(f'Connected to ClickHouse on attempt {attempt}.')
            return client
        except Exception as e:
            last_err = e
            logging.info(f'ClickHouse connect attempt {attempt}/{retries} failed '
                         f'(service may be waking up). Retrying in {delay}s...')
            time.sleep(delay)
    raise ConnectionError(f'Could not connect to ClickHouse after {retries} attempts: {last_err}')


# ===============================
# GOOGLE SHEETS -> DATAFRAME
# ===============================
INSPECT_ONLY = '--inspect' in sys.argv

logging.info('Connecting to Google Sheets...')
scopes = ['https://www.googleapis.com/auth/spreadsheets.readonly']
creds  = Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE, scopes=scopes)
gc     = gspread.authorize(creds)

spreadsheet = gc.open_by_key(GOOGLE_SHEET_ID_RBF)
all_tabs    = spreadsheet.worksheets()
def tab_key(title):
    """Tab names compared ignoring case and surrounding spaces ('CLASP Gender')."""
    return title.strip().lower()

INCLUDE_KEYS = {tab_key(t) for t in INCLUDE_SHEETS}

def wanted(title):
    return title not in SKIP_SHEETS and (tab_key(title) in INCLUDE_KEYS or is_unfunded_tab(title))

clasp_add_ws = next((ws for ws in all_tabs if ws.title.strip().lower() == CLASP_ADD_TAB), None)
worksheets  = [ws for ws in all_tabs if wanted(ws.title)]
ignored     = [ws.title for ws in all_tabs
               if not wanted(ws.title) and ws.title not in SKIP_SHEETS and ws is not clasp_add_ws]
if ignored:
    logging.info(f'Ignoring {len(ignored)} tab(s) not in INCLUDE_SHEETS: {ignored}')
present = {tab_key(ws.title) for ws in all_tabs}
if not any('clasp' in k for k in present):
    logging.warning('No clasp tab found in the workbook.')
logging.info(f'Found {len(worksheets)} tabs: {[ws.title for ws in worksheets]}')

frames, per_sheet_counts = [], {}
for ws in worksheets:
    df_sheet = sheet_to_frame(ws)
    if df_sheet is None:
        per_sheet_counts[ws.title] = 0
        continue
    # the tab name rides alongside the frame for logging; it is not a column
    frames.append((ws.title, df_sheet))
    per_sheet_counts[ws.title] = len(df_sheet)

if not frames:
    raise SystemExit('No data found in any tab - nothing to load.')

# --- rows with no account id are report footers ('Total', 'Applied filters')
# or stray cells, not accounts ---
for i, (t, f) in enumerate(frames):
    if 'accountId' not in f.columns:
        continue
    no_id = f['accountId'].astype(str).str.strip() == ''
    if no_id.any():
        logging.info(f'  [{t}] dropped {no_id.sum()} row(s) with no account id.')
        frames[i] = (t, f[~no_id].reset_index(drop=True))
        per_sheet_counts[t] = len(frames[i][1])

# --- clasp add: extra clasp units from the overflow tab ---
def is_clasp_frame(t, f):
    prog = str(f['program'].iloc[0]) if len(f) and 'program' in f.columns else t
    return 'clasp' in prog.lower() and not is_unfunded_tab(t)

clasp_frame = next((f for t, f in frames if is_clasp_frame(t, f)), None)
if clasp_add_ws is not None:
    if clasp_frame is None:
        raise SystemExit(f'"{clasp_add_ws.title}" found but {CLASP_TAB} did not load - '
                         f'cannot tell which programme to add it to.')
    extra = clasp_add_frame(clasp_add_ws, clasp_frame)
    if extra is not None and len(extra):
        frames.append((clasp_add_ws.title, extra))
    per_sheet_counts[clasp_add_ws.title] = 0 if extra is None else len(extra)

# --- automatic unfunded intake from the mart (see AUTO_UNFUNDED_START). Runs
# before the step below, so a sale already on a programme tab never shows. ---
# RBF_TODAY=2026-12-15 pretends the run is on that day (for testing with --inspect)
cutoff = unfunded_cutoff(pd.Timestamp(os.environ.get('RBF_TODAY') or date.today()).date())
sheet_status = next((f['programStatus'].iloc[0] for t, f in frames
                     if is_unfunded_tab(t) and len(f) and f['programStatus'].iloc[0]),
                    AUTO_UNFUNDED_STATUS)
auto = mart_unfunded_frame(AUTO_UNFUNDED_START, cutoff, sheet_status)
if auto is None:
    logging.info(f'  [{AUTO_UNFUNDED_TAB}] no completed half-month since '
                 f'{AUTO_UNFUNDED_START} yet - nothing added.')
else:
    on_sheet = {a for t, f in frames if is_unfunded_tab(t)
                for a in f['accountId'].astype(str).str.strip()}
    dup = auto['accountId'].isin(on_sheet)
    auto = auto[~dup].reset_index(drop=True)
    # Follow the sheet's own unfunded sample: only products already on an
    # unfunded tab (pump kits). Insurance, Jifungulie, farm inputs and other
    # non-unit sales are already out by category; this also keeps out odd
    # Unit lines (a drip kit alone, a TV bundle). Skipped ones are logged so a
    # new pump product can be added to the sheet tab once and then flow in.
    sheet_products = {str(p).strip() for t, f in frames if is_unfunded_tab(t)
                      and 'product' in f.columns for p in f['product'] if str(p).strip()}
    other = ~auto['product'].str.strip().isin(sheet_products)
    if other.any():
        logging.info(f'  [{AUTO_UNFUNDED_TAB}] skipped {other.sum()} sale(s) of products not on '
                     f'the unfunded tab: {auto.loc[other, "product"].value_counts().to_dict()}')
        auto = auto[~other].reset_index(drop=True)
    logging.info(f'  [{AUTO_UNFUNDED_TAB}] {len(auto)} eligible sale(s) '
                 f'{AUTO_UNFUNDED_START} to {cutoff}'
                 + (f' ({dup.sum()} already on an unfunded tab)' if dup.any() else ''))
    if len(auto):
        frames.append((AUTO_UNFUNDED_TAB, auto))
        per_sheet_counts[AUTO_UNFUNDED_TAB] = len(auto)

# --- unfunded means not in any programme: an account found in any other tab
# (paid or internal allocation, including clasp add) is already funded ---
funded_ids = {}
for t, f in frames:
    if is_unfunded_tab(t) or 'accountId' not in f.columns:
        continue
    prog = f['program'].iloc[0] if len(f) else t
    for acc in f['accountId'].astype(str).str.strip():
        if acc:
            funded_ids.setdefault(acc, prog)
for i, (t, f) in enumerate(frames):
    if not is_unfunded_tab(t):
        continue
    ids = f['accountId'].astype(str).str.strip()
    funded = ids.isin(funded_ids.keys())
    if funded.any():
        by_prog = pd.Series([funded_ids[a] for a in ids[funded]]).value_counts()
        detail = ', '.join(f'{p}: {n}' for p, n in by_prog.items())
        logging.info(f'  [{t}] removed {funded.sum()} account(s) already in a programme ({detail}).')
        frames[i] = (t, f[~funded].reset_index(drop=True))
        per_sheet_counts[t] = len(frames[i][1])

# --- clasp units CLASP has not approved / we have not resubmitted move to a
# holding programme. Done after the unfunded step, so they stay out of
# unfunded: they are still clasp units, only waiting on resubmission. ---
standing_lists = clasp_standing_serials()
standing, standing_accounts = standing_lists if standing_lists else (None, {})
if standing is None:
    logging.warning(f'No clasp standing lists in {CLASP_STANDING_DIR} - clasp left as on the sheet.')
else:
    clasp_ids = [a for t, f in frames if is_clasp_frame(t, f) for a in f['accountId']]
    devices = mart_devices(clasp_ids)
    rejected_parts = []
    for i, (t, f) in enumerate(frames):
        if not is_clasp_frame(t, f):
            continue
        sheet_dev = f['amtDeviceId'].astype(str).str.strip() if 'amtDeviceId' in f.columns \
            else pd.Series([''] * len(f), index=f.index)
        swapped = pd.Series([bool(devices.get(str(a).strip(), set()) & standing)
                             for a in f['accountId']], index=f.index)
        by_account = f['accountId'].astype(str).str.strip().isin(standing_accounts.keys())
        approved = sheet_dev.isin(standing) | swapped | by_account
        if (swapped & ~sheet_dev.isin(standing)).any():
            logging.info(f'  [{t}] {(swapped & ~sheet_dev.isin(standing)).sum()} unit(s) approved '
                         f'under the device now on the account in the mart (device swapped).')
        extra_acc = by_account & ~sheet_dev.isin(standing) & ~swapped
        if extra_acc.any():
            logging.info(f'  [{t}] {extra_acc.sum()} unit(s) (re)submitted under a different serial '
                         f'than the sheet shows - matched by account id.')
        if (~approved).any():
            rej = f[~approved].copy()
            rej['program'] = CLASP_REJECTED_PROGRAM
            rej['programStatus'] = CLASP_REJECTED_STATUS
            rejected_parts.append(rej)
            logging.info(f'  [{t}] {(~approved).sum()} unit(s) not on the CLASP standing list '
                         f'-> {CLASP_REJECTED_PROGRAM}')
        frames[i] = (t, f[approved].reset_index(drop=True))
        per_sheet_counts[t] = len(frames[i][1])
    matched = {d for t, f in frames if is_clasp_frame(t, f) and 'amtDeviceId' in f.columns
               for d in f['amtDeviceId'].astype(str).str.strip()}
    matched |= {d for a in clasp_ids for d in devices.get(str(a).strip(), set())}
    matched |= {standing_accounts[str(a).strip()] for a in clasp_ids if str(a).strip() in standing_accounts}
    unmatched = sorted(standing - matched)
    if unmatched:
        logging.warning(f'  {len(unmatched)} standing-list serial(s) match no clasp unit: {unmatched}')
    if rejected_parts:
        rejected = pd.concat(rejected_parts, ignore_index=True)
        frames.append((CLASP_REJECTED_PROGRAM, rejected))
        per_sheet_counts[CLASP_REJECTED_PROGRAM] = len(rejected)

# ===============================
# TYPED DATE COLUMNS (per tab, per column)
# ===============================
# DATE CONVENTION: the tabs do not agree. One writes Sale Date month-first
# while writing JSF date day-first in the same rows; others are day-first
# throughout; another is month-first throughout. Parsing them all one way would
# silently turn 05/08 into the wrong month, so the convention is inferred from
# each tab's own unambiguous values and applied only to that tab.
date_parse_report = []
# The mart's own dates settle which way round Sheets-converted values are.
MART = mart_dates([a for _, f in frames if 'accountId' in f.columns for a in f['accountId']])
for tab, frame in frames:
    if tab == AUTO_UNFUNDED_TAB:
        continue    # already real dates from the mart, nothing to infer
    for col in DATE_COLUMNS:
        if col not in frame.columns:
            continue
        values = [v for v in frame[col] if not is_blank(v)]
        dayfirst, first_gt12, second_gt12 = infer_dayfirst(values)
        converted_dmy, votes_as_is, votes_swap = decide_flip(
            list(frame[col]), list(frame['accountId']), col, dayfirst, first_gt12, MART)
        if votes_as_is or votes_swap or converted_dmy:
            logging.info(f'  [{tab}] {col}: Sheets-converted dates '
                         f'{"SWAPPED back" if converted_dmy else "kept as stored"} '
                         f'(mart agrees as stored {votes_as_is}, swapped {votes_swap})')
        parsed = [resolve_date(v, a, col, dayfirst, converted_dmy, MART)
                  for v, a in zip(frame[col], frame['accountId'])]
        failed = sum(1 for v, p in zip(frame[col], parsed)
                     if not is_blank(v) and p is None)
        # the parsed dates replace the sheet's text in the same column
        frame[col] = [to_date(p) for p in parsed]
        date_parse_report.append((tab, col, 'day-first' if dayfirst else 'month-first',
                                  first_gt12, second_gt12, len(values), failed))

for tab, col, order, f12, s12, total, failed in date_parse_report:
    level = logging.WARNING if failed else logging.INFO
    logging.log(level,
                f'  [{tab}] {col}: read as {order} '
                f'(evidence {f12} day-only / {s12} month-only), '
                f'{total} values, {failed} unparseable -> NULL')

# ===============================
# COMBINE INTO ONE STRUCTURE
# ===============================
# Union of every column across every tab, so all tabs land in one table with
# the same shape. Columns a tab doesn't have come through as empty strings.
all_columns = []
for _, frame in frames:
    for col in frame.columns:
        if col not in all_columns:
            all_columns.append(col)

# The program metadata always sits at the end, in a fixed order.
tail_columns = ['unitStatusType'] + META_COLUMNS
data_columns = [c for c in all_columns if c not in tail_columns + AUDIT_COLUMNS]
all_columns  = data_columns + tail_columns

df = pd.concat([frame.reindex(columns=all_columns + ['remarks']) for _, frame in frames],
               ignore_index=True)

# The hand-written program dates become real dates too.
for col in PROGRAM_DATE_COLUMNS:
    df[col] = [parse_loose_date(v) for v in df[col]]

# Every other column is stored exactly as written in the sheet.
string_columns = [c for c in all_columns if c not in ALL_DATE_COLUMNS]
df[string_columns] = df[string_columns].fillna('').astype(str)

# reindex fills gaps with NaN, so normalise the date columns back to date/None.
date_columns = [c for c in all_columns if c in ALL_DATE_COLUMNS]
for col in date_columns:
    df[col] = [to_date(v) for v in df[col]]

# ===============================
# AUDIT COLUMNS
# ===============================
# None of these come from the sheet. createdAt is the date this sync ran, and
# the updated* pair are left blank for someone to fill in later. remarks is blank
# too, except on rows the automatic unfunded intake added (it says so there).
df['createdBy'] = CREATED_BY
df['createdAt'] = date.today()
df['updatedBy'] = ''
df['updatedAt'] = None
df['remarks']    = df['remarks'].fillna('').astype(str)

all_columns  = all_columns + AUDIT_COLUMNS
date_columns = date_columns + AUDIT_DATE_COLUMNS
df = df[all_columns]

logging.info(f'Combined total: {len(df)} rows across {len(frames)} tabs, '
             f'{len(all_columns)} columns.')
for title, count in per_sheet_counts.items():
    logging.info(f'  {title}: {count} rows')

if INSPECT_ONLY:
    print('\n--- COLUMNS ---')
    for col in all_columns:
        print(f'  {col}  ({"Nullable(Date)" if col in date_columns else "String"})')
    print('\n--- SAMPLE ---')
    print(df.head(8).to_string())
    print('\n--- ROWS PER TAB ---')
    for title, count in per_sheet_counts.items():
        print(f'  {title}: {count}')
    raise SystemExit(0)

# ===============================
# CLICKHOUSE CONNECTION
# ===============================
logging.info('Connecting to ClickHouse...')
ch = connect_clickhouse()

# ===============================
# DROP AND RECREATE TABLE
# ===============================
logging.info('Recreating table...')
ch.command(f'DROP TABLE IF EXISTS {CLICKHOUSE_DB}.`{CLICKHOUSE_TABLE}`')

column_defs = []
for col in all_columns:
    if col in date_columns:
        column_defs.append(f'    `{col}` Nullable(Date)')
    else:
        column_defs.append(f'    `{col}` String')
column_defs.append("    `syncedAt` DateTime('Africa/Nairobi') DEFAULT now()")
column_sql = ',\n'.join(column_defs)

ch.command(f"""
CREATE TABLE {CLICKHOUSE_DB}.`{CLICKHOUSE_TABLE}` (
{column_sql}
)
ENGINE = MergeTree()
ORDER BY tuple()
""")

# ===============================
# INSERT DATA (chunked, with retries)
# ===============================
logging.info('Inserting new data...')

BATCH_SIZE = 5000
table_name = f'{CLICKHOUSE_DB}.`{CLICKHOUSE_TABLE}`'

for start in range(0, len(df), BATCH_SIZE):
    batch = df.iloc[start:start + BATCH_SIZE]
    for attempt in range(1, 4):
        try:
            ch.insert_df(table=table_name, df=batch)
            break
        except Exception as e:
            if attempt == 3:
                raise
            logging.warning(f'Insert failed for rows {start}-{start + len(batch)} '
                            f'(attempt {attempt}/3): {e}. Retrying in 10s...')
            time.sleep(10)
    logging.info(f'Inserted rows {start}-{start + len(batch)} of {len(df)}.')

# ===============================
# SNAPSHOT HISTORY
# ===============================
# accounts_under_rbf is rebuilt every run, so it only shows today. A copy of it
# is kept per run date in HISTORY_TABLE, which answers "which accounts were in
# Unfunded on 15 Dec 2026 but not on 16 Feb 2027". A second run on the same day
# replaces that day's snapshot instead of doubling it.
HISTORY_TABLE = 'accounts_under_rbf_history'
history = f'{CLICKHOUSE_DB}.`{HISTORY_TABLE}`'
ch.command(f"""
CREATE TABLE IF NOT EXISTS {history} (
    `snapshotDate`  Date,
    `program`       String,
    `programStatus` String,
    `accountId`     String,
    `accountRef`    String,
    `customerNames` String,
    `product`       String,
    `amtDeviceId`   String,
    `saleDate`      Nullable(Date),
    `remarks`       String,
    `syncedAt`      DateTime('Africa/Nairobi')
)
ENGINE = MergeTree()
ORDER BY (snapshotDate, program, accountId)
""")
snap = ch.query(f'SELECT toDate(max(syncedAt)) FROM {table_name}').result_rows[0][0]
ch.command(f"DELETE FROM {history} WHERE snapshotDate = '{snap}'")
ch.command(f"""
INSERT INTO {history}
SELECT toDate(syncedAt), program, programStatus, accountId, accountRef, customerNames,
       product, amtDeviceId, saleDate, remarks, syncedAt
FROM {table_name}
""")
logging.info(f'Snapshot {snap} saved to {HISTORY_TABLE}.')

summary = ' | '.join(f'{title}: {count}' for title, count in per_sheet_counts.items())
logging.info(f'Successfully loaded {len(df)} rows into {CLICKHOUSE_TABLE} ({summary})')
print(f'Successfully loaded {len(df)} rows into {CLICKHOUSE_TABLE}')
print(summary)
# python rbf.py
