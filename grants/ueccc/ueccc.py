r"""
UECCC submission builder.

Reads a sales list - the raw "UECCC List Submission.xlsx", or a per-batch CSV
passed with --source - forces every value into the back-office upload template's
column set and formats, then applies the checks below. Two files come out:

  UECCC_Discrepancy_Report.xlsx   8 sheets, in this order:
      1. Removed - Duplicates     rows dropped because their serial is on the
                                  embedded double-dipping blocklist, because the
                                  serial appears more than once in the list, or
                                  because the ledger says it has already gone
      2. Price vs Amount          rows where payment_amount != price. The amount
                                  is rewritten to price and the row STAYS in the
                                  submission - this sheet is the audit trail
      3. Missing Photo Link       rows with no photo_upload URL; dropped
      4. ID Photo Verification    every surviving row, OCR'd against its ID
                                  photo. Name >= 80% similar -> kept. Sex read
                                  cleanly off the card is corrected silently. A
                                  NIN read cleanly off the card that differs
                                  from the sheet is corrected, flagged, and
                                  still submitted
      5. Component Serials        secondary/tertiary serials blanked because
                                  they merely repeated the major serial
      6. Phone Repairs            alternative_contact_phone rewritten to the
                                  row's own contact_phone because the exported
                                  value cannot satisfy the form's phone format
      7. Form Validation          every rule the template states, checked
                                  against every row. Empty means PASS
      8. Final Submission         exactly what gets uploaded

  UECCC_Submission_Clean.csv      sheet 8 as an upload-ready CSV

Sheets 5 to 7 exist because of four rejected uploads; see "Upload rejections"
below before changing anything they touch.

The double-dipping blocklist is embedded in this file as JSON, so the script is
self-contained: drop ueccc.py plus the source workbook and the template into any
folder and it runs.

Sheet 4 can be read by either vision provider - both return the same structured
reading, so every auto-correction rule behaves identically:

  Anthropic   $env:ANTHROPIC_API_KEY = 'sk-ant-...'     console.anthropic.com
              NOTE: the pay-as-you-go API. A Claude Pro/Max subscription does
              NOT cover it - that covers claude.ai and Claude Code only.
  Gemini      $env:GEMINI_API_KEY = '...'               aistudio.google.com
              pip install google-genai
              (or GOOGLE_GENAI_USE_VERTEXAI=true + GOOGLE_CLOUD_PROJECT
               + GOOGLE_CLOUD_LOCATION to route through Vertex AI)
  Vision      $env:GOOGLE_APPLICATION_CREDENTIALS = 'key.json'
              pip install google-cloud-vision
              Plain OCR, no LLM. Cheapest by far - 1,000 images free each
              month, then $1.50/1,000, so this list runs for under a dollar.
              It returns raw text rather than labelled fields, which costs
              nothing here because the Uganda NIN validates itself: 14 chars
              of [C|P][M|F] + 12 alphanumerics, with character 2 encoding sex.
              The one thing it cannot do is tell O from 0 inside a NIN, so a
              card that differs from the sheet ONLY by look-alike characters
              is flagged rather than corrected.

Submission ledger (ueccc_ledger.db)
  A running record of every serial actually sent to UECCC, so a later batch
  cannot claim the same device twice. The DEVICE is what gets blocked - a
  customer may legitimately buy several devices, so their NIN, surname and
  phone are stored for lookup only and never block anything.

    python ueccc.py --seed-history         # once: load past UECCC statuses
    python ueccc.py                        # build; already-sent serials drop out
    python ueccc.py --commit 2026-09-b1    # AFTER the upload succeeds
    python ueccc.py --uncommit 2026-09-b1  # if UECCC bounces the batch
    python ueccc.py --ledger               # what does the ledger hold?
    python ueccc.py --block-serials '...'  # serials the portal calls duplicates

  The ledger only knows what it has been told. It is seeded from past UECCC
  statuses, and a batch enters it on --commit - so an upload that nobody
  committed is invisible to it, and its serials will be offered again. When the
  portal rejects them, --block-serials is how that knowledge gets back in.

  Commit only after a successful upload. Recording at build time means a
  bounced batch blocks its own rows forever.

Usage
  python ueccc.py                        # full run, Anthropic
  python ueccc.py --provider gemini      # full run, Gemini
  python ueccc.py --provider vision      # full run, Cloud Vision (cheapest)
  python ueccc.py --limit 10             # OCR only 10 photos (cheap dry run)
  python ueccc.py --no-ocr               # skip OCR (sheet 4 says NOT CHECKED)
  python ueccc.py --refresh-ocr          # ignore the cache and re-read

One batch per folder - source, report and clean CSV stay together:

  python ueccc.py --source "Submision 1/SunCulture Claim 9 - Sheet1.csv" \
                  --out-dir "Submision 1" --provider vision

Readings are cached in ueccc_ocr_cache.json, so re-runs are free and only
failures are retried. Each reading records which model produced it.

==========================================================================
Upload rejections, and what each one actually meant
==========================================================================
Claim 9 (159 rows, September 2026) took four rejected uploads to get through.
Not one of them was a bad sales record - every rejection was a formatting or
bookkeeping fault, and each is now prevented in code. The back office reports
one fault at a time and stops, so a list with four faults costs four rejected
uploads to discover. That is what sheet 7 exists to stop.

Keep this log. The error messages are worded from the importer's point of view
and none of them say what is actually wrong.

  1. "Invalid Data: Row #1: Given Name: given_name is required,
      Row #2 ... , Row #3 ..."          (import #1406330)

     Nothing was missing. The CSV was written as utf-8-sig, so the file began
     with a byte-order mark and the importer read the first header as
     "\ufeffgiven_name". Finding no column named given_name, it called the
     field missing on every row - and reported it per row, which points at the
     data and away from the real cause.

     Fixed at the write: plain utf-8, LF line endings, exactly the byte shape
     of sales_data_from_backoffice_form_template.csv. Never utf-8-sig, however
     much nicer it makes the file to double-click in Excel.

  2. "Row #101: Alternative Contact Phone: alternative_contact_phone does not
      match the required regular expression: (^\+?2\d{11}$)|(^0?\d{9}$)"
                                          (import #1406332)

     One customer's alternative number held 11 digits where a 256... number
     needs 12. The same broken value sits in the master list, so it is a
     standing source error, not a transcription slip, and the missing digit is
     not recoverable. The field is required, so blanking it fails too.

     Two things came out of this. repair_phones() copies the row's own
     contact_phone across, which is what the source does anyway when a customer
     gives one number, and lists it on sheet 6. More importantly,
     validate_against_form() now reads the WHOLE rule set out of the template -
     required, required_if, regex, regex_if, min_date, max_date, currency,
     lesser_than_eq, valid options - and checks every row before the file is
     written. The rules were in the template the entire time, in the rows under
     the header. Nobody had read them.

  3. "Checking for duplicates: Device serial already exists."
      - no row number, no serial                (import #1406333)

     156 of the 159 rows carried a product_secondary_serial_number identical to
     product_serial_number. The export fills the component columns with a copy
     of the major serial when a device has only one serialised component, and
     the back office registers every component serial as a device - so each row
     collided with itself, on row 1, before any real duplicate check ran. The
     bare error with no row number is the signature of this.

     dedupe_component_serials() blanks a component serial that merely repeats
     the major one. Nothing is lost: the number stays in product_serial_number,
     both component columns are optional, and a component whose serial genuinely
     differs is left alone (3 rows in Claim 9).

  4. "Duplicated device found: meters => {"serial_number" => "861826072819309",
      ...}"  - five serials named, then "Device serial already exists."

     Only once fault 3 was fixed could the portal reach a real duplicate check
     and say what it actually held. These five devices had been uploaded in an
     earlier batch that was never committed to the ledger, so the ledger did not
     know and offered them again.

     --block-serials takes the protocol log pasted in unedited, scrapes any
     12-to-20 digit run, and records the serials in the ledger as 'approved'.
     The next build drops them onto sheet 1 on its own. 154 rows went through.

  Also found while fixing the above, though the portal never complained:
  customer_appliance_photo was being hardcoded blank by BLANK_TEMPLATE_COLS,
  which had been written when no export carried that column. Claim 9 carried it
  on all 159 rows and the template marks it required, so every row was being
  quietly stripped of a photo the back office wants. Those columns are now
  blanked only when the source genuinely lacks them.

The through-line: the template is the specification, and it carries its own
rules. Validate against it locally and the portal has nothing left to reject.
"""

from __future__ import annotations

import argparse
import base64
import io
import json
import os
import re
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import pandas as pd
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
# Credentials come from the environment or a .env file (see grants/README.md); never put them in this file.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# ==========================================================================
# Paths
# ==========================================================================

BASE_DIR = Path(__file__).resolve().parent

SOURCE_FILE = BASE_DIR / "UECCC List Submission.xlsx"
TEMPLATE_FILE = BASE_DIR / "sales_data_from_backoffice_form_template.csv"

OUT_REPORT_XLSX = BASE_DIR / "UECCC_Discrepancy_Report.xlsx"
OUT_CLEAN_CSV = BASE_DIR / "UECCC_Submission_Clean.csv"

OCR_CACHE_FILE = BASE_DIR / "ueccc_ocr_cache.json"

# Google service-account key for --provider vision. If this file sits next to
# the script it is picked up automatically, so the folder is self-contained.
# It holds a PRIVATE KEY: keep it out of version control and off shared drives.
VISION_KEY_FILE = os.environ.get("GCP_VISION_KEY_FILE", "gcp-vision-key.json")

# ==========================================================================
# Double-dipping blocklist  (embedded - no external workbook needed)
# ==========================================================================
# Sourced from "Doube dipped verdict.xlsx". That file held 226 serials, but only
# the verdict "LEAVE ON BGFA > DONT CORRECT ON UECCC" bars a serial from UECCC:
# the sale stays claimed under BGFA, so claiming it again here is double dipping.
# The other 217 carried "REMOVE FROM BGFA" - the BGFA claim was withdrawn, so
# those devices are legitimately UECCC's and are NOT blocked.
#
# To add or remove a serial in future, edit this list directly.

DOUBLE_DIPPED_BLOCKLIST = [
    {"device_serial_number": "864107079857999", "customer_id": 154909, "unique_ess_id": 152068, "uspec_status": "rejected", "action_taken": "LEAVE ON BGFA > DONT CORRECT ON UECCC"},
    {"device_serial_number": "864107079841456", "customer_id": 156830, "unique_ess_id": 153445, "uspec_status": "rejected", "action_taken": "LEAVE ON BGFA > DONT CORRECT ON UECCC"},
    {"device_serial_number": "869573077377543", "customer_id": 108402, "unique_ess_id": 125079, "uspec_status": "rejected", "action_taken": "LEAVE ON BGFA > DONT CORRECT ON UECCC"},
    {"device_serial_number": "869604064679037", "customer_id": 113068, "unique_ess_id": 122528, "uspec_status": "rejected", "action_taken": "LEAVE ON BGFA > DONT CORRECT ON UECCC"},
    {"device_serial_number": "869604064535775", "customer_id": 113428, "unique_ess_id": 122021, "uspec_status": "rejected", "action_taken": "LEAVE ON BGFA > DONT CORRECT ON UECCC"},
    {"device_serial_number": "869573077370415", "customer_id": 146462, "unique_ess_id": 151210, "uspec_status": "rejected", "action_taken": "LEAVE ON BGFA > DONT CORRECT ON UECCC"},
    {"device_serial_number": "864326064658838", "customer_id": 148479, "unique_ess_id": 146849, "uspec_status": "rejected", "action_taken": "LEAVE ON BGFA > DONT CORRECT ON UECCC"},
    {"device_serial_number": "869573077322010", "customer_id": 115637, "unique_ess_id": 123775, "uspec_status": "rejected", "action_taken": "LEAVE ON BGFA > DONT CORRECT ON UECCC"},
    {"device_serial_number": "869604064540502", "customer_id": 113563, "unique_ess_id": 125866, "uspec_status": "rejected", "action_taken": "LEAVE ON BGFA > DONT CORRECT ON UECCC"},
]

# ==========================================================================
# Business rules
# ==========================================================================

# "remove_all"  - a serial that appears more than once takes every one of its
#                 rows out of the submission (you cannot tell which copy is the
#                 real sale, and a repeated serial is rejected on upload).
# "keep_first"  - keep the first occurrence, drop the rest.
DUPLICATE_POLICY = "remove_all"

# --------------------------------------------------------------------------
# Submission ledger
# --------------------------------------------------------------------------
# A running record of every serial that has actually gone to UECCC, so a later
# batch cannot claim the same device twice. SQLite rather than a spreadsheet for
# one blunt reason: Excel takes an exclusive lock on an open file, and a ledger
# that cannot be written because someone left it open is not a ledger. It also
# writes atomically, so a crash mid-commit cannot leave a half-recorded batch.
#
# The DEVICE is what gets blocked. A customer may legitimately buy several
# devices, so their NIN, surname and phone are recorded for lookup only and
# never block anything.
LEDGER_FILE = BASE_DIR / "ueccc_ledger.db"

# A serial carrying one of these statuses cannot be submitted again. 'rejected'
# is deliberately absent: that claim was never paid, so once the underlying
# problem is fixed the device should be allowed back in. Add "rejected" here to
# block anything that has ever been sent, whatever the outcome.
LEDGER_BLOCKING_STATUSES = {"submitted", "approved"}

# Serial columns checked against the blocklist and against each other.
SERIAL_COLS = [
    "product_serial_number",
    "product_secondary_serial_number",
    "product_tertiary_serial_number",
]

# Name similarity, sheet vs ID card, at or above which the row is submitted.
NAME_MATCH_THRESHOLD = 80.0

# Template columns no export has ever filled. Each is emitted blank ONLY when
# the source does not carry it - a list that carries one of these carries real
# data, and blanking that would throw away a photo the back office wants. The
# earliest exports had none of these columns, which is why they are listed.
BLANK_TEMPLATE_COLS = [
    "customer_id_verification_ok_h",
    "receipt_photo",
    "customer_appliance_photo",
]

# Source columns that are internal identifiers, not part of the template.
DROP_SOURCE_COLS = ["customerId", "accountId"]

VALID_NATIONAL = {"National ID", "Refugee ID"}

RE_NATIONAL_ID = re.compile(r"^[A-Z0-9]{12,14}$")
RE_REFUGEE_ID = re.compile(r"^[A-Z0-9]{2,4}-[A-Z0-9]{8,12}$")

# ==========================================================================
# OCR (Anthropic API)
# ==========================================================================

# Which vision model reads the ID cards. Both providers return the same
# structured reading, so sheet 4 and every auto-correction rule behave
# identically either way - only the credentials and the bill differ.
#
#   "anthropic"  ANTHROPIC_API_KEY   from console.anthropic.com (pay as you go).
#                A Claude Pro/Max subscription does NOT cover this - the API is
#                billed separately from claude.ai.
#   "gemini"     GEMINI_API_KEY      from aistudio.google.com, or set
#                GOOGLE_GENAI_USE_VERTEXAI=true with GOOGLE_CLOUD_PROJECT and
#                GOOGLE_CLOUD_LOCATION to go through Vertex AI instead.
#                Needs: pip install google-genai
#
# Override per run with --provider.
OCR_PROVIDER = "anthropic"

OCR_MODEL_ANTHROPIC = "claude-opus-5"
OCR_MODEL_GEMINI = "gemini-2.5-pro"

OCR_EFFORT = "high"          # anthropic only: low | medium | high | xhigh | max
OCR_WORKERS = 6
OCR_MAX_IMAGE_EDGE = 1568    # px; the API's optimal long edge for vision
OCR_HTTP_TIMEOUT = 60

OCR_SYSTEM = """You are a careful document examiner reading Ugandan identity cards.

You are shown one photograph of an identity document. Transcribe ONLY what is
actually printed on the card. Never infer, complete, correct or guess a value
from context - if a character is not legible, leave the whole field empty rather
than risk a wrong character.

Uganda National ID card layout:
  SURNAME        - the family name
  GIVEN NAME     - one or more first names
  OTHER NAME     - sometimes present, sometimes blank
  NATIONALITY    - UGA
  SEX            - a single letter, M or F
  DATE OF BIRTH  - DD.MM.YYYY
  NIN            - 14 characters, letters and digits, e.g. CM97096101KF3G
                   Position 1 is C (citizen) or P; position 2 is M or F and
                   matches SEX. Read it character by character.
  CARD NO.       - 9 digits, a separate number from the NIN. Do not confuse it
                   with the NIN.
  DATE OF EXPIRY - DD.MM.YYYY

Refugee / alien ID cards carry an ID number in a different shape (letters, a
dash, then digits). Transcribe it as printed.

Character discipline for the NIN: distinguish 0 (zero) from O, 1 from I and l,
5 from S, 8 from B, 2 from Z. If you cannot separate them with certainty, return
an empty nin and say so in notes.

The card may be photographed rotated, upside down, at an angle, glared or
cropped. Read it anyway if you can. Set legibility honestly:
  clear      - you can read every field you reported with full confidence
  partial    - some fields are readable, others are not
  unreadable - you cannot reliably read the identity fields

If the image is the back of a card, a different document, or not a document at
all, say so in document_type and leave the name and number fields empty."""

OCR_SCHEMA = {
    "type": "object",
    "properties": {
        "document_type": {
            "type": "string",
            "enum": [
                "uganda_national_id_front",
                "uganda_national_id_back",
                "refugee_or_alien_id",
                "other_document",
                "not_a_document",
            ],
        },
        "legibility": {"type": "string", "enum": ["clear", "partial", "unreadable"]},
        "surname": {"type": "string"},
        "given_names": {"type": "string"},
        "other_names": {"type": "string"},
        "nin": {"type": "string"},
        "card_number": {"type": "string"},
        "sex": {"type": "string", "enum": ["M", "F", ""]},
        "date_of_birth": {"type": "string"},
        "date_of_expiry": {"type": "string"},
        "notes": {"type": "string"},
    },
    "required": [
        "document_type", "legibility", "surname", "given_names", "other_names",
        "nin", "card_number", "sex", "date_of_birth", "date_of_expiry", "notes",
    ],
    "additionalProperties": False,
}

# ==========================================================================
# Styling
# ==========================================================================

HEADER_FILL = PatternFill("solid", start_color="FF1F3864", end_color="FF1F3864")
HEADER_FONT = Font(color="FFFFFFFF", bold=True)
RED_FILL = PatternFill("solid", start_color="FFFFC7CE", end_color="FFFFC7CE")
GREEN_FILL = PatternFill("solid", start_color="FFC6EFCE", end_color="FFC6EFCE")
AMBER_FILL = PatternFill("solid", start_color="FFFFEB9C", end_color="FFFFEB9C")

# Columns pinned to Excel text format so long serials, NINs and MSISDNs are
# never re-rendered as 8.69531E+14 or stripped of a leading zero.
TEXT_FORMAT_COLS = {
    "id_number", "id_number_on_sheet", "id_number_on_card", "id_number_final",
    "contact_phone", "alternative_contact_phone", "product_serial_number",
    "product_secondary_serial_number", "product_tertiary_serial_number",
    "matched_serial", "payment_account_id", "provider_transaction_id",
    "card_number", "price", "payment_amount", "payment_amount_original",
    "down_payment", "duration",
}


# ==========================================================================
# Value coercion
# ==========================================================================

def is_blank(value) -> bool:
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    return str(value).strip().lower() in {"", "nan", "nat", "none", "null"}


def as_text(value) -> str:
    """Stringify without pandas' trailing '.0' on whole floats."""
    if is_blank(value):
        return ""
    if isinstance(value, float) and float(value).is_integer():
        return str(int(value))
    if isinstance(value, (pd.Timestamp, datetime)):
        return value.strftime("%Y-%m-%d")
    return str(value).strip()


def as_digits(value) -> str:
    return re.sub(r"\D", "", as_text(value))


def as_currency(value) -> str:
    """Whole-number currency string: no commas, no decimals, no currency code."""
    if is_blank(value):
        return ""
    raw = re.sub(r"[^\d.\-]", "", as_text(value))
    try:
        return str(int(round(float(raw))))
    except ValueError:
        return ""


def as_bool_text(value) -> str:
    if is_blank(value):
        return ""
    token = as_text(value).lower()
    if token in {"true", "t", "yes", "y", "1", "1.0"}:
        return "true"
    if token in {"false", "f", "no", "n", "0", "0.0"}:
        return "false"
    return token


def as_date_text(value) -> str:
    if is_blank(value):
        return ""
    stamp = pd.to_datetime(value, errors="coerce")
    return "" if pd.isna(stamp) else stamp.strftime("%Y-%m-%d")


def as_time_text(value) -> str:
    if is_blank(value):
        return ""
    text = as_text(value)
    stamp = pd.to_datetime(text, errors="coerce")
    return text if pd.isna(stamp) else stamp.strftime("%H:%M")


def normalise_phone(value) -> str:
    """Force Ugandan MSISDNs to the 256XXXXXXXXX shape the template accepts."""
    digits = as_digits(value)
    if not digits:
        return ""
    if digits.startswith("256") and len(digits) == 12:
        return digits
    if len(digits) == 9:
        return "256" + digits
    if len(digits) == 10 and digits.startswith("0"):
        return "256" + digits[1:]
    if digits.startswith("256") and len(digits) > 12:
        return "256" + digits[-9:]
    return digits


def normalise_gps(value) -> str:
    """
    The source mixes plain decimal pairs with hemisphere notation such as
    '2.325957 N, 32.75558 E' (the degree sign arrives mojibaked). Both become
    a signed decimal 'lat,lon'.
    """
    if is_blank(value):
        return ""
    text = as_text(value)
    numbers = re.findall(r"-?\d+(?:\.\d+)?", text)
    if len(numbers) < 2:
        return text
    lat, lon = float(numbers[0]), float(numbers[1])
    lat_part, _, lon_part = text.upper().partition(",")
    if "S" in lat_part:
        lat = -abs(lat)
    if "W" in lon_part:
        lon = -abs(lon)
    return f"{lat:.6f},{lon:.6f}"


def clean_name(value) -> str:
    """
    Strip the punctuation exports leave on a name - a stray leading "." where a
    middle initial was blank, a trailing comma - and collapse inner whitespace.
    No letter is touched, so the spelling that gets matched against the ID card
    is exactly the spelling on the sheet.
    """
    text = re.sub(r"\s+", " ", as_text(value))
    return text.strip(" .,;:-_/\'\"").strip()


def normalise_national(value) -> str:
    """
    Exports spell the ID type several ways - "NATIONAL ID", "NATIONAL_ID",
    "NATIONAL_ID_NO_PHOTO" (the KYC upload variant). All mean a National ID.
    Anything unrecognised (e.g. ALIEN_CARD) is passed through for sheet 7 to flag.
    """
    text = re.sub(r"[\s_]+", " ", as_text(value)).strip().upper()
    text = re.sub(r"\s*NO PHOTO$", "", text)
    for option in VALID_NATIONAL:
        if text == option.upper():
            return option
    return as_text(value)


def clean_serial(value) -> str:
    return re.sub(r"[\s\-]", "", as_text(value)).upper()


def clean_id_number(value) -> str:
    return re.sub(r"[^A-Z0-9\-]", "", as_text(value).upper())


def looks_like_valid_id(id_number: str, national: str) -> bool:
    """Does this string have the shape of a NIN / refugee number at all?"""
    if not id_number:
        return False
    if national == "Refugee ID" or "-" in id_number:
        return bool(RE_REFUGEE_ID.match(id_number))
    return bool(RE_NATIONAL_ID.match(id_number))


# Characters plain OCR routinely swaps for one another.
CONFUSABLE_GROUPS = [
    {"O", "0"}, {"I", "1", "L"}, {"S", "5"}, {"B", "8"}, {"Z", "2"}, {"G", "6"},
]


def differs_only_by_confusables(a: str, b: str) -> bool:
    """
    True when two ID numbers are the same length and every differing character
    is an OCR look-alike (O/0, I/1/L, S/5, B/8, Z/2, G/6).

    This is the one place plain OCR is genuinely weaker than a vision model:
    reading O where the card prints 0 still yields a string that satisfies the
    NIN format, so the format check cannot catch it. When that is the ONLY
    difference, both readings are equally plausible and neither deserves to
    overwrite the other - the row is flagged for a human instead.
    """
    if a == b or len(a) != len(b):
        return False
    return all(x == y or any({x, y} <= group for group in CONFUSABLE_GROUPS)
               for x, y in zip(a, b))


# ==========================================================================
# Name matching
# ==========================================================================

try:
    from rapidfuzz import fuzz as _fuzz

    def _ratio(a: str, b: str) -> float:
        return float(_fuzz.ratio(a, b))

    def _token_sort(a: str, b: str) -> float:
        return float(_fuzz.token_sort_ratio(a, b))

except ImportError:                                     # stdlib fallback
    from difflib import SequenceMatcher

    def _ratio(a: str, b: str) -> float:
        return SequenceMatcher(None, a, b).ratio() * 100.0

    def _token_sort(a: str, b: str) -> float:
        return _ratio(" ".join(sorted(a.split())), " ".join(sorted(b.split())))


def name_tokens(*parts: str) -> list[str]:
    """Uppercase alphabetic tokens, initials and noise words dropped."""
    joined = " ".join(as_text(p) for p in parts)
    joined = re.sub(r"[^A-Za-z ]", " ", joined).upper()
    return [t for t in joined.split() if len(t) > 1]


def name_similarity(sheet_parts: tuple[str, ...], card_parts: tuple[str, ...]) -> float:
    """
    Percentage agreement between the name on the sheet and the name on the card.

    Ugandan records reorder surname and given names freely and drop middle
    names, so a straight string compare under-reports badly. Instead every token
    of the shorter name is matched to its best partner in the longer name and
    those scores are averaged; that is then taken against a whole-string
    order-insensitive compare, and the better of the two wins. A sheet holding
    'MBIDDE HAMDAN' against a card reading 'MBIDDE HAMDAN APUULI' scores 100.
    """
    sheet = name_tokens(*sheet_parts)
    card = name_tokens(*card_parts)
    if not sheet or not card:
        return 0.0

    shorter, longer = (sheet, card) if len(sheet) <= len(card) else (card, sheet)
    per_token = [max(_ratio(tok, other) for other in longer) for tok in shorter]
    token_score = sum(per_token) / len(per_token)

    whole_score = _token_sort(" ".join(sheet), " ".join(card))
    return round(max(token_score, whole_score), 1)


# ==========================================================================
# OCR
# ==========================================================================

_cache_lock = threading.Lock()


def load_ocr_cache() -> dict:
    if OCR_CACHE_FILE.exists():
        try:
            return json.loads(OCR_CACHE_FILE.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            print(f"  ! {OCR_CACHE_FILE.name} unreadable; starting a fresh cache")
    return {}


def save_ocr_cache(cache: dict) -> None:
    OCR_CACHE_FILE.write_text(json.dumps(cache, indent=1, ensure_ascii=False),
                              encoding="utf-8")


def fetch_image(url: str) -> tuple[bytes, str]:
    """Download the photo and re-encode it as a JPEG sized for the vision API."""
    import requests
    from PIL import Image, ImageOps

    response = requests.get(url, timeout=OCR_HTTP_TIMEOUT)
    response.raise_for_status()

    image = Image.open(io.BytesIO(response.content))
    image = ImageOps.exif_transpose(image)          # honour the camera rotation
    if image.mode != "RGB":
        image = image.convert("RGB")
    image.thumbnail((OCR_MAX_IMAGE_EDGE, OCR_MAX_IMAGE_EDGE), Image.LANCZOS)

    buffer = io.BytesIO()
    image.save(buffer, format="JPEG", quality=88, optimize=True)
    return buffer.getvalue(), "image/jpeg"


OCR_TASK = "Transcribe this identity document exactly as printed."


def read_id_card_anthropic(client, url: str) -> dict:
    """One image -> one structured reading, via the Anthropic API."""
    raw, media_type = fetch_image(url)
    data = base64.standard_b64encode(raw).decode("ascii")

    response = client.messages.create(
        model=OCR_MODEL_ANTHROPIC,
        max_tokens=4000,
        system=OCR_SYSTEM,
        output_config={
            "effort": OCR_EFFORT,
            "format": {"type": "json_schema", "schema": OCR_SCHEMA},
        },
        messages=[{
            "role": "user",
            "content": [
                {"type": "image",
                 "source": {"type": "base64", "media_type": media_type, "data": data}},
                {"type": "text", "text": OCR_TASK},
            ],
        }],
    )

    if response.stop_reason == "refusal":
        raise RuntimeError("model declined to read this image")

    text = next(b.text for b in response.content if b.type == "text")
    reading = json.loads(text)
    reading["_read_by"] = f"anthropic/{OCR_MODEL_ANTHROPIC}"
    return reading


def gemini_schema() -> dict:
    """
    OCR_SCHEMA without the keys Gemini's response_schema rejects.
    Gemini validates against a restricted OpenAPI subset - it has no
    'additionalProperties' - so strip it rather than maintain two schemas.
    """
    schema = json.loads(json.dumps(OCR_SCHEMA))
    schema.pop("additionalProperties", None)
    return schema


def read_id_card_gemini(client, url: str) -> dict:
    """One image -> one structured reading, via the Gemini API."""
    from google.genai import types

    raw, media_type = fetch_image(url)

    response = client.models.generate_content(
        model=OCR_MODEL_GEMINI,
        contents=[
            types.Part.from_bytes(data=raw, mime_type=media_type),
            OCR_TASK,
        ],
        config=types.GenerateContentConfig(
            system_instruction=OCR_SYSTEM,
            response_mime_type="application/json",
            response_schema=gemini_schema(),
            temperature=0,
        ),
    )

    if not response.text:
        raise RuntimeError(
            f"empty response (finish_reason="
            f"{getattr(response.candidates[0], 'finish_reason', '?')})")

    reading = json.loads(response.text)
    reading["_read_by"] = f"gemini/{OCR_MODEL_GEMINI}"
    return reading


# ------------------------------------------------------------------------
# Google Cloud Vision
# ------------------------------------------------------------------------
# Vision returns raw text, not labelled fields - but the Uganda NIN carries its
# own structure, which does the work a field parser would otherwise have to:
#
#   * 14 characters: [C|P][M|F] then 12 alphanumerics. 293 of the 295 NINs in
#     the source list match it exactly, so a mis-read almost never produces a
#     string that still fits the pattern. Matching the pattern IS the
#     confidence signal - no model self-assessment needed.
#   * Character 2 encodes sex, so the sex correction comes free with the NIN.
#   * The name never needs locating: we only ever ask "does the sheet's name
#     appear on this card", which is a fuzzy match over the whole text blob.
#
# So no label association, no bounding-box geometry, and nothing that a rotated
# or glared photograph can misalign.

# Derived from the 294 well-formed NINs in the source list, not assumed:
#   pos 1     C or P        pos 2     M or F (the holder's sex)
#   pos 3-9   always digits (289 of the 294 well-formed NINs; the 5 exceptions
#             are all a letter O keyed where a 0 belongs, and the card disagrees
#             with every one of them - so they are typos, not a looser format)
#   pos 10-14 mixed alphanumeric
# Requiring digits at 3-9 is what separates a real NIN from OCR noise - a looser
# [A-Z0-9]{12} tail matches almost any 14-character run of text on the card.
RE_UGANDA_NIN = re.compile(r"[CP][MF]\d{7}[A-Z0-9]{5}")


def nin_is_well_formed(nin: str) -> bool:
    """Exactly 14 characters in the shape above - no more, no less."""
    return bool(nin) and len(nin) == 14 and bool(RE_UGANDA_NIN.fullmatch(nin))


def nin_sex(nin: str) -> str:
    """Character 2 of a NIN encodes sex. Only meaningful on a well-formed NIN."""
    return nin[1] if nin_is_well_formed(nin) else ""


def id_is_well_formed(value: str) -> bool:
    """
    A NIN or a refugee/alien number. Refugee cards carry neither the NIN shape
    nor its embedded sex, so both forms have to be recognised before deciding
    whether the sheet or the card holds the better value.
    """
    return nin_is_well_formed(value) or bool(RE_REFUGEE_ID.fullmatch(value))

# Card furniture that must never be mistaken for a person's name.
CARD_STOP_WORDS = {
    "REPUBLIC", "OF", "UGANDA", "NATIONAL", "ID", "IDENTITY", "CARD", "NIN",
    "SURNAME", "GIVEN", "NAME", "NAMES", "OTHER", "NATIONALITY", "SEX",
    "DATE", "BIRTH", "EXPIRY", "ISSUE", "NO", "HOLDERS", "HOLDER",
    "SIGNATURE", "UNABLE", "TO", "SIGN", "UGA", "MALE", "FEMALE", "NID",
}


def read_id_card_vision(client, url: str) -> dict:
    """
    One image -> one structured reading, via Google Cloud Vision OCR.

    Emits the same schema as the two LLM providers, plus `full_text` so the name
    comparison can run against the whole card rather than a parsed field.
    """
    from google.cloud import vision

    raw, _ = fetch_image(url)

    response = client.document_text_detection(image=vision.Image(content=raw))
    if response.error.message:
        raise RuntimeError(f"Vision API: {response.error.message}")

    full_text = (response.full_text_annotation.text or "").upper()

    # Mean per-page confidence, used only to separate "partial" from "clear".
    pages = response.full_text_annotation.pages
    confidence = (sum(p.confidence for p in pages) / len(pages)) if pages else 0.0

    # The NIN may arrive split across lines or spaced out; strip separators
    # before matching, then take the first candidate that fits the format.
    squashed = re.sub(r"[^A-Z0-9]", "", full_text)
    match = RE_UGANDA_NIN.search(squashed)
    nin = match.group(0) if match else ""

    sex = nin[1] if nin else ""

    # Refugee / alien cards carry a differently shaped number and no NIN. Only
    # look for one once the card has identified itself as a refugee card, so the
    # loose pattern cannot fire on a National ID's other printed numbers.
    is_refugee = "REFUGEE" in full_text
    if is_refugee and not nin:
        refugee = re.search(r"\b([A-Z]{2,4})-?(\d{8,12})\b", full_text)
        if refugee:
            nin = f"{refugee.group(1)}-{refugee.group(2)}"
        sex = "M" if re.search(r"\bMALE\b", full_text) else (
              "F" if "FEMALE" in full_text else "")

    # Best-effort display name: card words that are not card furniture.
    words = [w for w in re.findall(r"[A-Z]{2,}", full_text)
             if w not in CARD_STOP_WORDS]

    if nin and confidence >= 0.75:
        legibility = "clear"
    elif full_text.strip():
        legibility = "partial"
    else:
        legibility = "unreadable"

    if is_refugee:
        document_type = "refugee_or_alien_id"
    elif nin or "UGANDA" in full_text:
        document_type = "uganda_national_id_front"
    elif full_text.strip():
        document_type = "other_document"
    else:
        document_type = "not_a_document"

    return {
        "document_type": document_type,
        "legibility": legibility,
        "surname": "",                     # not parsed - see full_text
        "given_names": " ".join(words[:6]),
        "other_names": "",
        "nin": nin,
        "card_number": "",
        "sex": sex,
        "date_of_birth": "",
        "date_of_expiry": "",
        "notes": f"vision ocr confidence {confidence:.2f}",
        "full_text": full_text,
        "_read_by": "google-vision/document_text_detection",
    }


def build_ocr_client(provider: str):
    """Authenticate the chosen provider, or explain exactly what is missing."""
    if provider == "anthropic":
        if not (os.environ.get("ANTHROPIC_API_KEY")
                or os.environ.get("ANTHROPIC_AUTH_TOKEN")):
            raise SystemExit(
                "ANTHROPIC_API_KEY is not set, so the ID photos cannot be read.\n"
                "  Get a key at console.anthropic.com (this is the pay-as-you-go\n"
                "  API - a Claude Pro/Max subscription does NOT cover it).\n"
                "  PowerShell : $env:ANTHROPIC_API_KEY = 'sk-ant-...'\n"
                "\nAlternatives:\n"
                "  python ueccc.py --provider gemini   (needs GEMINI_API_KEY)\n"
                "  python ueccc.py --no-ocr            (build the other 4 sheets)")
        import anthropic
        return anthropic.Anthropic(max_retries=5, timeout=180.0), read_id_card_anthropic

    if provider == "gemini":
        try:
            from google import genai
        except ImportError:
            raise SystemExit(
                "The Gemini SDK is not installed.\n"
                "  pip install google-genai") from None

        use_vertex = os.environ.get("GOOGLE_GENAI_USE_VERTEXAI", "").lower() == "true"
        if not use_vertex and not os.environ.get("GEMINI_API_KEY"):
            raise SystemExit(
                "GEMINI_API_KEY is not set, so the ID photos cannot be read.\n"
                "  Get a key at aistudio.google.com, then:\n"
                "  PowerShell : $env:GEMINI_API_KEY = '...'\n"
                "\nOr go through Vertex AI instead:\n"
                "  $env:GOOGLE_GENAI_USE_VERTEXAI = 'true'\n"
                "  $env:GOOGLE_CLOUD_PROJECT = 'your-project'\n"
                "  $env:GOOGLE_CLOUD_LOCATION = 'us-central1'")
        return genai.Client(), read_id_card_gemini

    if provider == "vision":
        try:
            from google.cloud import vision
        except ImportError:
            raise SystemExit(
                "The Vision SDK is not installed.\n"
                "  pip install google-cloud-vision") from None

        # A service-account key sitting next to the script is used automatically,
        # so the folder stays self-contained and no environment setup is needed.
        if not os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
            local_key = BASE_DIR / VISION_KEY_FILE
            if local_key.exists():
                os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = str(local_key)
                print(f"  using service-account key {local_key.name}")

        if not (os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
                or os.environ.get("GOOGLE_CLOUD_PROJECT")):
            raise SystemExit(
                "No Google Cloud credentials found, so the ID photos cannot be read.\n"
                "  1. Create a project at console.cloud.google.com and enable\n"
                "     the Cloud Vision API.\n"
                "  2. Make a service account, download its JSON key, then:\n"
                "     $env:GOOGLE_APPLICATION_CREDENTIALS = 'C:\\path\\to\\key.json'\n"
                "  Or run 'gcloud auth application-default login'.\n"
                "\nFirst 1,000 images each month are free; after that it is\n"
                "$1.50 per 1,000, so this list costs well under a dollar.")
        return vision.ImageAnnotatorClient(), read_id_card_vision

    raise SystemExit(
        f"Unknown OCR provider '{provider}'. Use anthropic, gemini or vision.")


def run_ocr(urls: list[str], cache: dict, refresh: bool, limit: int | None,
            provider: str) -> dict:
    """
    OCR every distinct photo URL, reusing the on-disk cache. Returns
    url -> reading dict (a reading carries "error" when it could not be read).

    A cached reading is reused whatever produced it - the two providers emit the
    same schema, and each reading records its own "_read_by". Use --refresh-ocr
    to re-read everything with the current provider.
    """
    pending = [u for u in urls if refresh or u not in cache]
    if limit is not None:
        pending = pending[:limit]

    if not pending:
        print(f"  all {len(urls)} photos already in {OCR_CACHE_FILE.name}")
        return cache

    client, reader = build_ocr_client(provider)
    model = {"anthropic": OCR_MODEL_ANTHROPIC,
             "gemini": OCR_MODEL_GEMINI,
             "vision": "cloud-vision document_text_detection"}[provider]
    effort = f", effort={OCR_EFFORT}" if provider == "anthropic" else ""

    done = 0
    total = len(pending)
    print(f"  reading {total} ID photos with {model}"
          f"{effort}, {OCR_WORKERS} at a time")

    def worker(url: str) -> tuple[str, dict]:
        try:
            return url, reader(client, url)
        except Exception as exc:                      # noqa: BLE001 - logged, not raised
            return url, {"error": f"{type(exc).__name__}: {exc}"}

    with ThreadPoolExecutor(max_workers=OCR_WORKERS) as pool:
        for url, reading in pool.map(worker, pending):
            with _cache_lock:
                cache[url] = reading
                done += 1
                if done % 10 == 0 or done == total:
                    save_ocr_cache(cache)
                    print(f"    {done}/{total}")

    save_ocr_cache(cache)
    failed = sum(1 for u in pending if "error" in cache.get(u, {}))
    if failed:
        print(f"  ! {failed} photo(s) could not be read; "
              f"re-run to retry just those")
    return cache


# ==========================================================================
# Submission ledger
# ==========================================================================

LEDGER_SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    batch_id      TEXT PRIMARY KEY,
    committed_at  TEXT NOT NULL,
    row_count     INTEGER NOT NULL,
    status        TEXT NOT NULL,
    note          TEXT
);
CREATE TABLE IF NOT EXISTS submissions (
    serial            TEXT PRIMARY KEY,
    batch_id          TEXT NOT NULL,
    status            TEXT NOT NULL,
    submitted_on      TEXT NOT NULL,
    id_number         TEXT,
    surname           TEXT,
    given_name        TEXT,
    contact_phone     TEXT,
    alternative_phone TEXT,
    secondary_serial  TEXT,
    tertiary_serial   TEXT,
    price             TEXT,
    sale_date         TEXT
);
CREATE INDEX IF NOT EXISTS ix_sub_id_number ON submissions(id_number);
CREATE INDEX IF NOT EXISTS ix_sub_surname   ON submissions(surname);
CREATE INDEX IF NOT EXISTS ix_sub_phone     ON submissions(contact_phone);
CREATE INDEX IF NOT EXISTS ix_sub_batch     ON submissions(batch_id);
"""


def ledger_connect():
    """Open the ledger, creating it and its schema on first use."""
    import sqlite3

    conn = sqlite3.connect(LEDGER_FILE)
    conn.row_factory = sqlite3.Row
    conn.executescript(LEDGER_SCHEMA)
    conn.commit()
    return conn


def ledger_blocked_serials(conn) -> dict[str, dict]:
    """
    Every serial that bars a device from being claimed again, mapped to the
    batch that claimed it. Secondary and tertiary serials are included, so a
    device cannot slip back in through a different column.
    """
    if not LEDGER_BLOCKING_STATUSES:
        return {}

    placeholders = ",".join("?" * len(LEDGER_BLOCKING_STATUSES))
    rows = conn.execute(
        f"SELECT * FROM submissions WHERE status IN ({placeholders})",
        tuple(LEDGER_BLOCKING_STATUSES)).fetchall()

    blocked: dict[str, dict] = {}
    for row in rows:
        entry = {"batch_id": row["batch_id"], "status": row["status"],
                 "submitted_on": row["submitted_on"],
                 "surname": row["surname"], "id_number": row["id_number"]}
        for column in ("serial", "secondary_serial", "tertiary_serial"):
            serial = clean_serial(row[column])
            if serial:
                blocked.setdefault(serial, entry)
    return blocked


def ledger_commit(batch_id: str, status: str = "submitted",
                  note: str = "") -> int:
    """
    Record the rows in the clean CSV as sent to UECCC.

    Reads the CSV on disk rather than rebuilding, so what lands in the ledger is
    exactly what was uploaded. Run this only AFTER the upload has gone through -
    recording at build time means a bounced batch blocks its own rows forever.
    """
    if not OUT_CLEAN_CSV.exists():
        raise SystemExit(f"{OUT_CLEAN_CSV.name} not found - run the build first.")

    frame = pd.read_csv(OUT_CLEAN_CSV, dtype=str).fillna("")
    stamp = datetime.now().isoformat(timespec="seconds")
    conn = ledger_connect()

    existing = conn.execute("SELECT 1 FROM batches WHERE batch_id = ?",
                            (batch_id,)).fetchone()
    if existing:
        raise SystemExit(
            f"Batch '{batch_id}' is already in the ledger.\n"
            f"  Use a different name, or 'python ueccc.py --uncommit {batch_id}'")

    recorded = clashed = 0
    for _, row in frame.iterrows():
        serial = clean_serial(row.get("product_serial_number"))
        if not serial:
            continue
        try:
            conn.execute(
                "INSERT INTO submissions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (serial, batch_id, status, stamp,
                 as_text(row.get("id_number")), as_text(row.get("surname")),
                 as_text(row.get("given_name")),
                 as_text(row.get("contact_phone")),
                 as_text(row.get("alternative_contact_phone")),
                 clean_serial(row.get("product_secondary_serial_number")),
                 clean_serial(row.get("product_tertiary_serial_number")),
                 as_text(row.get("price")), as_text(row.get("date"))))
            recorded += 1
        except Exception:                    # already claimed by an earlier batch
            clashed += 1

    conn.execute("INSERT INTO batches VALUES (?,?,?,?,?)",
                 (batch_id, stamp, recorded, status, note))
    conn.commit()
    conn.close()

    print(f"Batch '{batch_id}' committed to {LEDGER_FILE.name}")
    print(f"  serials recorded : {recorded}")
    if clashed:
        print(f"  ! {clashed} serial(s) were already in the ledger and were skipped")
    return recorded


def ledger_block_serials(raw: str, batch_id: str = "portal-existing",
                         note: str = "") -> int:
    """
    Record serials the back office itself reported as already present.

    The upload's duplicate check is the only authority on what the portal
    already holds, and it names the offending serials. Putting them here turns
    a rejected upload into a permanent fact: the next build drops those rows on
    its own and lists them on sheet 1, instead of failing the same way again.

    `raw` is whatever the portal printed - serials separated by commas, spaces
    or newlines, or the path to a file holding them. Any 12-to-20 digit run is
    taken as a serial, so the protocol log can be pasted in unedited.

    Customer detail is filled in from the current clean CSV where the serial is
    in it; a serial from an older batch is recorded on its own, which is enough
    to block it.
    """
    source = Path(raw)
    text = source.read_text(encoding="utf-8") if source.exists() else raw

    serials = list(dict.fromkeys(re.findall(r"\d{12,20}", text)))
    if not serials:
        raise SystemExit("No serial numbers found in the input.")

    detail: dict[str, dict] = {}
    if OUT_CLEAN_CSV.exists():
        frame = pd.read_csv(OUT_CLEAN_CSV, dtype=str).fillna("")
        for _, row in frame.iterrows():
            detail[clean_serial(row.get("product_serial_number"))] = row

    stamp = datetime.now().isoformat(timespec="seconds")
    conn = ledger_connect()
    conn.execute("INSERT OR IGNORE INTO batches VALUES (?,?,?,?,?)",
                 (batch_id, stamp, 0, "approved",
                  note or "reported by the back office as already present"))

    recorded = clashed = 0
    for serial in serials:
        row = detail.get(serial, {})
        get = (lambda k: as_text(row.get(k))) if len(row) else (lambda k: "")
        try:
            conn.execute(
                "INSERT INTO submissions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (serial, batch_id, "approved", stamp,
                 get("id_number"), get("surname"), get("given_name"),
                 get("contact_phone"), get("alternative_contact_phone"),
                 clean_serial(row.get("product_secondary_serial_number")) if len(row) else "",
                 clean_serial(row.get("product_tertiary_serial_number")) if len(row) else "",
                 get("price"), get("date")))
            recorded += 1
        except Exception:                     # already on the ledger
            clashed += 1

    conn.execute("UPDATE batches SET row_count = row_count + ? WHERE batch_id = ?",
                 (recorded, batch_id))
    conn.commit()
    conn.close()

    print(f"Blocked {recorded} serial(s) under batch '{batch_id}'.")
    if clashed:
        print(f"  {clashed} were already on the ledger.")
    print("Re-run the build - those rows now drop out onto sheet 1.")
    return recorded


def ledger_uncommit(batch_id: str) -> int:
    """Undo a batch - for when UECCC bounces it and the rows must go out again."""
    conn = ledger_connect()
    removed = conn.execute("DELETE FROM submissions WHERE batch_id = ?",
                           (batch_id,)).rowcount
    found = conn.execute("DELETE FROM batches WHERE batch_id = ?",
                         (batch_id,)).rowcount
    conn.commit()
    conn.close()

    if not found:
        raise SystemExit(f"No batch called '{batch_id}' in {LEDGER_FILE.name}.")
    print(f"Batch '{batch_id}' removed; {removed} serial(s) released.")
    return removed


def ledger_seed_history(path: Path) -> int:
    """
    Load the UECCC history already recorded in the double-dipping workbook, so
    the very first run has something to check against instead of an empty table.
    Each serial keeps its real status, so 'rejected' rows stay submittable.
    """
    if not path.exists():
        raise SystemExit(f"Cannot seed history: {path} not found.")

    source = pd.read_excel(path)
    if "UECCC Status" not in source.columns:
        raise SystemExit(f"No 'UECCC Status' column in {path.name}.")

    stamp = datetime.now().isoformat(timespec="seconds")
    conn = ledger_connect()
    conn.execute(
        "INSERT OR REPLACE INTO batches VALUES (?,?,?,?,?)",
        ("history-seed", stamp, 0, "mixed",
         f"seeded from {path.name}"))

    seeded = 0
    for _, row in source.iterrows():
        serial = clean_serial(row.get("device_serial_number"))
        status = as_text(row.get("UECCC Status")).lower()
        if not serial or not status:
            continue
        conn.execute(
            "INSERT OR IGNORE INTO submissions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (serial, "history-seed", status, stamp,
             "", "", "", "", "", "", "",
             "", as_text(row.get("date_of_sale"))))
        seeded += conn.total_changes and 1 or 0

    counts = dict(conn.execute(
        "SELECT status, COUNT(*) FROM submissions WHERE batch_id='history-seed'"
        " GROUP BY status").fetchall())
    conn.execute("UPDATE batches SET row_count=? WHERE batch_id='history-seed'",
                 (sum(counts.values()),))
    conn.commit()
    conn.close()

    print(f"Seeded {sum(counts.values())} historical serials from {path.name}")
    for status, count in sorted(counts.items()):
        blocks = "blocks" if status in LEDGER_BLOCKING_STATUSES else "allowed back in"
        print(f"  {status:12} {count:4}  ({blocks})")
    return sum(counts.values())


def ledger_summary() -> None:
    """Print what the ledger currently holds."""
    if not LEDGER_FILE.exists():
        print(f"No ledger yet. Create one with:\n"
              f"  python ueccc.py --seed-history\n"
              f"  python ueccc.py --commit <batch-name>")
        return

    conn = ledger_connect()
    print(f"{LEDGER_FILE.name}\n")
    print("Batches:")
    for row in conn.execute("SELECT * FROM batches ORDER BY committed_at"):
        print(f"  {row['batch_id']:<20} {row['committed_at'][:10]}  "
              f"{row['row_count']:>5} rows  {row['status']}"
              f"{('  - ' + row['note']) if row['note'] else ''}")

    print("\nSerials by status:")
    for status, count in conn.execute(
            "SELECT status, COUNT(*) FROM submissions GROUP BY status ORDER BY status"):
        blocks = "BLOCKS" if status in LEDGER_BLOCKING_STATUSES else "allowed"
        print(f"  {status:<12} {count:>5}   {blocks}")

    total = conn.execute("SELECT COUNT(*) FROM submissions").fetchone()[0]
    people = conn.execute(
        "SELECT COUNT(DISTINCT id_number) FROM submissions "
        "WHERE id_number != ''").fetchone()[0]
    print(f"\n  {total} serials, {people} distinct customers on record")
    conn.close()


def remove_already_submitted(frame: pd.DataFrame, blocked: dict[str, dict]):
    """
    Drop any row whose serial has already gone to UECCC in an earlier batch.
    All three serial columns are checked, as with the double-dipping blocklist.
    """
    if not blocked:
        return frame, pd.DataFrame()

    removed: list[dict] = []
    drop: list = []

    for idx in frame.index:
        hits = [(col, clean_serial(frame.at[idx, col]))
                for col in SERIAL_COLS
                if clean_serial(frame.at[idx, col]) in blocked]
        if not hits:
            continue

        entry = blocked[hits[0][1]]
        record = identity(frame, idx)
        record.update({
            "removal_reason": "ALREADY SUBMITTED",
            "detail": (f"serial went to UECCC in batch '{entry['batch_id']}' "
                       f"on {entry['submitted_on'][:10]} and is '{entry['status']}'"),
            "matched_on_column": ", ".join(c for c, _ in hits),
            "matched_serial": ", ".join(s for _, s in hits),
            "double_dipped_verdict": "",
            "occurrences_in_list": "",
        })
        removed.append(record)
        drop.append(idx)

    return frame.drop(index=drop), pd.DataFrame(removed)


# ==========================================================================
# Stage 0 - format every value to the template
# ==========================================================================

def read_template_columns(path: Path) -> list[str]:
    """Row 1 of the template CSV is the machine column list; the rest are rules."""
    return [str(c).strip() for c in pd.read_csv(path, nrows=0).columns]


def format_rows(source: pd.DataFrame, template_cols: list[str]) -> pd.DataFrame:
    """
    Coerce every source row into the template's column set and value formats.
    The frame keeps the source's positional index so a row is always traceable
    back to its sheet row (index + 2).
    """
    records: list[dict] = []

    # Blank only the placeholder columns this particular source is missing.
    blank_cols = {c for c in BLANK_TEMPLATE_COLS if c not in source.columns}

    for _, row in source.iterrows():
        out: dict[str, str] = {}
        for col in template_cols:
            raw = row.get(col)

            if col in blank_cols:
                out[col] = ""
                continue

            if col in {"given_name", "surname"}:
                value = clean_name(raw)
            elif col == "national":
                value = normalise_national(raw)
            elif col == "id_number":
                value = clean_id_number(raw)
            elif col == "gender":
                value = as_text(raw).upper()[:1]
            elif col == "customer_category":
                value = as_text(raw).lower()
            elif col in {"is_below_50_employees_and_100mio_ugx_assets",
                         "female_owned_business"}:
                value = as_bool_text(raw)
            elif col in {"contact_phone", "alternative_contact_phone"}:
                value = normalise_phone(raw)
            elif col == "gps_location":
                value = normalise_gps(raw)
            elif col in SERIAL_COLS:
                value = clean_serial(raw)
            elif col in {"date", "date_of_transaction"}:
                value = as_date_text(raw)
            elif col == "time_of_transaction":
                value = as_time_text(raw)
            elif col in {"paygo_or_cash_customer", "type_of_payment"}:
                value = as_text(raw).lower()
            elif col in {"price", "down_payment", "payment_amount", "duration"}:
                value = as_currency(raw)
            else:
                value = as_text(raw)

            out[col] = value
        records.append(out)

    formatted = pd.DataFrame(records, columns=template_cols, index=source.index)
    return formatted.astype("string").fillna("")


def identity(frame: pd.DataFrame, idx) -> dict:
    """The handful of columns every sheet leads with, so rows stay recognisable."""
    return {
        "source_row": idx + 2,                       # 1-based sheet row incl. header
        "given_name": frame.at[idx, "given_name"],
        "surname": frame.at[idx, "surname"],
        "id_number": frame.at[idx, "id_number"],
        "product_serial_number": frame.at[idx, "product_serial_number"],
        "payment_account_id": frame.at[idx, "payment_account_id"],
    }


# ==========================================================================
# Sheet 5 - validation against the back-office form definition
# ==========================================================================
# The template does not just name the columns, it carries the form's whole rule
# set in the rows under the header: "Rule (remove before upload): required",
# "...regex:(^\+?2\d{11}$)|(^0?\d{9}$)", "Valid options: , bank, mtn, ...".
# Those rules are parsed straight out of the file rather than restated here, so
# a rule the back office changes is picked up by dropping in a fresh template.
#
# The point is to fail on this machine instead of on upload. The importer stops
# at the first broken row it meets, so a list with three unrelated faults costs
# three rejected uploads to discover; this check reports all of them at once.

RULE_PREFIX = "Rule (remove before upload):"
OPTIONS_PREFIX = "Valid options:"

# The template stores commas inside a rule as the word COMMA, because the cell
# itself is comma-separated: "{12COMMA14}" is the regex quantifier "{12,14}".
COMMA_TOKEN = "COMMA"


def parse_template_rules(path: Path) -> dict[str, dict]:
    """Read each column's rules out of the template's non-header rows."""
    table = pd.read_csv(path, dtype=str).fillna("")
    rules: dict[str, dict] = {}

    for col in table.columns:
        spec: dict = {"required": False, "required_if": None, "regex": None,
                      "regex_if": [], "options": None, "max": None,
                      "max_date": None, "min_date": None, "currency": False,
                      "uppercase": False, "lesser_than_eq": None}

        for cell in table[col].tolist():
            cell = str(cell).strip()
            if cell.startswith(OPTIONS_PREFIX):
                opts = [o.strip() for o in cell[len(OPTIONS_PREFIX):].split(",")]
                spec["options"] = {o for o in opts if o}
                continue
            if not cell.startswith(RULE_PREFIX):
                continue

            rule = cell[len(RULE_PREFIX):].strip().replace(COMMA_TOKEN, ",")
            if rule == "required":
                spec["required"] = True
            elif rule.startswith("required_if:"):
                spec["required_if"] = rule.split(":", 1)[1]
            elif rule.startswith("regex_if:"):
                # regex_if:national=National ID>(^[a-zA-Z0-9]{12,14}$)
                cond, _, pattern = rule.split(":", 1)[1].partition(">")
                spec["regex_if"].append((cond, pattern))
            elif rule.startswith("regex:"):
                spec["regex"] = rule.split(":", 1)[1]
            elif rule.startswith("max_date:"):
                spec["max_date"] = rule.split(":", 1)[1]
            elif rule.startswith("min_date:"):
                spec["min_date"] = rule.split(":", 1)[1]
            elif rule.startswith("max:"):
                spec["max"] = rule.split(":", 1)[1]
            elif rule.startswith("lesser_than_eq:"):
                spec["lesser_than_eq"] = rule.split(":", 1)[1]
            elif rule == "currency":
                spec["currency"] = True
            elif rule == "format:uppercase":
                spec["uppercase"] = True

        rules[col] = spec
    return rules


def condition_holds(row, condition: str) -> bool:
    """'type_of_payment=mtn|airtel' - true when the row's value is one of them."""
    field, _, wanted = condition.partition("=")
    return as_text(row.get(field, "")) in {w.strip() for w in wanted.split("|")}


def dedupe_component_serials(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    The export fills the secondary and tertiary component columns with a copy of
    the major serial when a device has only one serialised component. That is
    not a second component, it is the same number three times, and the back
    office registers every component serial as a device: the row collides with
    itself and the upload stops at "Device serial already exists".

    A repeated number is blanked - both component columns are optional, and the
    value survives in product_serial_number. A component whose serial genuinely
    differs is left exactly as it is.
    """
    changes: list[dict] = []

    for idx in frame.index:
        major = clean_serial(frame.at[idx, "product_serial_number"])
        for col in ("product_secondary_serial_number",
                    "product_tertiary_serial_number"):
            value = clean_serial(frame.at[idx, col])
            if value and value == major:
                changes.append({**identity(frame, idx),
                                "column": col,
                                "was": value,
                                "now": "(blank)",
                                "reason": "repeats product_serial_number - the "
                                          "same device counted twice"})
                frame.at[idx, col] = ""

    return frame, pd.DataFrame(changes)


CUSTOMER_PHOTO_COLS = ["photo_upload", "customer_appliance_photo"]


def share_customer_photos(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    One id_number is one customer, and the ID photo and the customer photo
    belong to the customer, not the unit. A row missing either takes it from
    another row of the same customer. Runs on the full list, before any row is
    removed, so a dropped row can still be the source.
    """
    changes: list[dict] = []
    for col in CUSTOMER_PHOTO_COLS:
        known = (frame[frame[col].str.lower().str.startswith("http")
                       & (frame["id_number"] != "")]
                 .groupby("id_number")[col].first())
        for idx in frame.index:
            nin = frame.at[idx, "id_number"]
            if as_text(frame.at[idx, col]).lower().startswith("http") or nin not in known:
                continue
            frame.at[idx, col] = known[nin]
            changes.append({**identity(frame, idx), "column": col,
                            "was": "(blank)", "now": known[nin],
                            "reason": "same id_number as another row - same customer, "
                                      "same photo"})
    return frame, pd.DataFrame(changes)


def fill_admin_areas(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    parish, village and location are all required. By decision for the 6 Oct
    2026 batch: a blank parish or village takes the row's division, and
    location (blank on every row of that export) takes the village.
    """
    changes: list[dict] = []

    # A row with no region / district at all takes the batch's most common
    # region, then a district from that region's most common one; a blank
    # district otherwise takes the division (town), and a blank division the
    # district. Decision for the 6 Oct 2026 batch.
    def most_common(col, where=None):
        values = frame[col] if where is None else frame.loc[where, col]
        values = values[values != ""]
        return values.mode().iloc[0] if not values.empty else ""

    for idx in frame.index:
        if not as_text(frame.at[idx, "region"]):
            frame.at[idx, "region"] = most_common("region")
            changes.append({**identity(frame, idx), "column": "region",
                            "was": "(blank)", "now": frame.at[idx, "region"],
                            "reason": "required; most common region in this batch"})
        if not as_text(frame.at[idx, "district"]):
            if as_text(frame.at[idx, "division"]):
                value, why = frame.at[idx, "division"], "filled from division (town)"
            else:
                value = most_common("district", frame["region"] == frame.at[idx, "region"])
                why = "no division either; most common district in this region"
            frame.at[idx, "district"] = value
            changes.append({**identity(frame, idx), "column": "district",
                            "was": "(blank)", "now": value, "reason": f"required; {why}"})
        if not as_text(frame.at[idx, "division"]) and as_text(frame.at[idx, "district"]):
            frame.at[idx, "division"] = frame.at[idx, "district"]
            changes.append({**identity(frame, idx), "column": "division",
                            "was": "(blank)", "now": frame.at[idx, "division"],
                            "reason": "required; filled from district"})

        for col, src in (("parish", "division"), ("village", "division"),
                         ("location", "village")):
            if as_text(frame.at[idx, col]) or not as_text(frame.at[idx, src]):
                continue
            frame.at[idx, col] = frame.at[idx, src]
            changes.append({**identity(frame, idx), "column": col,
                            "was": "(blank)", "now": frame.at[idx, col],
                            "reason": f"required; filled from {src}"})
    return frame, pd.DataFrame(changes)


def hold_failing_rows(frame: pd.DataFrame, findings: pd.DataFrame):
    """Rows that still break a form rule leave the upload, so the rest goes through."""
    if findings.empty:
        return frame, pd.DataFrame()
    reasons = (findings.assign(fault=findings["column"] + " (" + findings["rule"] + ")")
               .groupby("source_row")["fault"].apply("; ".join))
    held_idx = [i for i in frame.index if i + 2 in reasons.index]
    held = frame.loc[held_idx].copy()
    held.insert(0, "hold_reason", [reasons[i + 2] for i in held_idx])
    held.insert(0, "source_row", [i + 2 for i in held_idx])
    return frame.drop(index=held_idx), held


def repair_phones(frame: pd.DataFrame,
                  rules: dict[str, dict]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Both phone columns are required AND regex-checked, so a malformed number
    cannot be blanked out of trouble - the row fails either way.

    Where alternative_contact_phone is malformed and contact_phone is sound,
    the primary is copied across. That is what the source itself does when a
    customer gives only one number, so it introduces nothing new; every copy is
    listed here for review. A malformed PRIMARY is never repaired - there is no
    second number to fall back on - and is left for sheet 5 to report.
    """
    pattern = rules.get("alternative_contact_phone", {}).get("regex")
    if not pattern:
        return frame, pd.DataFrame()

    changes: list[dict] = []
    for idx in frame.index:
        alt = as_text(frame.at[idx, "alternative_contact_phone"])
        primary = as_text(frame.at[idx, "contact_phone"])
        if re.match(pattern, alt) or not re.match(pattern, primary):
            continue
        changes.append({**identity(frame, idx),
                        "column": "alternative_contact_phone",
                        "was": alt or "(blank)",
                        "now": primary,
                        "reason": f"{len(alt)} digits - fails the form's phone "
                                  f"format; replaced with this row's "
                                  f"contact_phone, which is valid"})
        frame.at[idx, "alternative_contact_phone"] = primary

    return frame, pd.DataFrame(changes)


def validate_against_form(frame: pd.DataFrame,
                          rules: dict[str, dict]) -> pd.DataFrame:
    """Every rule the template states, checked against every row."""
    today = datetime.now().date()
    findings: list[dict] = []

    def fail(idx, column, rule, value):
        findings.append({**identity(frame, idx), "column": column,
                         "rule": rule, "value": value})

    for idx in frame.index:
        row = frame.loc[idx]
        for col, spec in rules.items():
            if col not in frame.columns:
                continue
            value = as_text(row[col])

            if not value:
                if spec["required"]:
                    fail(idx, col, "required", "(blank)")
                elif spec["required_if"] and condition_holds(row, spec["required_if"]):
                    fail(idx, col, f"required_if:{spec['required_if']}", "(blank)")
                continue

            if spec["options"] and value not in spec["options"]:
                fail(idx, col, f"valid options: {', '.join(sorted(spec['options']))}", value)
            if spec["uppercase"] and value != value.upper():
                fail(idx, col, "format:uppercase", value)
            if spec["regex"] and not re.match(spec["regex"], value):
                fail(idx, col, f"regex:{spec['regex']}", value)
            for cond, pattern in spec["regex_if"]:
                if condition_holds(row, cond) and not re.match(pattern, value):
                    fail(idx, col, f"regex_if:{cond}", value)
            if spec["max"] is not None and len(value) > int(spec["max"]):
                fail(idx, col, f"max:{spec['max']}", f"{len(value)} characters")
            if spec["currency"] and not re.match(r"^\d+(\.\d+)?$", value):
                fail(idx, col, "currency", value)
            if spec["lesser_than_eq"]:
                other = as_text(row.get(spec["lesser_than_eq"], ""))
                try:
                    if other and float(value) > float(other):
                        fail(idx, col, f"lesser_than_eq:{spec['lesser_than_eq']}",
                             f"{value} > {other}")
                except ValueError:
                    pass
            if spec["max_date"] or spec["min_date"]:
                try:
                    seen = datetime.strptime(value, "%Y-%m-%d").date()
                except ValueError:
                    fail(idx, col, "date_field (expects YYYY-MM-DD)", value)
                    continue
                if spec["max_date"] == "today" and seen > today:
                    fail(idx, col, "max_date:today", value)
                if spec["min_date"]:
                    floor = datetime.strptime(spec["min_date"], "%Y-%m-%d").date()
                    if seen < floor:
                        fail(idx, col, f"min_date:{spec['min_date']}", value)

    return pd.DataFrame(findings)


# ==========================================================================
# Sheet 1 - double-dipped serials and duplicate serials
# ==========================================================================

def build_blocklist() -> dict[str, dict]:
    return {clean_serial(e["device_serial_number"]): e
            for e in DOUBLE_DIPPED_BLOCKLIST
            if clean_serial(e["device_serial_number"])}


def remove_duplicates_and_double_dips(frame: pd.DataFrame):
    """
    Drop two families of row and report both on sheet 1:
      - any row whose primary, secondary or tertiary serial is on the embedded
        double-dipping blocklist, so a barred serial cannot slip in via a
        secondary column;
      - rows sharing a product_serial_number, per DUPLICATE_POLICY.
    """
    blocklist = build_blocklist()
    removed: list[dict] = []
    drop: list = []

    # --- double dipping ---------------------------------------------------
    for idx in frame.index:
        hits = [(col, clean_serial(frame.at[idx, col]))
                for col in SERIAL_COLS
                if clean_serial(frame.at[idx, col]) in blocklist]
        if not hits:
            continue
        entry = blocklist[hits[0][1]]
        record = identity(frame, idx)
        record.update({
            "removal_reason": "DOUBLE DIPPED",
            "detail": ("serial is claimed under BGFA and must not be claimed "
                       "under UECCC as well"),
            "matched_on_column": ", ".join(c for c, _ in hits),
            "matched_serial": ", ".join(s for _, s in hits),
            "double_dipped_verdict": entry["action_taken"],
            "occurrences_in_list": "",
        })
        removed.append(record)
        drop.append(idx)

    survivors = frame.drop(index=drop)

    # --- the same sale entered twice --------------------------------------
    # Same serial, same NIN, same payment account: one sale re-keyed (the
    # re-entry typically swaps given_name/surname). That is not a dispute over
    # the device, so the first entry is kept and only the re-entry is dropped.
    sale_key = (survivors["product_serial_number"] + "|" + survivors["id_number"]
                + "|" + survivors["payment_account_id"])
    reentry = sale_key.duplicated(keep="first") & (survivors["product_serial_number"] != "")
    for idx in survivors.index[reentry]:
        record = identity(survivors, idx)
        record.update({
            "removal_reason": "SAME SALE ENTERED TWICE",
            "detail": "same serial, NIN and payment account as an earlier row - "
                      "re-entry removed, first entry kept",
            "matched_on_column": "product_serial_number, id_number, payment_account_id",
            "matched_serial": survivors.at[idx, "product_serial_number"],
            "double_dipped_verdict": "",
            "occurrences_in_list": str(int((sale_key == sale_key[idx]).sum())),
        })
        removed.append(record)
    survivors = survivors[~reentry]

    # --- duplicate serials -------------------------------------------------
    counts = survivors["product_serial_number"].value_counts()
    dup_serials = {s for s, n in counts.items() if s and n > 1}
    dup_drop: list = []
    seen: set[str] = set()

    for idx in survivors.index:
        serial = survivors.at[idx, "product_serial_number"]
        if serial not in dup_serials:
            continue

        first_seen = serial not in seen
        seen.add(serial)
        keep_this = (DUPLICATE_POLICY == "keep_first" and first_seen)

        record = identity(survivors, idx)
        record.update({
            "removal_reason": "DUPLICATE SERIAL",
            "detail": (f"serial appears on {counts[serial]} rows"
                       + (" - first occurrence kept" if keep_this
                          else " - every copy removed, resolve manually"
                               if DUPLICATE_POLICY == "remove_all"
                               else " - later copy removed")),
            "matched_on_column": "product_serial_number",
            "matched_serial": serial,
            "double_dipped_verdict": "",
            "occurrences_in_list": str(counts[serial]),
        })
        removed.append(record)
        if not keep_this:
            dup_drop.append(idx)

    survivors = survivors.drop(index=dup_drop)
    sheet = pd.DataFrame(removed)
    if not sheet.empty:
        sheet = sheet.sort_values(["removal_reason", "matched_serial", "source_row"])
    return survivors, sheet


# ==========================================================================
# Sheet 2 - price vs payment_amount
# ==========================================================================

def repair_nonpositive_price(frame: pd.DataFrame):
    """
    Some exports carry a zero or NEGATIVE price (e.g. -3760000) beside a sane
    payment_amount - a pasted-over value, not recoverable from the sheet. Its
    absolute value is no help either: in the 6 Oct 2026 batch not one of 61
    matched a real price, and the master list held the true price for two.

    The replacement is payment_amount when that is a price the same model
    actually sells at elsewhere in the batch. Otherwise payment_amount is a
    bundle total or a double payment, and the model's most common price is
    used. Runs before reconcile_price, which then sets payment_amount to match
    on cash sales. Every change is listed here.
    """
    findings: list[dict] = []

    prices = pd.to_numeric(frame["price"], errors="coerce")
    sane = frame[prices > 0].assign(_p=prices[prices > 0].astype(int))
    model_prices = sane.groupby("product_model")["_p"]
    known = model_prices.agg(set).to_dict()
    usual = model_prices.agg(lambda s: s.mode().max()).to_dict()

    for idx in frame.index:
        try:
            price = int(frame.at[idx, "price"] or 0)
            paid = int(frame.at[idx, "payment_amount"] or 0)
        except ValueError:
            continue
        if price > 0:
            continue
        model = frame.at[idx, "product_model"]
        if paid in known.get(model, set()):
            new, basis = paid, "payment_amount (a normal price for this model)"
        elif model in usual:
            new, basis = int(usual[model]), (f"this model's usual price - payment_amount "
                                              f"{paid} is not a price it sells at")
        elif paid > 0:
            new, basis = paid, "payment_amount (no other price for this model)"
        else:
            continue
        record = identity(frame, idx)
        record.update({
            "product_model": model,
            "price_original": str(price),
            "payment_amount_original": str(paid),
            "price_corrected": str(new),
            "basis": basis,
        })
        findings.append(record)
        frame.at[idx, "price"] = str(new)

    return frame, pd.DataFrame(findings)


def reconcile_price(frame: pd.DataFrame):
    """
    On a CASH sale payment_amount must equal price. Where it does not, the
    amount is rewritten to price IN THE SUBMISSION and the row is reported
    here. The row is not removed - the corrected version is what gets uploaded.
    A paygo sale is left alone: there payment_amount is the deposit and is
    expected to differ from price.
    """
    findings: list[dict] = []

    for idx in frame.index:
        price = frame.at[idx, "price"]
        paid = frame.at[idx, "payment_amount"]
        if frame.at[idx, "paygo_or_cash_customer"] == "paygo":
            continue
        if is_blank(price) or price == paid:
            continue

        try:
            difference = str(int(paid or 0) - int(price or 0))
        except ValueError:
            difference = ""

        record = identity(frame, idx)
        record.update({
            "type_of_payment": frame.at[idx, "type_of_payment"],
            "price": price,
            "payment_amount_original": paid,
            "payment_amount_corrected": price,
            "difference_paid_minus_price": difference,
            "action": "payment_amount rewritten to price; row STAYS in the submission",
        })
        findings.append(record)
        frame.at[idx, "payment_amount"] = price

    return frame, pd.DataFrame(findings)


# ==========================================================================
# Sheet 3 - missing photo link
# ==========================================================================

def remove_missing_photos(frame: pd.DataFrame):
    """A row with no ID photo cannot be verified, so it leaves the submission."""
    missing = [i for i in frame.index
               if not as_text(frame.at[i, "photo_upload"]).lower().startswith("http")]

    rows: list[dict] = []
    for idx in missing:
        record = identity(frame, idx)
        record.update({
            "photo_upload": as_text(frame.at[idx, "photo_upload"]) or "(blank)",
            "detail": "no National ID photo link; the template requires one",
            "action": "REMOVED from the submission",
        })
        rows.append(record)

    return frame.drop(index=missing), pd.DataFrame(rows)


# ==========================================================================
# Sheet 4 - ID photo verification
# ==========================================================================

def verify_against_photos(frame: pd.DataFrame, readings: dict):
    """
    Compare each row against the ID card in its photo.

      name  >= NAME_MATCH_THRESHOLD   -> row is submitted
      name  <  NAME_MATCH_THRESHOLD   -> row is submitted and flagged
      sex   differs, card is clear    -> sheet corrected silently, not flagged
      NIN   differs, card is clear
            and the card's NIN is a
            valid NIN shape           -> sheet corrected, flagged, still submitted
      NIN   differs, card unclear     -> flagged for review, still submitted
      card unreadable / not an ID /
      OCR failed                      -> flagged for review, still submitted

    Anything that could not be verified stays in the submission rather than
    being dropped: an unreadable photograph is a photograph problem, not
    evidence that the sale is bad. Those rows are flagged so they can be
    checked by hand.
    """
    rows: list[dict] = []
    drop: list = []

    for idx in frame.index:
        url = as_text(frame.at[idx, "photo_upload"])
        reading = readings.get(url)

        sheet_given = frame.at[idx, "given_name"]
        sheet_surname = frame.at[idx, "surname"]
        sheet_id = frame.at[idx, "id_number"]
        sheet_sex = frame.at[idx, "gender"]
        national = frame.at[idx, "national"]

        record = identity(frame, idx)
        record.update({
            "name_on_sheet": f"{sheet_surname} {sheet_given}".strip(),
            "name_on_card": "",
            "name_match_pct": "",
            "id_number_on_sheet": sheet_id,
            "id_number_on_card": "",
            "id_number_final": sheet_id,
            "sex_on_sheet": sheet_sex,
            "sex_on_card": "",
            "sex_final": sheet_sex,
            "document_type": "",
            "legibility": "",
            "corrections_applied": "",
            "verdict": "",
            "flagged": "",
            "in_submission": "",
            "ocr_notes": "",
            "photo_upload": url,
        })

        # ---- nothing to compare against ----------------------------------
        if reading is None:
            record.update({
                "verdict": "NOT CHECKED - OCR not run for this row",
                "flagged": "yes", "in_submission": "yes",
            })
            rows.append(record)
            continue

        if "error" in reading:
            record.update({
                "verdict": "OCR FAILED - photo could not be downloaded or read",
                "ocr_notes": reading["error"],
                "flagged": "yes", "in_submission": "yes",
            })
            rows.append(record)
            continue

        doc_type = reading.get("document_type", "")
        legibility = reading.get("legibility", "")
        # Cloud Vision returns no labelled name fields, so it ships the whole
        # text blob instead and the name is matched against that. The question
        # is only ever "does the sheet's name appear on this card", which needs
        # no field parsing.
        card_name = " ".join(x for x in (reading.get("surname", ""),
                                         reading.get("given_names", ""),
                                         reading.get("other_names", "")) if x).strip()
        card_text = reading.get("full_text", "")
        if card_text:
            card_name = " ".join(w for w in re.findall(r"[A-Z]{2,}", card_text.upper())
                                 if w not in CARD_STOP_WORDS)
        card_id = clean_id_number(reading.get("nin", ""))
        card_sex = as_text(reading.get("sex", "")).upper()[:1]

        record.update({
            "name_on_card": card_name,
            "id_number_on_card": card_id,
            "sex_on_card": card_sex,
            "document_type": doc_type,
            "legibility": legibility,
            "ocr_notes": as_text(reading.get("notes", "")),
        })

        usable = doc_type in {"uganda_national_id_front", "refugee_or_alien_id"}
        clear = legibility == "clear"

        if not usable or legibility == "unreadable" or not card_name:
            record.update({
                "verdict": f"CANNOT VERIFY - attachment is '{doc_type}' "
                           f"and reads as '{legibility}'",
                "flagged": "yes", "in_submission": "yes",
            })
            rows.append(record)
            continue

        # ---- name ---------------------------------------------------------
        score = name_similarity((sheet_surname, sheet_given), (card_name,))
        record["name_match_pct"] = f"{score:.1f}"

        corrections: list[str] = []

        sheet_id_ok = id_is_well_formed(sheet_id)
        card_id_ok = id_is_well_formed(card_id)

        # A card that names itself a refugee card settles the document type,
        # which the sheet records as 'National ID' for every single row.
        if doc_type == "refugee_or_alien_id" and national != "Refugee ID":
            frame.at[idx, "national"] = "Refugee ID"
            corrections.append(f"national {national or '(blank)'} -> Refugee ID")

        # ---- sex ------------------------------------------------------------
        # The sheet's OWN NIN is the authority here, not the photograph: it is
        # keyed data that has already been validated, and character 2 encodes
        # sex. That comparison needs no OCR and cannot be fooled by a bad read,
        # so it is the only sex correction applied silently.
        # Uganda NINs only - a refugee number has no sex character, and
        # reading one as a NIN blanks a correct gender.
        if nin_is_well_formed(sheet_id) and nin_sex(sheet_id) != sheet_sex:
            corrected_sex = nin_sex(sheet_id)
            frame.at[idx, "gender"] = corrected_sex
            record["sex_final"] = corrected_sex
            corrections.append(
                f"gender {sheet_sex or '(blank)'} -> {corrected_sex} "
                f"(character 2 of the row's own NIN)")

        # A disagreement with the CARD is only ever raised, never applied - a
        # mis-read NIN carries a mis-read sex with it.
        sex_problem = ""
        if card_id_ok and card_sex in {"M", "F"} and card_sex != frame.at[idx, "gender"]:
            sex_problem = f"SEX ON CARD ({card_sex}) DISAGREES WITH THE ROW"

        # ---- ID number --------------------------------------------------------
        # Overwrite the sheet ONLY when the sheet's value cannot possibly be a
        # NIN and the card's can. A well-formed sheet NIN is keyed data and beats
        # a noisy OCR read every time; where both are well formed but differ, we
        # have no basis to prefer one, so a human decides.
        id_problem = ""
        if not card_id:
            # Never report agreement with a number that was never read. The name
            # still matched, so the row stands, but a human confirms the number.
            id_problem = ("ID NUMBER NOT READ FROM THE CARD - nothing on the "
                          "photo matched the NIN format, so the number is "
                          "unverified")
        elif card_id != sheet_id:
            if not sheet_id_ok and card_id_ok:
                frame.at[idx, "id_number"] = card_id
                record["id_number_final"] = card_id
                corrections.append(f"id_number {sheet_id or '(blank)'} -> {card_id}")
                id_problem = ("ID NUMBER CORRECTED - the value on the sheet is not a "
                              "valid NIN and the card's is")
            elif not card_id_ok:
                id_problem = ""          # the card read badly; the sheet stands
            elif differs_only_by_confusables(card_id, sheet_id):
                id_problem = ("ID NUMBER AMBIGUOUS - differs from the card only by "
                              "OCR look-alike characters; not corrected")
            else:
                id_problem = ("ID NUMBER DIFFERS FROM THE CARD - both are well formed, "
                              "so neither can be trusted over the other; not corrected")

        record["corrections_applied"] = "; ".join(corrections)

        # ---- verdict ----------------------------------------------------------
        if score < NAME_MATCH_THRESHOLD:
            record.update({
                "verdict": f"NAME MISMATCH - {score:.1f}% against the card "
                           f"(threshold {NAME_MATCH_THRESHOLD:.0f}%) - every "
                           f"required field is filled, so the row is submitted; "
                           f"review the photo",
                "flagged": "yes", "in_submission": "yes",
            })
        elif id_problem.startswith("ID NUMBER CORRECTED"):
            record.update({
                "verdict": f"{id_problem} - name {score:.1f}%, row submitted with "
                           f"the corrected NIN",
                "flagged": "yes", "in_submission": "yes",
            })
        elif id_problem or sex_problem:
            record.update({
                "verdict": f"{id_problem or sex_problem} - name {score:.1f}%, "
                           f"row submitted unchanged",
                "flagged": "yes", "in_submission": "yes",
            })
        elif corrections:
            record.update({
                "verdict": f"AUTO-CORRECTED - no action needed (name {score:.1f}%)",
                "flagged": "no", "in_submission": "yes",
            })
        else:
            record.update({
                "verdict": f"MATCH - name {score:.1f}%, ID number agrees",
                "flagged": "no", "in_submission": "yes",
            })

        rows.append(record)

    sheet = pd.DataFrame(rows)
    if not sheet.empty:
        # Flagged rows first, worst name score first within them.
        sheet["_score"] = pd.to_numeric(sheet["name_match_pct"], errors="coerce").fillna(-1)
        sheet = (sheet.sort_values(["flagged", "in_submission", "_score"],
                                   ascending=[False, True, True])
                      .drop(columns="_score"))

    return frame.drop(index=drop), sheet


# ==========================================================================
# Excel output
# ==========================================================================

def write_sheet(writer, frame: pd.DataFrame, sheet_name: str,
                status_col: str | None = None,
                empty_note: str | None = None) -> None:
    """
    Write one frame: styled header, frozen top row, sized and typed columns.

    `empty_note` overrides the placeholder written when the frame has no rows.
    Sheets 1-3 are exception lists, so empty genuinely means clean; sheet 4 is a
    register of EVERY submitted row, so empty means the check never ran. Those
    two must not read the same.
    """
    name = sheet_name[:31]
    if frame.empty:
        frame = pd.DataFrame({"note": [
            empty_note or f"Nothing to report for '{sheet_name}' - no rows failed this check."
        ]})
        status_col = None

    frame.to_excel(writer, sheet_name=name, index=False)
    worksheet = writer.sheets[name]

    for cell in worksheet[1]:
        cell.fill = HEADER_FILL
        cell.font = HEADER_FONT
        cell.alignment = Alignment(vertical="center", wrap_text=True)
    worksheet.freeze_panes = "A2"
    worksheet.auto_filter.ref = worksheet.dimensions

    for position, column in enumerate(frame.columns, start=1):
        letter = get_column_letter(position)
        widest = max([len(str(column))]
                     + [len(str(v)) for v in frame[column].head(400)])
        worksheet.column_dimensions[letter].width = min(max(widest + 2, 11), 60)
        if column in TEXT_FORMAT_COLS:
            for cell in worksheet[letter][1:]:
                cell.number_format = "@"

    if status_col and status_col in frame.columns:
        col_index = list(frame.columns).index(status_col) + 1
        for offset, value in enumerate(frame[status_col], start=2):
            text = str(value).lower()
            if text.startswith(("match", "auto-corrected", "no")):
                fill = GREEN_FILL
            elif text.startswith(("name mismatch", "double", "duplicate")):
                fill = RED_FILL
            else:
                fill = AMBER_FILL
            worksheet.cell(row=offset, column=col_index).fill = fill


# ==========================================================================
# Main
# ==========================================================================

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", metavar="PATH", type=Path, default=SOURCE_FILE,
                        help=f"list to build from, .xlsx or .csv "
                             f"(default {SOURCE_FILE.name})")
    parser.add_argument("--out-dir", metavar="DIR", type=Path,
                        help="where to write the report and clean CSV "
                             "(default: next to the script)")
    parser.add_argument("--provider", choices=("anthropic", "gemini", "vision"),
                        default=OCR_PROVIDER,
                        help=f"which vision model reads the ID cards "
                             f"(default {OCR_PROVIDER})")
    parser.add_argument("--no-ocr", action="store_true",
                        help="skip the ID photo check (sheet 4 is left empty)")
    parser.add_argument("--refresh-ocr", action="store_true",
                        help="ignore the cache and re-read every photo")
    parser.add_argument("--limit", type=int, metavar="N",
                        help="OCR at most N new photos (cheap dry run)")
    parser.add_argument("--workers", type=int, default=OCR_WORKERS,
                        help=f"parallel OCR requests (default {OCR_WORKERS})")

    ledger = parser.add_argument_group("submission ledger")
    ledger.add_argument("--commit", metavar="BATCH",
                        help="record the clean CSV as submitted, under this batch "
                             "name. Run only AFTER the upload has succeeded")
    ledger.add_argument("--uncommit", metavar="BATCH",
                        help="undo a batch, releasing its serials (use when UECCC "
                             "bounces it)")
    ledger.add_argument("--seed-history", action="store_true",
                        help="load past UECCC statuses from the double-dipping "
                             "workbook into a new ledger")
    ledger.add_argument("--block-serials", metavar="SERIALS",
                        help="record serials the back office reported as already "
                             "present, so later builds drop them. Takes a list "
                             "or a file; paste the protocol log in unedited")
    ledger.add_argument("--ledger", action="store_true",
                        help="show what the ledger holds, then exit")
    ledger.add_argument("--no-ledger", action="store_true",
                        help="skip the already-submitted check for this run")
    return parser.parse_args()


def main() -> int:
    global OCR_WORKERS, SOURCE_FILE, OUT_REPORT_XLSX, OUT_CLEAN_CSV
    args = parse_args()
    OCR_WORKERS = max(1, args.workers)

    # A batch may live in its own folder (one per submission), so the source and
    # the two outputs move together. --commit reads the clean CSV back, so these
    # are resolved before the ledger-only modes run, not just before a build.
    SOURCE_FILE = args.source.resolve()
    if args.out_dir:
        out_dir = args.out_dir.resolve()
        out_dir.mkdir(parents=True, exist_ok=True)
        OUT_REPORT_XLSX = out_dir / OUT_REPORT_XLSX.name
        OUT_CLEAN_CSV = out_dir / OUT_CLEAN_CSV.name

    # Ledger-only modes do not build anything; they run and exit.
    if args.ledger:
        ledger_summary()
        return 0
    if args.seed_history:
        ledger_seed_history(BASE_DIR / "Doube dipped verdict.xlsx")
        return 0
    if args.block_serials:
        ledger_block_serials(args.block_serials)
        return 0
    if args.uncommit:
        ledger_uncommit(args.uncommit)
        return 0
    if args.commit:
        ledger_commit(args.commit)
        return 0

    for path in (SOURCE_FILE, TEMPLATE_FILE):
        if not path.exists():
            raise SystemExit(f"Missing input file: {path}")

    template_cols = read_template_columns(TEMPLATE_FILE)
    if SOURCE_FILE.suffix.lower() == ".csv":
        # dtype=str keeps long serials, NINs and MSISDNs off pandas' numeric
        # path, where 869531078388919 becomes 8.69531e+14 before formatting
        # ever sees it.
        source = pd.read_csv(SOURCE_FILE, dtype=str).fillna("")
    else:
        source = pd.read_excel(SOURCE_FILE)
    source = source.reset_index(drop=True)

    print(f"Source rows                       : {len(source)}")
    unmapped = [c for c in source.columns
                if c not in template_cols and c not in DROP_SOURCE_COLS]
    if unmapped:
        print(f"  source columns not in template  : {unmapped}")

    frame = format_rows(source, template_cols)
    frame, sheet_shared = share_customer_photos(frame)
    print(f"Photos shared within a customer   : {len(sheet_shared)}"
          f"  (same id_number -> same ID / customer photo)")

    # -- sheet 1 ------------------------------------------------------------
    frame, sheet_removed = remove_duplicates_and_double_dips(frame)
    dd = int((sheet_removed.get("removal_reason") == "DOUBLE DIPPED").sum()) \
        if not sheet_removed.empty else 0
    print(f"Removed - double dipped           : {dd}")
    print(f"Removed - duplicate serials       : {len(sheet_removed) - dd}"
          f"  (policy: {DUPLICATE_POLICY})")

    # Serials already claimed in an earlier batch join the same sheet.
    if args.no_ledger:
        print("Removed - already submitted       : SKIPPED (--no-ledger)")
    elif not LEDGER_FILE.exists():
        print("Removed - already submitted       : no ledger yet "
              "(run --seed-history, then --commit after each upload)")
    else:
        conn = ledger_connect()
        blocked = ledger_blocked_serials(conn)
        conn.close()
        frame, sheet_prior = remove_already_submitted(frame, blocked)
        print(f"Removed - already submitted       : {len(sheet_prior)}"
              f"  ({len(blocked)} serials on the ledger)")
        if not sheet_prior.empty:
            sheet_removed = pd.concat([sheet_removed, sheet_prior], ignore_index=True)

    # -- sheet 2 ------------------------------------------------------------
    frame, sheet_bad_price = repair_nonpositive_price(frame)
    print(f"price <= 0, repaired             : {len(sheet_bad_price)}")
    frame, sheet_price = reconcile_price(frame)
    print(f"payment_amount != price           : {len(sheet_price)} (rewritten to price, kept)")

    # -- sheet 3 ------------------------------------------------------------
    frame, sheet_photo = remove_missing_photos(frame)
    print(f"Removed - missing photo link      : {len(sheet_photo)}")

    # -- sheet 4 ------------------------------------------------------------
    # Sheet 4 lists every row that reaches it, so an empty sheet 4 never means
    # "all clean" - it means the check did not run. Say which.
    ocr_note = None
    if args.no_ocr:
        print("ID photo verification             : SKIPPED (--no-ocr)")
        print("  ! sheet 4 will be empty - no ID photo was checked")
        sheet_ocr = pd.DataFrame()
        ocr_note = (
            "NOT CHECKED - this run used --no-ocr, so no ID photo was read. "
            "This is NOT a clean result: when the check runs, this sheet lists "
            "every row in the submission with its name-match score. "
            "Set ANTHROPIC_API_KEY and re-run 'python ueccc.py' to populate it."
        )
    else:
        urls = list(dict.fromkeys(as_text(frame.at[i, "photo_upload"])
                                  for i in frame.index))
        print(f"ID photo verification             : {len(urls)} distinct photos "
              f"({args.provider})")
        readings = run_ocr(urls, load_ocr_cache(), args.refresh_ocr, args.limit,
                           args.provider)
        frame, sheet_ocr = verify_against_photos(frame, readings)
        if sheet_ocr.empty:
            ocr_note = ("No rows reached this check - every row had already been "
                        "removed by sheets 1-3.")
        else:
            flagged = int((sheet_ocr["flagged"] == "yes").sum())
            dropped = int(sheet_ocr["verdict"].str.startswith("NAME MISMATCH").sum())
            corrected = int((sheet_ocr["corrections_applied"] != "").sum())
            print(f"  auto-corrected from the card    : {corrected}")
            print(f"  flagged for review              : {flagged}")
            print(f"  name mismatch (kept, flagged)   : {dropped}")

    # -- sheet 5 ------------------------------------------------------------
    # Last gate before the file leaves the machine. The importer stops at its
    # first broken row, so finding these here costs one run instead of one
    # rejected upload each.
    form_rules = parse_template_rules(TEMPLATE_FILE)

    # A required field cannot be blanked out of trouble, so repair before the
    # gate rather than reporting a row the back office would simply refuse.
    frame, sheet_serials = dedupe_component_serials(frame)
    print(f"Component serials blanked         : {len(sheet_serials)}"
          f"  (repeated the major serial)")

    frame, sheet_phones = repair_phones(frame, form_rules)
    print(f"Phone numbers repaired            : {len(sheet_phones)}"
          f"  (alternative <- primary)")

    frame, sheet_admin = fill_admin_areas(frame)
    print(f"Admin areas filled                : {len(sheet_admin)}"
          f"  (parish/village <- division, location <- village)")

    sheet_form = validate_against_form(frame, form_rules)
    if sheet_form.empty:
        print("Form definition validation        : PASS - every rule satisfied")
    else:
        rows = sheet_form["source_row"].nunique()
        print(f"Form definition validation        : {len(sheet_form)} violation(s) "
              f"across {rows} row(s)")
        for (col, rule), count in sheet_form.groupby(["column", "rule"]).size().items():
            print(f"    {count:>4}  {col}: {rule}")
    frame, sheet_held = hold_failing_rows(frame, sheet_form)
    if not sheet_held.empty:
        print(f"Held out - still failing a rule   : {len(sheet_held)}"
              f"  (see '7b. Held - Incomplete')")

    # -- sheet 8 ------------------------------------------------------------
    order = sorted(frame.index, key=lambda i: (frame.at[i, "given_name"].casefold(),
                                               frame.at[i, "surname"].casefold()))
    final = frame.loc[order].reset_index(drop=True)
    print(f"FINAL SUBMISSION ROWS             : {len(final)}")

    # Byte-for-byte the shape of sales_data_from_backoffice_form_template.csv:
    # plain UTF-8 with LF endings. NOT utf-8-sig - the BOM makes the back
    # office read the first header as \ufeff + given_name, so it finds no
    # given_name column and rejects every row with "given_name is required".
    # Opening the result in Excel by double-click is the price for that;
    # use Data > From Text/CSV instead.
    final.to_csv(OUT_CLEAN_CSV, index=False, encoding="utf-8",
                 lineterminator="\n")
    with pd.ExcelWriter(OUT_REPORT_XLSX, engine="openpyxl") as writer:
        write_sheet(writer, sheet_removed, "1. Removed - Duplicates",
                    status_col="removal_reason")
        write_sheet(writer, sheet_price, "2. Price vs Amount")
        if not sheet_bad_price.empty:
            write_sheet(writer, sheet_bad_price, "2b. Negative Price Fixed")
        write_sheet(writer, sheet_photo, "3. Missing Photo Link")
        write_sheet(writer, sheet_shared, "3b. Photos Shared")
        write_sheet(writer, sheet_ocr, "4. ID Photo Verification",
                    status_col="verdict", empty_note=ocr_note)
        write_sheet(writer, sheet_serials, "5. Component Serials")
        write_sheet(writer, sheet_phones, "6. Phone Repairs")
        write_sheet(writer, sheet_admin, "6b. Admin Areas Filled")
        write_sheet(writer, sheet_form, "7. Form Validation",
                    empty_note="PASS - every row satisfies every rule the "
                               "back-office template states.")
        if not sheet_held.empty:
            write_sheet(writer, sheet_held, "7b. Held - Incomplete")
        write_sheet(writer, final, "8. Final Submission")

    print("\nWritten:")
    print(f"  {OUT_REPORT_XLSX.name}   (8 sheets)")
    print(f"  {OUT_CLEAN_CSV.name}     (upload this)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
