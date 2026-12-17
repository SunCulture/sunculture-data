"""
OCR Verification Agent
======================
Reads a customer Excel sheet, downloads the ID and contract images from the
URLs in each row, runs local OCR (EasyOCR), and verifies:

  - identification_number  (ID card photo = source of truth)
  - gender                 (ID card photo = source of truth)
  - customer name          (must be >= 70% similar to name on ID)
  - contract photo         (cross-checks ID number / name written on contract)

Output: a new Excel file with all original columns plus the extracted values
and a `flag` column ("CLEAR" or a list of problems).

Usage:
    python ocr_agent.py                          # uses default paths below
    python ocr_agent.py "path\\to\\input.xlsx"    # custom input file

First run downloads EasyOCR models (~100 MB). Everything after that is local.
"""

import os
import re
import sys
import time

import pandas as pd
import requests
from rapidfuzz import fuzz

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
INPUT_XLSX = os.path.join(BASE_DIR, "Untitled spreadsheet.xlsx")
OUTPUT_XLSX = os.path.join(BASE_DIR, "output_verified.xlsx")
IMAGE_CACHE = os.path.join(BASE_DIR, "images")

COL_ID_IMAGE = "identification_image (Front End)"
COL_CONTRACT = "contract_photo"

NAME_MATCH_THRESHOLD = 70 
DOWNLOAD_TIMEOUT = 60      
GPU = False               


def get_reader():
    global _reader
    if _reader is None:
        import easyocr
        print("Loading EasyOCR model (first run downloads ~100 MB)...")
        _reader = easyocr.Reader(["en"], gpu=GPU, verbose=False)
    return _reader


def ocr_image(path):
    """Return all OCR text from an image, trying all 4 rotations."""
    try:
        results = get_reader().readtext(
            path, rotation_info=[90, 180, 270], detail=0, paragraph=False
        )
        return " ".join(results)
    except Exception as e:
        print(f"    OCR failed on {os.path.basename(path)}: {e}")
        return ""

def download_image(url, dest_path):
    """Download url to dest_path (cached). Returns path or None."""
    if not isinstance(url, str) or not url.startswith("http"):
        return None
    if os.path.exists(dest_path) and os.path.getsize(dest_path) > 0:
        return dest_path
    try:
        r = requests.get(url, timeout=DOWNLOAD_TIMEOUT)
        r.raise_for_status()
        with open(dest_path, "wb") as f:
            f.write(r.content)
        return dest_path
    except Exception as e:
        print(f"    Download failed: {e}")
        return None


def extract_id_candidates(text):
    """All 7-9 digit runs in OCR text (Kenyan ID numbers are 7-8 digits,
    serial numbers 9). Cleans common OCR digit confusions inside runs."""
    cleaned = (
        text.replace("O", "0").replace("o", "0")
        .replace("I", "1").replace("l", "1")
        .replace("S", "5").replace("B", "8")
    )
    raw = re.findall(r"\d{7,9}", text) + re.findall(r"\d{7,9}", cleaned)
    # keep order, unique
    seen, out = set(), []
    for c in raw:
        if c not in seen:
            seen.add(c)
            out.append(c)
    return out


def extract_id_number(text, sheet_id):
    """Best guess at the ID number on the card.

    Preference order:
      1. exact match with the sheet value
      2. digit run appearing after an 'ID NUMBER' label
      3. candidate most similar to sheet value (excluding 9-digit serials)
    Returns (extracted_id, matched_bool).
    """
    sheet_id = str(sheet_id).strip()
    candidates = extract_id_candidates(text)
    if not candidates:
        return "", False

    if sheet_id in candidates:
        return sheet_id, True

    m = re.search(r"ID\s*NUMBER\W{0,10}(\d{7,9})", text, re.IGNORECASE)
    if m:
        return m.group(1), m.group(1) == sheet_id

    short = [c for c in candidates if len(c) <= 8] or candidates
    best = max(short, key=lambda c: fuzz.ratio(c, sheet_id))
    return best, best == sheet_id


def extract_gender(text):
    """Return 'F', 'M' or ''. Checks FEMALE before MALE (substring issue),
    with fuzzy token matching for OCR errors."""
    up = text.upper()
    if re.search(r"\bFEMALE\b", up):
        return "F"
    if re.search(r"\bMALE\b", up):
        return "M"
    
    for token in re.findall(r"[A-Z]{4,7}", up):
        if fuzz.ratio(token, "FEMALE") >= 80:
            return "F"
    for token in re.findall(r"[A-Z]{3,6}", up):
        if fuzz.ratio(token, "MALE") >= 80:
            return "M"
    return ""


def normalize_gender(value):
    v = str(value).strip().upper()
    if v.startswith("F"):
        return "F"
    if v.startswith("M"):
        return "M"
    return ""


def name_match_percent(sheet_name, text):
    """Best fuzzy score of the sheet name against the OCR text (0-100).
    partial_token_sort handles extra middle names and word-order changes;
    it also tolerates transpositions like Diana vs Daina."""
    if not text:
        return 0
    return int(fuzz.partial_token_sort_ratio(sheet_name.upper(), text.upper()))


def extract_name_from_id(text):
    """Grab the words following a 'FULL NAMES' label if present."""
    m = re.search(r"FULL\s*NAMES?\s+([A-Z' ]{5,40})", text.upper())
    if m:
        
        name = re.split(r"\b(DATE|SEX|SERIAL|ID|BIRTH|DISTRICT)\b", m.group(1))[0]
        return " ".join(name.split())
    return ""



def verify_row(row, idx, total):
    acct = str(row.get("account_external_id", idx))
    print(f"[{idx + 1}/{total}] account {acct}")

    sheet_id = str(row.get("identification_number", "")).strip().split(".")[0]
    sheet_gender = normalize_gender(row.get("gender", ""))
    sheet_name = f"{row.get('customer_firstname', '')} {row.get('customer_surname', '')}".strip()

    result = {
        "extracted_id_number": "",
        "extracted_name": "",
        "extracted_gender": "",
        "name_match_percent": 0,
        "id_match": "",
        "gender_match": "",
        "contract_id_found": "",
        "contract_name_match_percent": "",
        "flag": "",
    }
    flags = []


    id_path = download_image(
        row.get(COL_ID_IMAGE), os.path.join(IMAGE_CACHE, f"{acct}_id.jpg")
    )
    if id_path:
        text = ocr_image(id_path)
        ext_id, id_ok = extract_id_number(text, sheet_id)
        ext_gender = extract_gender(text)
        ext_name = extract_name_from_id(text)
        n_pct = name_match_percent(sheet_name, text)

        result["extracted_id_number"] = ext_id
        result["extracted_gender"] = ext_gender
        result["extracted_name"] = ext_name
        result["name_match_percent"] = n_pct
        result["id_match"] = "YES" if id_ok else "NO"
        result["gender_match"] = (
            "YES" if ext_gender and ext_gender == sheet_gender else "NO"
        )

        if not id_ok:
            flags.append("ID_MISMATCH")
        if not ext_gender:
            flags.append("GENDER_NOT_READ")
        elif ext_gender != sheet_gender:
            flags.append("GENDER_MISMATCH")
        if n_pct < NAME_MATCH_THRESHOLD:
            flags.append(f"NAME_MATCH_{n_pct}%_BELOW_{NAME_MATCH_THRESHOLD}%")
    else:
        flags.append("ID_IMAGE_MISSING")

    c_path = download_image(
        row.get(COL_CONTRACT), os.path.join(IMAGE_CACHE, f"{acct}_contract.jpg")
    )
    if c_path:
        c_text = ocr_image(c_path)
        c_ids = extract_id_candidates(c_text)
        c_id_found = sheet_id in c_ids or any(
            fuzz.ratio(c, sheet_id) >= 90 for c in c_ids
        )
        c_name_pct = name_match_percent(sheet_name, c_text)
        result["contract_id_found"] = "YES" if c_id_found else "NO"
        result["contract_name_match_percent"] = c_name_pct
        if not c_id_found:
            flags.append("CONTRACT_ID_NOT_FOUND")
        if c_name_pct < NAME_MATCH_THRESHOLD:
            flags.append(f"CONTRACT_NAME_MATCH_{c_name_pct}%")
    else:
        flags.append("CONTRACT_IMAGE_MISSING")

    result["flag"] = "CLEAR" if not flags else "; ".join(flags)
    print(f"    -> {result['flag']}")
    return result


def main():
    input_path = sys.argv[1] if len(sys.argv) > 1 else INPUT_XLSX
    if not os.path.exists(input_path):
        sys.exit(f"Input file not found: {input_path}")

    os.makedirs(IMAGE_CACHE, exist_ok=True)
    df = pd.read_excel(input_path)
    print(f"Loaded {len(df)} rows from {os.path.basename(input_path)}")

    start = time.time()
    results = [verify_row(row, i, len(df)) for i, row in df.iterrows()]

    out = pd.concat([df.reset_index(drop=True), pd.DataFrame(results)], axis=1)
    out.to_excel(OUTPUT_XLSX, index=False)

    clear = sum(r["flag"] == "CLEAR" for r in results)
    print(f"\nDone in {time.time() - start:.0f}s. "
          f"{clear}/{len(results)} CLEAR, {len(results) - clear} flagged.")
    print(f"Output: {OUTPUT_XLSX}")


if __name__ == "__main__":
    main()
