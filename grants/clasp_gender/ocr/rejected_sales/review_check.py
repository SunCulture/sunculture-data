"""
Rejected Sales Review Checker
=============================
CLASP reviewers reject sales with a free-text comment ("Attach a photo of the
customer next to the installed PUE", "Customer name does not match name on ID",
...). This script checks every comment against what we actually have and flags
where the reviewer is right, where the documents say otherwise, and anything
else that is wrong with the sale that the reviewer did not mention.

Three sources are compared for every sale:
  backoffice  - the rejected-sales export (clap rejected pre-qualified.xlsx)
  submitted   - what was sent to CLASP, i.e. what the reviewer saw
                (Products + Sample 1045 / Untitled spreadsheet (8).xlsx)
  documents   - the ID photo, contract photo and customer photos, read with
                local OCR (EasyOCR), face detection and image metrics, plus
                Claude vision when ANTHROPIC_API_KEY is set (reads handwriting,
                says whether the appliance is in the photo, signatures, ...)

Each reviewer comment is split into claims (PUE_PHOTO, HOUSEHOLD, NAME, ...)
and every claim gets a verdict:
  CONFIRMED   - our evidence agrees with the reviewer
  DISPUTED    - our evidence says the reviewer is wrong (escalate)
  UNVERIFIED  - not enough evidence; a person has to look

Outputs (in --out-dir, default: this folder):
  Rejected sales - REVIEW CHECK.xlsx   Summary / Review Check / Claims /
                                       Extra Issues / Fixes / Evidence sheets
  CLASP resubmission - READY.csv       template format, every claim resolved
  CLASP resubmission - HOLD.csv        template format, still needs work
  CLASP resubmission - ISSUES.csv      why each HOLD row is held

The CLASP files use the same template rules as ../../sort/clasp-sort.py
(that module is imported, not copied).

Usage:
    python review_check.py                    # everything, vision if a key is set
    python review_check.py --no-vision        # local OCR only (free, offline)
    python review_check.py --no-ocr           # data checks only (seconds)
    python review_check.py --only 165071,163814
    python review_check.py --refresh          # ignore cached OCR / vision results

OCR is slow on CPU (~20 s per image) but every result is cached in ./cache,
so only the first run is slow.
"""

import argparse
import base64
import hashlib
import importlib.util
import io
import json
import os
import re
import string
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from PIL import Image, ImageOps
from rapidfuzz import fuzz

HERE = Path(__file__).resolve().parent
SORT_DIR = HERE.parent.parent / "sort"   # grants/clasp_gender/sort (clasp-sort.py + template)
DEFAULT_INPUT = HERE / "clap rejected pre-qualified.xlsx"
DEFAULT_SUBMITTED = SORT_DIR / "Products + Sample 1045" / "Untitled spreadsheet (8).xlsx"
DEFAULT_TEMPLATE = SORT_DIR / "sales_data_from_backoffice_form_template (5).csv"
CLASP_SORT = SORT_DIR / "clasp-sort.py"

IMAGE_DIR = HERE / "images"
CACHE_DIR = HERE / "cache"
FACE_MODEL = HERE / "models" / "face_detection_yunet_2023mar.onnx"
FACE_MODEL_URL = ("https://github.com/opencv/opencv_zoo/raw/main/models/"
                  "face_detection_yunet/face_detection_yunet_2023mar.onnx")

VISION_MODEL = "claude-opus-5-5"
OCR_VERSION = 3       # bump to invalidate cached OCR results
VISION_VERSION = 1

NAME_TOKEN_MATCH = 90       # per-name fuzzy score below this = different name
DUPLICATE_HASH_BITS = 20    # of 256 dHash bits; <= this = same picture
DOWNLOAD_TIMEOUT = 60
DOWNLOAD_WORKERS = 6        # S3 resets connections above ~10 parallel

Image.MAX_IMAGE_PIXELS = None  # some phone photos are > 100 MP

# image kind -> (submitted column, backoffice column)
IMAGE_KINDS = {
    "id": ("identification_image", "national_id_pic"),
    "contract": ("contract_photo", "payg_contract1"),
    "photo": ("customer_photo", None),            # what the reviewer saw
    "alt_photo": (None, "picture_client"),        # backoffice customer picture
}

ID_FRONT_LABELS = ["FULL NAMES", "DATE OF BIRTH", "SERIAL NUMBER", "ID NUMBER", "SEX",
                   "PLACE OF ISSUE", "DATE OF ISSUE", "HOLDER'S SIGN", "SURNAME",
                   "GIVEN NAME", "NATIONALITY", "DATE OF EXPIRY", "DISTRICT OF BIRTH"]
ID_BACK_LABELS = ["DIVISION", "SUB-LOCATION", "PRINCIPAL", "REGISTRAR"]
ID_ANY_LABELS = ["JAMHURI YA KENYA", "REPUBLIC OF KENYA", "NATIONAL IDENTITY CARD",
                 "REFUGEE ID CARD"]
CONTRACT_HEADERS = ["Installment Plan Application Form", "Pay-As-You-Go"]
CONTRACT_ANCHORS = ["Customer Full Name", "ID No./ Passport No", "Date of Birth",
                    "Mobile Number", "Section A", "Section B", "Section C", "Section D",
                    "Product Price Amount", "Deposit Amount", "Repayment Plan",
                    "Monthly Installments Expected", "WITNESSED BY", "LOAN NO",
                    "Confirmed By SunCulture Engineer", "Number of dependents",
                    "PERSONAL PARTICULARS", "Marital status", "Physical Address"]

# Reviewer comment -> claim category. Order matters only for display.
CLAIM_RULES = [
    ("PUE_PHOTO", r"next to the installed pue|photo of (the )?appliance|appliance next to"
                  r"|does not s\w* appliance|customer next to"),
    ("HOUSEHOLD", r"household|dependents|people living"),
    ("CONTRACT_MISSING", r"photo of the sales receipt|cover page"),
    ("CONTRACT_ILLEGIBLE", r"contract is not legible|(receipt|contract|document).{0,60}"
                           r"(blurry|ineligible|illegible|not legible)"),
    ("ID_ILLEGIBLE", r"\bid is not legible|\bid\b.{0,20}(blurry|illegible)"),
    ("ID_FRONT", r"front side of the id"),
    ("DATE", r"date of purchase"),
    ("PRICE", r"price"),
    ("NAME", r"name does not match|family name|first name"),
    ("ID_CONTRACT", r"details on id and sales agreement|id and (the )?(sales )?agreement"),
    ("SERIAL", r"serial number"),
    ("NOT_SIGNED", r"not signed"),
]

CLAIM_ACTIONS = {
    "PUE_PHOTO": "Upload a photo of the customer standing next to the installed pump/panel",
    "HOUSEHOLD": "Confirm and fill in the number of people living in the household",
    "CONTRACT_MISSING": "Upload a photo of the contract's first page (Sections A-D)",
    "CONTRACT_ILLEGIBLE": "Re-take the contract photo flat, in good light, in focus",
    "ID_ILLEGIBLE": "Re-take the ID photo flat, in good light, in focus",
    "ID_FRONT": "Upload the FRONT side of the ID",
    "DATE": "Make purchase_date match the date written on the agreement",
    "PRICE": "Make product_price_full match the price on the receipt/agreement",
    "NAME": "Use the customer's names exactly as printed on the ID",
    "ID_CONTRACT": "Correct the agreement or the record so name/ID match the ID card",
    "SERIAL": "Photograph the device serial sticker / correct serial_number",
    "NOT_SIGNED": "Get the SunCulture engineer to sign the agreement and re-upload",
    "NO_REASON": "Ask CLASP for the rejection reason",
    "OTHER": "Read the comment and handle manually",
}

# extra-issue code -> claim category it belongs to (so it is not reported twice)
ISSUE_CATEGORY = {
    "PHOTO_NO_CUSTOMER": "PUE_PHOTO", "HOUSEHOLD_ZERO": "HOUSEHOLD",
    "ID_NAME_MISMATCH": "NAME", "ID_BACK_SIDE": "ID_FRONT",
    "CONTRACT_DATE_MISMATCH": "DATE", "CONTRACT_PRICE_MISMATCH": "PRICE",
    "SERIAL_MISMATCH": "SERIAL", "CONTRACT_NAME_MISMATCH": "ID_CONTRACT",
    "CONTRACT_ID_MISMATCH": "ID_CONTRACT", "CONTRACT_NOT_SIGNED": "NOT_SIGNED",
    "CONTRACT_ILLEGIBLE": "CONTRACT_ILLEGIBLE", "ID_ILLEGIBLE": "ID_ILLEGIBLE",
    "CONTRACT_NOT_FIRST_PAGE": "CONTRACT_MISSING", "CONTRACT_WRONG_CUSTOMER": "ID_CONTRACT",
    "HOUSEHOLD_VS_DEPENDENTS": "HOUSEHOLD",
}


# error issue -> columns whose verified fix resolves it
FIXED_BY = {
    "CONTRACT_DATE_MISMATCH": {"purchase_date"},
    "ID_NAME_MISMATCH": {"customer_firstname", "customer_surname"},
    "REFUGEE_ID_AS_NATIONAL": {"identification_type"},
    "PHOTO_NO_CUSTOMER": {"customer_photo"},
    "ID_BACK_SIDE": {"identification_image"},
    "CONTRACT_PRICE_MISMATCH": {"product_price_full"},
    "AGE_MISMATCH": {"age"},
}

# ================================================================ helpers ==

def load_clasp_sort():
    spec = importlib.util.spec_from_file_location("clasp_sort", CLASP_SORT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def to_str(v):
    """Spreadsheet cell -> the plain string clasp-sort expects."""
    if v is None or (isinstance(v, float) and np.isnan(v)) or v is pd.NaT:
        return ""
    if isinstance(v, (bool, np.bool_)):
        return "true" if v else "false"
    if isinstance(v, (pd.Timestamp, datetime)):
        return v.strftime("%Y-%m-%d")
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, (float, np.floating)) and float(v).is_integer():
        return str(int(v))
    if isinstance(v, (np.integer,)):
        return str(int(v))
    return str(v).strip()


def norm_digits(v):
    return re.sub(r"\D", "", to_str(v))


def name_tokens(s):
    s = re.sub(r"['’‘`�]", "", to_str(s).upper())  # MUNG'OOTI / MUNG�OTI -> MUNGOOTI
    return [t for t in re.split(r"[^A-Z]+", s) if len(t) > 1]


def compare_names(sheet_name, doc_name):
    """Each sheet name must appear on the document. Returns list of
    (sheet_token, closest_doc_token, score) that do NOT match."""
    s, d = name_tokens(sheet_name), name_tokens(doc_name)
    if not s or not d:
        return None
    bad = []
    for t in s:
        best = max(d, key=lambda x: fuzz.ratio(t, x))
        score = fuzz.ratio(t, best)
        if score < NAME_TOKEN_MATCH:
            bad.append((t, best, int(score)))
    return bad


def parse_date(s):
    """'22/10/2025', '24/1/26', '05.10. 1969', '2025-10-22' -> date or None."""
    s = to_str(s)
    if not s:
        return None
    m = re.search(r"(\d{4})-(\d{1,2})-(\d{1,2})", s)
    if m:
        y, mo, d = map(int, m.groups())
    else:
        m = re.search(r"(\d{1,2})\s*[./\-]\s*(\d{1,2})\s*[./\-]\s*(\d{2,4})", s)
        if not m:
            return None
        d, mo, y = map(int, m.groups())
        if y < 100:
            y += 2000
    try:
        return date(y, mo, d)
    except ValueError:
        try:
            return date(y, d, mo)  # month/day swapped
        except ValueError:
            return None


def parse_money(s):
    digits = re.sub(r"[^\d]", "", to_str(s).split(".")[0])
    return int(digits) if digits else None


def money(n):
    return f"{n:,}" if isinstance(n, int) else to_str(n)


def ocr_digits(text):
    return (text.replace("O", "0").replace("o", "0").replace("I", "1").replace("l", "1")
            .replace("S", "5").replace("B", "8").replace(" ", ""))


def dhash(im, n=16):
    """256-bit difference hash. Re-uploads of the same file come out identical;
    different photos of similar scenes (sky + roof) stay > 45 bits apart."""
    g = np.asarray(im.convert("L").resize((n + 1, n), Image.LANCZOS), dtype=np.int16)
    bits = (g[:, 1:] > g[:, :-1]).flatten()
    return f"{int(''.join('1' if b else '0' for b in bits), 2):0{n * n // 4}x}"


def hamming(a, b):
    return bin(int(a, 16) ^ int(b, 16)).count("1")


def load_image(path, max_side=None):
    im = Image.open(path)
    if max_side:
        im.draft("RGB", (max_side, max_side))  # fast JPEG downscale while decoding
    im = ImageOps.exif_transpose(im).convert("RGB")
    if max_side:
        im.thumbnail((max_side, max_side))
    return im


# ================================================================ images ===

def image_path(acct, kind, url):
    h = hashlib.sha1(url.encode()).hexdigest()[:8]
    return IMAGE_DIR / f"{acct}_{kind}_{h}.jpg"


def download(url, path):
    if path.exists() and path.stat().st_size > 0:
        return path
    for attempt in range(3):
        try:
            r = requests.get(url, timeout=DOWNLOAD_TIMEOUT)
            r.raise_for_status()
            path.write_bytes(r.content)
            return path
        except requests.RequestException as e:
            err = e
            time.sleep(2 * (attempt + 1))
    print(f"    download failed {path.name}: {err}")
    return None


class LocalEngine:
    """EasyOCR + YuNet faces + simple image metrics, cached per image file."""

    def __init__(self, use_ocr=True, refresh=False):
        self.use_ocr = use_ocr
        self.refresh = refresh
        self._reader = None
        self._faces = None
        (CACHE_DIR / "local").mkdir(parents=True, exist_ok=True)

    def reader(self):
        if self._reader is None:
            import easyocr
            print("Loading EasyOCR (first run downloads ~100 MB)...")
            self._reader = easyocr.Reader(["en"], gpu=False, verbose=False)
        return self._reader

    def face_detector(self):
        if self._faces is None:
            import cv2
            if not FACE_MODEL.exists():
                FACE_MODEL.parent.mkdir(exist_ok=True)
                print("Downloading face detection model (230 KB)...")
                FACE_MODEL.write_bytes(requests.get(FACE_MODEL_URL, timeout=60).content)
            self._faces = cv2.FaceDetectorYN.create(str(FACE_MODEL), "", (320, 320), 0.75)
        return self._faces

    def analyse(self, path, kind):
        cache = CACHE_DIR / "local" / f"{path.stem}.json"
        if cache.exists() and not self.refresh:
            data = json.loads(cache.read_text(encoding="utf-8"))
            if data.get("v") == OCR_VERSION and (data.get("ocr") is not None or not self.use_ocr):
                return data
        import cv2
        im = load_image(path, 1600)
        small = im.copy()
        small.thumbnail((1000, 1000))
        gray = cv2.cvtColor(np.asarray(small), cv2.COLOR_RGB2GRAY)
        data = {
            "v": OCR_VERSION,
            "size": list(im.size),
            "sharpness": round(float(cv2.Laplacian(gray, cv2.CV_64F).var()), 1),
            "brightness": round(float(gray.mean()), 1),
            "glare": round(float((gray > 245).mean()), 3),
            "dhash": dhash(im),
            "faces": self._detect_faces(im),
            "ocr": self._ocr(im, kind) if self.use_ocr else None,
        }
        cache.write_text(json.dumps(data), encoding="utf-8")
        return data

    def _detect_faces(self, im):
        small = im.copy()
        small.thumbnail((960, 960))
        bgr = np.ascontiguousarray(np.asarray(small)[:, :, ::-1])
        det = self.face_detector()
        det.setInputSize((bgr.shape[1], bgr.shape[0]))
        _, faces = det.detect(bgr)
        area = bgr.shape[0] * bgr.shape[1]
        out = []
        for f in (faces if faces is not None else []):
            out.append({"score": round(float(f[-1]), 2), "area": round(float(f[2] * f[3]) / area, 4)})
        return out

    def _ocr(self, im, kind):
        side = 1280 if kind in ("photo", "alt_photo") else 1600
        img = im.copy()
        img.thumbnail((side, side))
        arr = np.asarray(img)
        res = self.reader().readtext(arr)
        good = [r for r in res if r[2] > 0.4 and len(r[1]) > 2]
        if kind in ("id", "contract") and len(good) < 12:
            # probably photographed sideways / upside down
            rot = self.reader().readtext(arr, rotation_info=[90, 180, 270])
            if len([r for r in rot if r[2] > 0.4 and len(r[1]) > 2]) > len(good):
                res = rot
        return [{"t": r[1], "c": round(float(r[2]), 2)} for r in res]


# ============================================================ OCR facts ====

def _has(texts, label, score=80):
    lab = label.upper()
    return any(fuzz.partial_ratio(lab, t.upper()) >= score and len(t) >= len(lab) * 0.6 for t in texts)


def _is_label(t):
    u = t.upper()
    return any(fuzz.ratio(u, l) >= 75 for l in ID_FRONT_LABELS + ID_BACK_LABELS + ID_ANY_LABELS)


def id_facts_from_ocr(ocr, sheet_id):
    texts = [o["t"] for o in ocr]
    full = " ".join(texts)
    up = full.upper()
    f = {}
    front = sum(_has(texts, l) for l in ID_FRONT_LABELS)
    mrz = len(re.findall(r"[A-Z0-9]{2,}<{2,}", up.replace(" ", "")))
    back = sum(_has(texts, l) for l in ID_BACK_LABELS) + (2 if mrz else 0) + ("IDKYA" in up.replace(" ", ""))
    f["front_score"], f["back_score"] = front, back
    if front >= 2 and front > back:
        f["side"] = "front"
    elif back >= 2 and back >= front:
        f["side"] = "back"
    elif any(_has(texts, l) for l in ID_ANY_LABELS):
        f["side"] = "front" if front else "unclear"
    else:
        f["side"] = "not_found"
    f["refugee"] = "REFUGEE" in up

    # name: the detection right after the FULL NAMES label (old ID) or
    # SURNAME / GIVEN NAME labels (Maisha card)
    name = ""
    for k, t in enumerate(texts):
        if fuzz.partial_ratio("FULL NAMES", t.upper()) >= 80 and len(t) <= 22:
            for nxt in texts[k + 1:k + 4]:
                u = nxt.upper().strip()
                if re.fullmatch(r"[A-Z' \-]{4,45}", u) and not _is_label(u) and len(u.split()) >= 2:
                    name = u
                    break
        if name:
            break
    if not name:
        parts = []
        for k, t in enumerate(texts):
            if fuzz.partial_ratio("SURNAME", t.upper()) >= 85 or fuzz.partial_ratio("GIVEN NAME", t.upper()) >= 85:
                for nxt in texts[k + 1:k + 3]:
                    u = nxt.upper().strip()
                    if re.fullmatch(r"[A-Z' \-]{2,30}", u) and not _is_label(u):
                        parts.append(u)
                        break
        name = " ".join(parts)
    if not name:  # MRZ name line: SURNAME<FIRST<MIDDLE<<<<
        m = re.search(r"\b([A-Z]{2,}(?:<[A-Z]{2,}){1,3})<{2,}", up.replace(" ", ""))
        if m:
            name = m.group(1).replace("<", " ")
    f["name"] = name

    # ID number
    sid = norm_digits(sheet_id)
    cands = []
    for t in texts:
        for c in re.findall(r"\d{6,9}", t) + re.findall(r"\d{6,9}", ocr_digits(t)):
            if c not in cands:
                cands.append(c)
    f["numbers"] = cands
    f["id_number"] = ""
    if sid and sid in cands:
        f["id_number"] = sid
    else:
        for k, t in enumerate(texts):
            if fuzz.partial_ratio("ID NUMBER", t.upper()) >= 85:
                for nxt in texts[k:k + 3]:
                    m = re.search(r"\d{6,9}", ocr_digits(nxt))
                    if m:
                        f["id_number"] = m.group(0)
                        break
            if f["id_number"]:
                break

    # sex
    f["sex"] = ""
    if re.search(r"\bFEMALE\b", up):
        f["sex"] = "F"
    elif re.search(r"\bMALE\b", up):
        f["sex"] = "M"
    else:
        for tok in re.findall(r"[A-Z]{4,7}", up):
            if fuzz.ratio(tok, "FEMALE") >= 80:
                f["sex"] = "F"
                break
        else:
            for tok in re.findall(r"[A-Z]{3,5}", up):
                if fuzz.ratio(tok, "MALE") >= 85:
                    f["sex"] = "M"
                    break

    # date of birth = earliest plausible date on the card
    dates = [d for d in (parse_date(m.group(0)) for m in
             re.finditer(r"\d{1,2}\s*[./\-]\s*\d{1,2}\s*[./\-]\s*\d{4}", full)) if d]
    born = [d for d in dates if 1920 <= d.year <= date.today().year - 16]
    f["dob"] = min(born).isoformat() if born else ""
    return f


def contract_facts_from_ocr(ocr, sheet_id, sheet_name, price):
    texts = [o["t"] for o in ocr]
    full = " ".join(texts)
    f = {
        "header": any(_has(texts, h, 85) for h in CONTRACT_HEADERS),
        "anchors": sum(_has(texts, a, 85) for a in CONTRACT_ANCHORS),
        "mean_conf": round(float(np.mean([o["c"] for o in ocr])), 2) if ocr else 0.0,
    }
    digits = ocr_digits(full)
    sid = norm_digits(sheet_id)
    cands = set(re.findall(r"\d{6,9}", digits)) | set(re.findall(r"\d{6,9}", full))
    f["id_found"] = bool(sid) and (sid in digits or any(fuzz.ratio(c, sid) >= 90 for c in cands if len(c) == len(sid)))
    f["name_score"] = int(fuzz.partial_token_sort_ratio(to_str(sheet_name).upper(), full.upper())) if full else 0
    f["serials"] = sorted(set(re.findall(r"8[0-9]{14}", digits)))
    nums = {int(n.replace(",", "")) for n in re.findall(r"\d{1,3}(?:,\d{3})+|\d{4,6}", full)}
    f["price_seen"] = bool(price) and price in nums
    f["dates"] = sorted({d.isoformat() for d in (parse_date(m.group(0)) for m in
                         re.finditer(r"\d{1,2}\s*[./\-]\s*\d{1,2}\s*[./\-]\s*\d{2,4}", full)) if d})
    return f


def photo_facts_from_local(local):
    ocr = local.get("ocr") or []
    texts = [o["t"] for o in ocr]
    doc_hits = sum(_has(texts, l, 85) for l in ID_ANY_LABELS + ID_FRONT_LABELS[:6] + CONTRACT_HEADERS + CONTRACT_ANCHORS[:8])
    faces = [x for x in local["faces"] if x["score"] >= 0.8]
    digits = ocr_digits(" ".join(texts))
    stamp = sorted({d.isoformat() for d in (parse_date(m.group(0)) for m in
                    re.finditer(r"\d{1,2}\s*[./\-]\s*\d{1,2}\s*[./\-]\s*\d{4}", " ".join(texts))) if d})
    return {
        "faces": len(faces),
        "largest_face": max([x["area"] for x in faces], default=0.0),
        "document_text_hits": doc_hits,
        "is_document": doc_hits >= 3,
        "serials": sorted(set(re.findall(r"8[0-9]{11,14}", digits))),
        "stamp_dates": stamp,
    }


# ================================================================ vision ===

VISION_PROMPT = """You are checking the documents of a solar irrigation pump sale (SunCulture, Kenya).
You get up to four photos, each introduced by a label. Read only what is actually visible.
Use an empty string when a value is missing or you cannot read it - never guess.
Copy names and numbers exactly as written (keep the spelling you see).

Image roles:
- ID: should be the FRONT of a Kenyan national ID (old card: "FULL NAMES", "ID NUMBER";
  Maisha card: "SURNAME", "GIVEN NAME") or a refugee ID. The BACK shows district/location
  or machine-readable lines with <<<.
- CONTRACT: the "Pay-As-You-Go (PAYG) Installment Plan Application Form". Section A has the
  agreement date, Section B the customer's details and number of dependents, Section C the
  witness and "Confirmed By SunCulture Engineer" name + signature, Section D the price plan.
  A barcode sticker near the top usually carries the device serial (15 digits starting 86).
- CUSTOMER_PHOTO / ALT_PHOTO: should show the customer standing next to the installed
  appliance (the PUE: water pump, pipes/hose, water tank, solar panel connected to the pump).
"""

YN = {"type": "string", "enum": ["yes", "no", "unclear"]}
S = {"type": "string"}


def _obj(props):
    return {"type": "object", "properties": props, "required": list(props), "additionalProperties": False}


PHOTO_SCHEMA = _obj({
    "person_present": YN,
    "appliance_visible": YN,
    "person_next_to_appliance": YN,
    "what_is_shown": S,
    "is_document_photo": YN,
    "serial_numbers_visible": S,
    "date_stamp": S,
})
VISION_SCHEMA = _obj({
    "id_card": _obj({
        "side": {"type": "string", "enum": ["front", "back", "both", "not_an_id", "unclear"]},
        "card_type": {"type": "string", "enum": ["national_id_old", "maisha", "refugee", "other", "unclear"]},
        "legible": YN,
        "full_name": S, "id_number": S,
        "sex": {"type": "string", "enum": ["F", "M", ""]},
        "date_of_birth": S,
    }),
    "contract": _obj({
        "is_payg_contract": YN,
        "first_page_visible": YN,
        "legible": YN,
        "customer_name": S, "id_number": S, "agreement_date": S,
        "product_price": S, "deposit_amount": S, "monthly_installment": S, "months": S,
        "number_of_dependents": S,
        "witness_name": S, "witness_relationship": S, "witness_phone": S,
        "engineer_name": S,
        "engineer_signed": YN, "customer_signed": YN,
        "serial_on_sticker": S,
    }),
    "customer_photo": PHOTO_SCHEMA,
    "alt_photo": PHOTO_SCHEMA,
    "notes": S,
})


class FileVisionEngine:
    """Vision facts already extracted (e.g. by a Claude review session) and
    saved as {"sales": {account_id: <VISION_SCHEMA dict>}}."""

    def __init__(self, path):
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        self.source = data.get("source", str(path))
        self.sales = data["sales"]

    def analyse(self, acct, paths):
        return self.sales.get(str(acct))


class VisionEngine:
    def __init__(self, refresh=False):
        import anthropic
        self.anthropic = anthropic
        self.client = anthropic.Anthropic()
        self.refresh = refresh
        (CACHE_DIR / "vision").mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _b64(path):
        im = load_image(path, 1568)
        buf = io.BytesIO()
        im.save(buf, "JPEG", quality=85)
        return base64.standard_b64encode(buf.getvalue()).decode()

    def analyse(self, acct, paths):
        key = hashlib.sha1("|".join(f"{k}={p.name if p else ''}" for k, p in sorted(paths.items())).encode()).hexdigest()[:10]
        cache = CACHE_DIR / "vision" / f"{acct}_{key}.json"
        if cache.exists() and not self.refresh:
            data = json.loads(cache.read_text(encoding="utf-8"))
            if data.get("v") == VISION_VERSION:
                return data
        labels = {"id": "ID", "contract": "CONTRACT", "photo": "CUSTOMER_PHOTO", "alt_photo": "ALT_PHOTO"}
        content = []
        for kind in ("id", "contract", "photo", "alt_photo"):
            p = paths.get(kind)
            content.append({"type": "text", "text": f"{labels[kind]}:" + ("" if p else " (no photo)")})
            if p:
                content.append({"type": "image", "source": {"type": "base64", "media_type": "image/jpeg",
                                                             "data": self._b64(p)}})
        content.append({"type": "text", "text": "Extract the facts. For a missing photo fill its fields with empty/unclear."})
        try:
            resp = self.client.beta.messages.create(
                model=VISION_MODEL,
                max_tokens=16000,
                betas=["server-side-fallback-2026-07-01"],
                fallbacks="default",
                output_config={"effort": "medium",
                               "format": {"type": "json_schema", "schema": VISION_SCHEMA}},
                system=VISION_PROMPT,
                messages=[{"role": "user", "content": content}],
            )
        except self.anthropic.RateLimitError:
            time.sleep(30)
            return self.analyse(acct, paths)
        except self.anthropic.APIStatusError as e:
            print(f"    vision API error {e.status_code}: {e.message}")
            return None
        except self.anthropic.APIConnectionError as e:
            print(f"    vision connection error: {e}")
            return None
        if resp.stop_reason == "refusal":
            print("    vision request declined")
            return None
        text = next((b.text for b in resp.content if b.type == "text"), "")
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            print("    vision returned unparseable output")
            return None
        data["v"] = VISION_VERSION
        cache.write_text(json.dumps(data, indent=1), encoding="utf-8")
        return data


# ======================================================== source mapping ===

def backoffice_to_template(b, clasp, spec):
    """Map a backoffice export row onto CLASP template columns (used when the
    sale is not in the submitted file)."""
    gps = to_str(b.get("gps"))
    m = re.findall(r"([\d.]+)\D*?([NSEW])", gps)
    if len(m) == 2:
        lat = float(m[0][0]) * (-1 if m[0][1] == "S" else 1)
        lon = float(m[1][0]) * (-1 if m[1][1] == "W" else 1)
        gps = f"{lat}, {lon}"
    tokens = to_str(b.get("customer_name")).split()
    plan = to_str(b.get("payplan_name"))
    model_code = re.match(r"[A-Za-z0-9+]+(?:\([\d.]+\))?", plan)
    payg = to_str(b.get("accountType")).upper() == "PAYG"
    return {
        "customer_firstname": tokens[0] if tokens else "",
        "customer_surname": " ".join(tokens[1:2]),
        "customer_category": to_str(b.get("customerType")),
        "business_name": "Farmer",
        "identification_type": "National ID",
        "identification_number": to_str(b.get("identification_number")),
        "identification_image": to_str(b.get("national_id_pic")),
        "gender": to_str(b.get("Gender")),
        "phone": to_str(b.get("phoneNumber")),
        "spoken_language": "English/Kiswahili",
        "household_size": to_str(b.get("Number_of Household Members")),
        "country": to_str(b.get("companyRegion")),
        "location_area_1": to_str(b.get("region")),
        "location_area_2": to_str(b.get("county")),
        "location_area_3": to_str(b.get("town")),
        "gps_location": gps,
        "installation_at_customer_location": "true",
        "manufacturer": "SunCulture",
        "model": model_code.group(0) if model_code else to_str(b.get("product")),
        "serial_number": to_str(b.get("deviceId")),
        "warranty_months": "24",
        "purchase_date": to_str(b.get("sale_date")),
        "product_price_full": to_str(b.get("total_price")),
        "payment_plan_category": "other" if payg else "upfront",
        "payment_plan_final_payment_date": to_str(b.get("last_payment_date")) if payg else "",
        "payment_plan_amount_down_payment": to_str(b.get("downpayment_amount")) if payg else "",
        "payment_plan_installment_amount": to_str(b.get("installment_amount")) if payg else "",
        "payment_plan_category_detailed": "paygo" if payg else "",
        "payment_plan_agreement_signed": "true",
        "seller_agent_external_id": to_str(b.get("employee_id")),
        "account_external_id": to_str(b.get("account_id")),
        "contract_photo": to_str(b.get("payg_contract1")),
        "customer_photo": to_str(b.get("picture_client")),
        "customer_consent": "true",
        "customer_whatsapp_registration": "false",
    }


def approved_prices(submitted_df):
    """(model -> set of prices) seen in the submitted / approved file."""
    out = {}
    if submitted_df is None:
        return out
    for _, r in submitted_df.iterrows():
        out.setdefault(to_str(r.get("model")), set()).add(parse_money(r.get("product_price_full")))
    return out


def plan_months(plan_name):
    m = re.search(r"(\d+)\s*months", to_str(plan_name), re.I)
    return int(m.group(1)) if m else None


# ============================================================ evidence =====

class Evidence:
    """All facts about one sale, from every source, with where each came from."""

    def __init__(self, acct, b, s, local, vision):
        self.acct, self.b, self.s = acct, b, s
        self.local = local                  # kind -> local analysis dict (or None)
        self.v = vision or {}
        self.has_vision = bool(vision)
        sname = f"{s.get('customer_firstname', '')} {s.get('customer_surname', '')}".strip()
        self.sheet_name = sname
        self.sheet_id = norm_digits(s.get("identification_number"))
        price = parse_money(s.get("product_price_full"))
        self.idf = id_facts_from_ocr(local["id"]["ocr"], self.sheet_id) \
            if local.get("id") and local["id"].get("ocr") is not None else None
        self.cf = contract_facts_from_ocr(local["contract"]["ocr"], self.sheet_id, sname, price) \
            if local.get("contract") and local["contract"].get("ocr") is not None else None
        self.pf = photo_facts_from_local(local["photo"]) if local.get("photo") else None
        self.af = photo_facts_from_local(local["alt_photo"]) if local.get("alt_photo") else None

    # -- vision shortcuts
    def vid(self, k):
        return to_str(self.v.get("id_card", {}).get(k))

    def vc(self, k):
        return to_str(self.v.get("contract", {}).get(k))

    def vp(self, k, which="customer_photo"):
        return to_str(self.v.get(which, {}).get(k))

    # -- merged facts: list of (value, source), best source first
    def id_names(self):
        out = []
        if self.vid("full_name"):
            out.append((self.vid("full_name"), "vision"))
        if self.idf and self.idf["name"]:
            out.append((self.idf["name"], "ocr"))
        return out

    def id_numbers(self):
        out = []
        if self.idf and self.idf["id_number"] == self.sheet_id and self.sheet_id:
            out.append((self.sheet_id, "ocr"))
        if norm_digits(self.vid("id_number")):
            out.append((norm_digits(self.vid("id_number")), "vision"))
        if self.idf and self.idf["id_number"] and self.idf["id_number"] != self.sheet_id:
            out.append((self.idf["id_number"], "ocr"))
        return out

    def id_side(self):
        side = self.vid("side")
        if side and side != "unclear":
            return side, "vision"
        if self.idf:
            return self.idf["side"], "ocr"
        return "", ""

    def id_sex(self):
        if self.vid("sex"):
            return self.vid("sex"), "vision"
        if self.idf and self.idf["sex"]:
            return self.idf["sex"], "ocr"
        return "", ""

    def id_dob(self):
        d = parse_date(self.vid("date_of_birth"))
        if d:
            return d, "vision"
        m = re.fullmatch(r"\s*(19|20)(\d\d)\s*", self.vid("date_of_birth"))
        if m:  # year only on the card (e.g. "1971"); mid-year keeps the error within 1
            return date(int(m.group(1) + m.group(2)), 7, 1), "vision"
        if self.has_vision and self.vid("side") in ("front", "both"):
            return None, ""  # vision saw the card; OCR dates there are often the issue date
        if self.idf and self.idf["dob"]:
            return date.fromisoformat(self.idf["dob"]), "ocr"
        return None, ""

    def contract_dates(self):
        out = []
        d = parse_date(self.vc("agreement_date"))
        if d:
            out.append((d, "vision"))
        if self.cf:
            out += [(date.fromisoformat(x), "ocr") for x in self.cf["dates"]]
        return out

    def serials_seen(self):
        out = []
        for txt, src in [(self.vc("serial_on_sticker"), "vision: contract sticker"),
                         (self.vp("serial_numbers_visible"), "vision: customer photo")]:
            out += [(x, src) for x in re.findall(r"\d{10,16}", re.sub(r"[\s*\-]", "", txt))]
        if self.cf:
            out += [(x, "ocr: contract") for x in self.cf["serials"]]
        if self.pf:
            out += [(x, "ocr: customer photo") for x in self.pf["serials"]]
        return out

    def photo_ok(self, which):
        """(has_person, has_appliance, source, description) for photo or alt_photo."""
        key = "customer_photo" if which == "photo" else "alt_photo"
        facts = self.pf if which == "photo" else self.af
        if self.has_vision and self.vp("person_present", key):
            return (self.vp("person_present", key), self.vp("person_next_to_appliance", key) if
                    self.vp("person_present", key) == "yes" else self.vp("appliance_visible", key),
                    "vision", self.vp("what_is_shown", key))
        if facts is None:
            return ("", "", "", "")
        if facts["is_document"]:
            return ("no", "no", "local", f"photo of a document ({facts['document_text_hits']} ID/contract labels read)")
        if facts["faces"] == 0:
            return ("no", "unclear", "local", "no person detected")
        return ("yes", "unclear", "local", f"{facts['faces']} face(s) detected; appliance not checked")


def duplicate_pairs(local_by_acct):
    """Same picture used twice - within a sale or across sales."""
    items = [(acct, kind, d["dhash"]) for acct, kinds in local_by_acct.items()
             for kind, d in kinds.items() if d]
    dups = {}
    for i in range(len(items)):
        for j in range(i + 1, len(items)):
            a, b = items[i], items[j]
            if hamming(a[2], b[2]) <= DUPLICATE_HASH_BITS:
                if a[0] == b[0] and {a[1], b[1]} == {"photo", "alt_photo"}:
                    continue
                dups.setdefault(a[0], []).append((a[1], b[0], b[1]))
                dups.setdefault(b[0], []).append((b[1], a[0], a[1]))
    return dups


# =============================================================== claims ====

def classify_comment(comment):
    c = to_str(comment).lower()
    if not c:
        return ["NO_REASON"]
    found = [cat for cat, rx in CLAIM_RULES if re.search(rx, c)]
    return found or ["OTHER"]


def verdict(cat, verdict_, evidence, source="", fix=None):
    return {"claim": cat, "verdict": verdict_, "evidence": evidence, "source": source,
            "action": CLAIM_ACTIONS.get(cat, ""), "fix": fix}


def check_claim(cat, E, dups):
    s, b = E.s, E.b

    if cat == "PUE_PHOTO":
        if not s.get("customer_photo"):
            return verdict(cat, "CONFIRMED", "No customer photo was submitted", "data")
        person, near, src, desc = E.photo_ok("photo")
        dup = [d for d in dups.get(E.acct, []) if d[0] == "photo"]
        if dup:
            return verdict(cat, "CONFIRMED", f"Submitted customer photo is the same picture as {dup[0][1]} {dup[0][2]}", "image hash")
        if person == "yes" and near == "yes":
            return verdict(cat, "DISPUTED", f"Customer photo shows the customer next to the appliance: {desc}", src)
        if person in ("no",) or near == "no":
            return verdict(cat, "CONFIRMED", f"Submitted customer photo: {desc}", src)
        return verdict(cat, "UNVERIFIED", f"Submitted customer photo: {desc}", src)

    if cat == "HOUSEHOLD":
        hh = to_str(s.get("household_size"))
        dep = E.vc("number_of_dependents")
        extra = f"; contract says {dep} dependent(s)" if dep else ""
        if hh in ("", "0"):
            return verdict(cat, "CONFIRMED", f"household_size submitted as {hh or 'blank'}{extra}", "data")
        return verdict(cat, "DISPUTED", f"household_size submitted as {hh}{extra}", "data")

    if cat == "CONTRACT_MISSING":
        if not s.get("contract_photo"):
            return verdict(cat, "CONFIRMED", "No contract photo was submitted", "data")
        if E.has_vision and E.vc("legible") == "no":
            return verdict(cat, "CONFIRMED", "A contract photo was attached but it is unreadable", "vision")
        if E.has_vision and E.vc("first_page_visible") in ("yes", "no"):
            first = E.vc("first_page_visible")
            return verdict(cat, "DISPUTED" if first == "yes" else "CONFIRMED",
                           f"Contract first page visible: {first}", "vision")
        if E.cf:
            if E.cf["header"] and E.cf["anchors"] >= 6:
                return verdict(cat, "DISPUTED", f"Contract first page found (form title + {E.cf['anchors']} printed labels read)", "ocr")
            if E.cf["anchors"] <= 2 and not E.cf["header"]:
                return verdict(cat, "CONFIRMED", f"Contract photo does not show the form's first page ({E.cf['anchors']} labels read)", "ocr")
        return verdict(cat, "UNVERIFIED", "Could not tell which page is shown", "ocr")

    if cat in ("CONTRACT_ILLEGIBLE", "ID_ILLEGIBLE"):
        kind = "contract" if cat == "CONTRACT_ILLEGIBLE" else "id"
        loc = E.local.get(kind)
        if not loc:
            return verdict(cat, "CONFIRMED", f"No {kind} photo", "data")
        metrics = f"sharpness {loc['sharpness']}, brightness {loc['brightness']}, glare {loc['glare']:.0%}"
        leg = E.vc("legible") if kind == "contract" else E.vid("legible")
        if E.has_vision and leg in ("yes", "no"):
            return verdict(cat, "DISPUTED" if leg == "yes" else "CONFIRMED",
                           f"Vision says legible: {leg} ({metrics})", "vision")
        if kind == "contract" and E.cf:
            read = [x for x, ok in [("ID number", E.cf["id_found"]), ("name", E.cf["name_score"] >= 85),
                                    ("price", E.cf["price_seen"])] if ok]
            if read:
                return verdict(cat, "DISPUTED", f"OCR could read the handwritten {', '.join(read)} ({metrics})", "ocr")
            if E.cf["anchors"] < 4:
                return verdict(cat, "CONFIRMED", f"Even the printed form labels are unreadable ({E.cf['anchors']} read; {metrics})", "ocr")
            return verdict(cat, "UNVERIFIED", f"Printed form readable ({E.cf['anchors']} labels) but handwriting not machine-readable ({metrics})", "ocr")
        if kind == "id" and E.idf:
            if E.idf["id_number"] == E.sheet_id and E.idf["name"]:
                return verdict(cat, "DISPUTED", f"OCR read ID number {E.sheet_id} and name '{E.idf['name']}' ({metrics})", "ocr")
            if E.idf["front_score"] < 2 and not E.idf["id_number"]:
                return verdict(cat, "CONFIRMED", f"Card text unreadable ({metrics})", "ocr")
        return verdict(cat, "UNVERIFIED", metrics, "metrics")

    if cat == "ID_FRONT":
        side, src = E.id_side()
        if side in ("front", "both"):
            return verdict(cat, "DISPUTED", f"ID photo shows the front side", src)
        if side == "back":
            return verdict(cat, "CONFIRMED", "ID photo shows the BACK of the card", src)
        if side == "not_an_id":
            return verdict(cat, "CONFIRMED", "ID photo does not show an ID card", src)
        return verdict(cat, "UNVERIFIED", f"Could not tell which side (side={side or 'n/a'})", src)

    if cat == "DATE":
        pd_ = parse_date(s.get("purchase_date"))
        found = E.contract_dates()
        if not found or not pd_:
            return verdict(cat, "UNVERIFIED", f"purchase_date {pd_}; no date read from the agreement", "ocr")
        best = found[0]
        stamp = f"; photo stamp {', '.join(E.pf['stamp_dates'])}" if E.pf and E.pf["stamp_dates"] else ""
        if best[1] == "vision":
            ok = best[0] == pd_
            ev = f"purchase_date {pd_}, agreement dated {best[0]}{stamp}"
            return verdict(cat, "DISPUTED" if ok else "CONFIRMED", ev, "vision",
                           fix=None if ok else ("purchase_date", best[0].isoformat(), "vision"))
        # OCR dates may include the handwritten date of birth, so only a match counts
        listed = ", ".join(sorted({d.isoformat() for d, _ in found}))
        if any(d == pd_ for d, _ in found):
            return verdict(cat, "DISPUTED", f"purchase_date {pd_} is written on the agreement (dates read: {listed}){stamp}", "ocr")
        return verdict(cat, "UNVERIFIED", f"purchase_date {pd_}; dates read from agreement: {listed}{stamp}", "ocr")

    if cat == "PRICE":
        sp = parse_money(s.get("product_price_full"))
        bp = parse_money(b.get("total_price"))
        cp = parse_money(E.vc("product_price"))
        ev = f"submitted {money(sp)}, backoffice {money(bp)}"
        if cp:
            ev += f", agreement {money(cp)}"
            return verdict(cat, "DISPUTED" if cp == sp else "CONFIRMED", ev, "vision",
                           fix=None if cp == sp else ("product_price_full", str(cp), "vision"))
        if E.cf and E.cf["price_seen"]:
            return verdict(cat, "DISPUTED", ev + f", {money(sp)} found on the agreement", "ocr")
        if sp != bp:
            return verdict(cat, "CONFIRMED", ev + " (submission differs from backoffice)", "data")
        return verdict(cat, "UNVERIFIED", ev + "; price on agreement not read", "ocr")

    if cat == "NAME":
        names = E.id_names()
        if not names:
            return verdict(cat, "UNVERIFIED", f"Name on ID not read; submitted '{E.sheet_name}'", "ocr")
        doc, src = names[0]
        bad = compare_names(E.sheet_name, doc)
        if bad:
            diff = "; ".join(f"{a} vs {c}" for a, c, _ in bad)
            return verdict(cat, "CONFIRMED", f"Submitted '{E.sheet_name}', ID says '{doc}' ({diff})", src,
                           fix=("name", doc, src))
        return verdict(cat, "DISPUTED", f"Submitted '{E.sheet_name}' matches ID '{doc}'", src)

    if cat == "ID_CONTRACT":
        cn, ci = E.vc("customer_name"), norm_digits(E.vc("id_number"))
        id_name = E.id_names()[0][0] if E.id_names() else E.sheet_name
        if E.has_vision and (cn or ci):
            probs = []
            if cn and compare_names(cn, id_name):
                probs.append(f"agreement name '{cn}' vs ID '{id_name}'")
            if ci and ci != E.sheet_id:
                probs.append(f"agreement ID no. {ci} vs {E.sheet_id}")
            return verdict(cat, "CONFIRMED" if probs else "DISPUTED",
                           "; ".join(probs) or f"Agreement '{cn}' / {ci} matches the ID", "vision")
        if E.cf and E.cf["id_found"] and E.cf["name_score"] >= 85:
            return verdict(cat, "DISPUTED", f"ID number and name ({E.cf['name_score']}%) found on agreement", "ocr")
        return verdict(cat, "UNVERIFIED",
                       f"Agreement handwriting not read (ID no. found: {E.cf['id_found'] if E.cf else 'n/a'}, "
                       f"name match {E.cf['name_score'] if E.cf else 'n/a'}%)", "ocr")

    if cat == "SERIAL":
        serial = norm_digits(s.get("serial_number"))
        seen = E.serials_seen()
        if not seen:
            return verdict(cat, "UNVERIFIED", f"serial_number {serial}; no serial read from the photos", "ocr")
        match = [x for x in seen if x[0] == serial or (len(x[0]) == len(serial) and fuzz.ratio(x[0], serial) >= 93)]
        photo = [x for x in seen if "photo" in x[1]]
        listing = ", ".join(f"{v} ({src})" for v, src in seen)
        if photo and not [x for x in match if "photo" in x[1]]:
            return verdict(cat, "CONFIRMED", f"serial_number {serial}; photo shows {listing}", photo[0][1])
        if match:
            return verdict(cat, "DISPUTED", f"serial_number {serial} found: {listing}", match[0][1])
        return verdict(cat, "CONFIRMED", f"serial_number {serial}; documents show {listing}", seen[0][1])

    if cat == "NOT_SIGNED":
        signed = E.vc("engineer_signed")
        if E.has_vision and signed in ("yes", "no"):
            return verdict(cat, "DISPUTED" if signed == "yes" else "CONFIRMED",
                           f"Engineer signature present: {signed} (engineer '{E.vc('engineer_name')}')", "vision")
        return verdict(cat, "UNVERIFIED", "Signatures need vision or a person to check", "")

    if cat == "NO_REASON":
        return verdict(cat, "UNVERIFIED", "Rejected without a comment", "data")
    return verdict(cat, "UNVERIFIED", "Comment not recognised by the rules", "")


# ======================================================== extra checks =====

def extra_issues(E, dups, prices):
    """Problems found independently of the reviewer's comment."""
    s, b = E.s, E.b
    out = []

    def add(code, sev, msg):
        out.append({"code": code, "severity": sev, "message": msg})

    # submission vs backoffice
    bo_tokens = name_tokens(b.get("customer_name"))
    sub_tokens = name_tokens(E.sheet_name)
    missing = [t for t in sub_tokens if not bo_tokens or max(fuzz.ratio(t, x) for x in bo_tokens) < NAME_TOKEN_MATCH]
    if missing:
        add("SUBMITTED_NAME_NOT_IN_BACKOFFICE", "error",
            f"Submitted '{E.sheet_name}' but backoffice name is '{to_str(b.get('customer_name'))}'")
    pairs = [
        ("identification_number", "identification_number", norm_digits),
        ("serial_number", "deviceId", norm_digits),
        ("product_price_full", "total_price", parse_money),
        ("household_size", "Number_of Household Members", lambda v: parse_money(v) or 0),
        ("phone", "phoneNumber", norm_digits),
        ("seller_agent_external_id", "employee_id", norm_digits),
    ]
    for scol, bcol, fn in pairs:
        if to_str(b.get(bcol)) == "" and scol != "household_size":
            continue
        sv, bv = fn(s.get(scol)), fn(b.get(bcol))
        if sv != bv:
            add(f"SUBMITTED_{scol.upper()}_DIFFERS", "warning", f"{scol}: submitted {sv}, backoffice {bv}")
    sdate, bdate = parse_date(s.get("purchase_date")), parse_date(to_str(b.get("sale_date")))
    if sdate and bdate and sdate != bdate:
        add("SUBMITTED_PURCHASE_DATE_DIFFERS", "warning", f"purchase_date: submitted {sdate}, backoffice sale_date {bdate}")
    sg = to_str(s.get("gender"))[:1].upper()
    if sg and sg != to_str(b.get("Gender"))[:1].upper():
        add("SUBMITTED_GENDER_DIFFERS", "warning", f"gender: submitted {sg}, backoffice {to_str(b.get('Gender'))}")

    # documents vs submission
    names = E.id_names()
    if names:
        bad = compare_names(E.sheet_name, names[0][0])
        if bad:
            add("ID_NAME_MISMATCH", "error", f"Submitted '{E.sheet_name}', ID says '{names[0][0]}' ({names[0][1]})")
    nums = E.id_numbers()
    if nums and not any(v == E.sheet_id for v, _ in nums):
        v, src = nums[0]
        if src == "vision" or (E.idf and E.idf["id_number"]):
            add("ID_NUMBER_MISMATCH", "error", f"identification_number {E.sheet_id}, ID card shows {v} ({src})")
    elif not nums and E.idf is not None and E.idf["side"] == "front":
        add("ID_NUMBER_NOT_FOUND", "info", f"{E.sheet_id} not found on the ID photo by OCR")
    sex, src = E.id_sex()
    if sex and sg and sex != sg:
        add("ID_GENDER_MISMATCH", "error", f"gender {sg}, ID says {sex} ({src})")
    side, src = E.id_side()
    if side == "back":
        add("ID_BACK_SIDE", "error", f"ID photo is the back of the card ({src})")
    refugee = E.vid("card_type") == "refugee" or (E.idf and E.idf["refugee"])
    if refugee and to_str(s.get("identification_type")) != "Refugee ID":
        add("REFUGEE_ID_AS_NATIONAL", "error", f"ID photo is a refugee ID but identification_type is '{to_str(s.get('identification_type'))}'")
    sid = E.sheet_id
    if not (6 <= len(sid) <= 9):
        add("ID_NUMBER_FORMAT", "error", f"identification_number '{sid}' has {len(sid)} digits")
    dob, src = E.id_dob()
    age = parse_money(s.get("age"))
    if dob and age:
        ref = parse_date(s.get("purchase_date")) or date.today()
        real = ref.year - dob.year - ((ref.month, ref.day) < (dob.month, dob.day))
        if abs(real - age) > 1:
            add("AGE_MISMATCH", "warning", f"age {age}, ID date of birth {dob} gives {real} ({src})")

    # contract
    if E.has_vision:
        cn, ci = E.vc("customer_name"), norm_digits(E.vc("id_number"))
        if cn and compare_names(cn, names[0][0] if names else E.sheet_name):
            add("CONTRACT_NAME_MISMATCH", "error", f"Agreement name '{cn}' vs '{names[0][0] if names else E.sheet_name}'")
        if ci and ci != sid:
            add("CONTRACT_ID_MISMATCH", "error", f"Agreement ID no. {ci} vs {sid}")
        if E.vc("engineer_signed") == "no":
            add("CONTRACT_NOT_SIGNED", "error", "No SunCulture engineer signature on the agreement")
        if E.vc("legible") == "no":
            add("CONTRACT_ILLEGIBLE", "error", "Agreement is not legible")
        if E.vid("legible") == "no":
            add("ID_ILLEGIBLE", "error", "ID is not legible")
        if E.vc("first_page_visible") == "no":
            add("CONTRACT_NOT_FIRST_PAGE", "error", "Agreement photo does not show the first page")
        cd = parse_date(E.vc("agreement_date"))
        if cd and sdate and cd != sdate:
            add("CONTRACT_DATE_MISMATCH", "error", f"purchase_date {sdate}, agreement dated {cd}")
        cp = parse_money(E.vc("product_price"))
        sp = parse_money(s.get("product_price_full"))
        if cp and sp and cp != sp:
            add("CONTRACT_PRICE_MISMATCH", "error", f"product_price_full {money(sp)}, agreement {money(cp)}")
        dep = parse_money(E.vc("number_of_dependents"))
        hh = parse_money(s.get("household_size")) or 0
        if dep and hh == 0:
            add("HOUSEHOLD_VS_DEPENDENTS", "error", f"household_size 0 but agreement lists {dep} dependent(s)")
        elif dep and hh and dep != hh:
            add("HOUSEHOLD_VS_DEPENDENTS", "warning", f"household_size {hh} but agreement lists {dep} dependent(s)")
        # agreement made out to somebody else entirely
        if cn and ci and ci != sid and compare_names(cn, E.sheet_name) and \
                len(compare_names(cn, E.sheet_name)) == len(name_tokens(E.sheet_name)):
            add("CONTRACT_WRONG_CUSTOMER", "error", f"Agreement is for '{cn}' (ID {ci}), not this customer")
        if E.vc("is_payg_contract") == "yes" and E.vc("legible") != "no" and E.vc("first_page_visible") == "yes" \
                and not any(E.vc(k) for k in ("product_price", "deposit_amount", "monthly_installment")):
            add("CONTRACT_SECTION_D_BLANK", "error", "Agreement Section D (price, deposit, installments) is blank")
        dep_c, inst_c = parse_money(E.vc("deposit_amount")), parse_money(E.vc("monthly_installment"))
        dp_s, inst_s = parse_money(s.get("payment_plan_amount_down_payment")), parse_money(s.get("payment_plan_installment_amount"))
        plan = [f"deposit {money(dp_s)} vs agreement {money(dep_c)}" for _ in [0] if dep_c and dp_s and dep_c != dp_s] + \
               [f"installment {money(inst_s)} vs agreement {money(inst_c)}" for _ in [0] if inst_c and inst_s and inst_c != inst_s]
        if plan:
            add("CONTRACT_PLAN_MISMATCH", "error", "; ".join(plan))
        if not cd and E.vc("is_payg_contract") == "yes" and E.vc("legible") != "no" and E.vc("first_page_visible") == "yes":
            add("CONTRACT_DATE_BLANK", "warning", "Agreement date (Section A) is blank")
        if E.vp("is_document_photo", "alt_photo") == "yes" and re.search(r"use (this )?as the id photo", E.vp("what_is_shown", "alt_photo").lower()):
            add("ID_FRONT_IN_PICTURE_CLIENT", "info", "backoffice picture_client is a clear photo of the ID front - can replace identification_image")
        if E.vc("is_payg_contract") == "yes" and E.vc("legible") != "no" and E.vc("first_page_visible") == "yes"                 and not E.vc("product_price") and any(E.vc(k) for k in ("deposit_amount", "monthly_installment")):
            add("CONTRACT_PRICE_BLANK", "error", "Product Price Amount on the agreement is blank")
        if E.v.get("hold"):
            add("MANUAL_HOLD", "error", E.v["hold"])
        if E.v.get("notes"):
            add("REVIEWER_NOTE", "info", E.v["notes"])
    elif E.cf is not None and E.cf["anchors"] < 4 and not E.cf["header"]:
        add("CONTRACT_ILLEGIBLE", "warning", f"OCR read only {E.cf['anchors']} printed labels on the agreement")
    serial = norm_digits(s.get("serial_number"))
    photo_serials = [v for v, src in E.serials_seen() if len(v) == 15 and v.startswith("86")]
    if photo_serials and serial not in photo_serials and not any(fuzz.ratio(v, serial) >= 93 for v in photo_serials):
        add("SERIAL_MISMATCH", "error", f"serial_number {serial}, documents show {', '.join(sorted(set(photo_serials)))}")

    # photos
    person, near, src, desc = E.photo_ok("photo")
    if person == "no" or near == "no":
        add("PHOTO_NO_CUSTOMER", "error", f"Submitted customer photo: {desc} ({src})")
    for kind, other_acct, other_kind in dups.get(E.acct, []):
        where = "this sale's" if other_acct == E.acct else f"account {other_acct}'s"
        if kind == "alt_photo" or (other_acct == E.acct and other_kind == "alt_photo"):
            # backoffice picture_client is not submitted; reported once, as info
            if kind == "alt_photo":
                add("PICTURE_CLIENT_IS_COPY", "info",
                    f"backoffice picture_client is the same picture as {where} {other_kind} photo - no usable customer photo")
            continue
        add("DUPLICATE_IMAGE", "error", f"{kind} photo is the same picture as {where} {other_kind} photo")
    if E.pf and E.pf["stamp_dates"] and sdate:
        early = [d for d in E.pf["stamp_dates"] if date.fromisoformat(d) < sdate]
        if early:
            add("PHOTO_BEFORE_SALE", "warning", f"customer photo stamped {', '.join(early)}, sale {sdate}")

    # data rules
    hh = to_str(s.get("household_size"))
    if hh in ("", "0"):
        add("HOUSEHOLD_ZERO", "warning", f"household_size is {hh or 'blank'}")
    months = plan_months(b.get("payplan_name"))
    dp, inst, tot = (parse_money(b.get(c)) for c in ("downpayment_amount", "installment_amount", "total_price"))
    if months and dp is not None and inst is not None and tot and dp + inst * months != tot:
        add("PLAN_ARITHMETIC", "warning", f"{money(dp)} + {money(inst)} x {months} = {money(dp + inst * months)}, total_price {money(tot)}")
    model = to_str(s.get("model"))
    sp = parse_money(s.get("product_price_full"))
    if prices.get(model) and sp not in prices[model]:
        add("PRICE_NOT_SEEN_FOR_MODEL", "info", f"{money(sp)} never used for '{model}' in the submitted file")
    return out


# ================================================================ fixes ====

def propose_fixes(E, claims, issues, dups):
    """Corrections backed by the documents. Each: (column, new, source, verified)."""
    s = E.s
    fixes = []
    seen_cols = set()

    def add(col, new, src, verified, why):
        if col in seen_cols or to_str(new) == to_str(s.get(col)):
            return
        seen_cols.add(col)
        fixes.append({"column": col, "old": to_str(s.get(col)), "new": to_str(new),
                      "source": src, "verified": verified, "why": why})

    names = E.id_names()
    name_problem = any(c["claim"] == "NAME" and c["verdict"] == "CONFIRMED" for c in claims) or \
        any(i["code"] == "ID_NAME_MISMATCH" for i in issues)
    if names and name_problem:
        toks = names[0][0].split()
        if len(toks) >= 2:
            # Kenyan old ID: FIRST MIDDLE SURNAME; CLASP wants first + family name
            add("customer_firstname", string.capwords(toks[0].lower()), names[0][1], names[0][1] == "vision", "name as on ID")
            add("customer_surname", string.capwords(toks[-1].lower()), names[0][1], names[0][1] == "vision", "family name as on ID")

    sex, src = E.id_sex()
    if sex and to_str(s.get("gender"))[:1].upper() != sex:
        add("gender", sex, src, src == "vision", "sex as on ID")

    if any(i["code"] == "REFUGEE_ID_AS_NATIONAL" for i in issues):
        add("identification_type", "Refugee ID", "vision" if E.has_vision else "ocr", True, "card is a refugee ID")

    dob, src = E.id_dob()
    if dob and src == "vision" and any(i["code"] == "AGE_MISMATCH" for i in issues):
        ref = parse_date(s.get("purchase_date")) or date.today()
        add("age", ref.year - dob.year - ((ref.month, ref.day) < (dob.month, dob.day)), src, True, "age from ID date of birth")
    elif dob and not to_str(s.get("age")):
        ref = parse_date(s.get("purchase_date")) or date.today()
        add("age", ref.year - dob.year - ((ref.month, ref.day) < (dob.month, dob.day)), src, True, "age from ID date of birth")

    for c in claims:
        if c.get("fix") and c["verdict"] == "CONFIRMED":
            col, new, src = c["fix"]
            if col != "name":
                add(col, new, src, src == "vision", f"{c['claim']} claim")

    cd = parse_date(E.vc("agreement_date"))
    if cd and any(i["code"] == "CONTRACT_DATE_MISMATCH" for i in issues):
        add("purchase_date", cd.isoformat(), "vision", True, "date written on the agreement (Section A)")

    dep = parse_money(E.vc("number_of_dependents"))
    if dep and to_str(s.get("household_size")) in ("", "0"):
        add("household_size", dep, "vision", False, "dependents listed on the agreement - confirm with customer")

    if E.has_vision:
        for col, key in [("alternative_contact_name", "witness_name"),
                         ("alternative_contact_relation", "witness_relationship"),
                         ("alternative_contact_phone", "witness_phone")]:
            if not to_str(s.get(col)) and E.vc(key):
                add(col, E.vc(key), "vision", True, "witness on the agreement")

    if any(i["code"] == "ID_FRONT_IN_PICTURE_CLIENT" for i in issues) and to_str(E.b.get("picture_client")):
        add("identification_image", to_str(E.b.get("picture_client")), "vision", True,
            "backoffice picture_client is a clear photo of the ID front")

    # Customer photo: the submitted one has no customer, the backoffice
    # picture_client may be the right picture.
    person, near, _, _ = E.photo_ok("photo")
    alt_url = to_str(E.b.get("picture_client"))
    alt_is_copy = any(k == "alt_photo" for k, _, _ in dups.get(E.acct, []))
    if (person == "no" or near == "no") and alt_url and not alt_is_copy \
            and alt_url != to_str(s.get("customer_photo")):
        ap, anear, asrc, adesc = E.photo_ok("alt_photo")
        if ap == "yes" and anear != "no":
            add("customer_photo", alt_url, f"backoffice picture_client ({asrc})", anear == "yes",
                f"backoffice picture_client: {adesc}")
    return fixes


# ================================================================= main ====

def main():
    ap = argparse.ArgumentParser(description="Check CLASP rejection comments against our data and documents.")
    ap.add_argument("--input", default=str(DEFAULT_INPUT), help="rejected sales export (.xlsx/.csv)")
    ap.add_argument("--submitted", default=str(DEFAULT_SUBMITTED), help="what was submitted to CLASP (.xlsx/.csv); '' to skip")
    ap.add_argument("--template", default=str(DEFAULT_TEMPLATE))
    ap.add_argument("--out-dir", default=str(HERE))
    ap.add_argument("--no-ocr", action="store_true", help="skip OCR (faces/metrics still run)")
    ap.add_argument("--no-images", action="store_true", help="data checks only, no downloads")
    vis = ap.add_mutually_exclusive_group()
    vis.add_argument("--vision", action="store_true", help="force Claude vision on")
    vis.add_argument("--no-vision", action="store_true", help="never call Claude vision")
    ap.add_argument("--vision-file", default=str(HERE / "vision_facts.json"),
                    help="pre-extracted vision facts (used instead of the API when present)")
    ap.add_argument("--no-fixes", action="store_true", help="do not apply document-backed fixes to the CLASP files")
    ap.add_argument("--only", help="comma-separated account ids")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--refresh", action="store_true", help="ignore cached OCR / vision results")
    args = ap.parse_args()

    clasp = load_clasp_sort()
    columns, spec = clasp.load_template(args.template)

    read = lambda p: pd.read_csv(p) if str(p).lower().endswith(".csv") else pd.read_excel(p)
    bo = read(args.input)
    bo = bo[bo["account_id"].notna()].copy()
    bo["account_id"] = bo["account_id"].map(lambda v: norm_digits(v))
    sub_df = read(args.submitted) if args.submitted and Path(args.submitted).exists() else None
    submitted = {}
    if sub_df is not None:
        for _, r in sub_df.iterrows():
            submitted[norm_digits(r.get("account_external_id"))] = {c: to_str(r.get(c)) for c in columns}
    else:
        print("No submitted file - comparing backoffice data only")
    prices = approved_prices(sub_df)

    if args.only:
        keep = {x.strip() for x in args.only.split(",")}
        bo = bo[bo["account_id"].isin(keep)]
    if args.limit:
        bo = bo.head(args.limit)
    print(f"{len(bo)} rejected sales; {sum(a in submitted for a in bo.account_id)} found in the submitted file")

    rows = []
    for _, b in bo.iterrows():
        acct = b["account_id"]
        s = submitted.get(acct) or backoffice_to_template(b, clasp, spec)
        rows.append((acct, b, s, acct in submitted))

    # ---- images
    IMAGE_DIR.mkdir(exist_ok=True)
    paths = {acct: {} for acct, *_ in rows}
    if not args.no_images:
        jobs = []
        for acct, b, s, _ in rows:
            for kind, (scol, bcol) in IMAGE_KINDS.items():
                url = to_str(s.get(scol)) if scol else to_str(b.get(bcol))
                if url.startswith("http"):
                    jobs.append((acct, kind, url))
        print(f"Downloading {len(jobs)} images (cached)...")
        with ThreadPoolExecutor(DOWNLOAD_WORKERS) as ex:
            results = list(ex.map(lambda j: download(j[2], image_path(*j)), jobs))
        for (acct, kind, _), p in zip(jobs, results):
            if p:
                paths[acct][kind] = p

    local_engine = LocalEngine(use_ocr=not args.no_ocr, refresh=args.refresh) if not args.no_images else None
    use_vision = not args.no_images and not args.no_vision and (args.vision or bool(os.environ.get("ANTHROPIC_API_KEY")))
    vision_engine = None
    if not args.no_vision and args.vision_file and Path(args.vision_file).exists():
        vision_engine = FileVisionEngine(args.vision_file)
        print(f"Vision facts from {Path(args.vision_file).name} ({len(vision_engine.sales)} sales; {vision_engine.source})")
    elif use_vision:
        try:
            vision_engine = VisionEngine(refresh=args.refresh)
            print(f"Claude vision ON ({VISION_MODEL})")
        except Exception as e:
            print(f"Claude vision unavailable ({e}); continuing with local OCR")
    else:
        print("Claude vision OFF (set ANTHROPIC_API_KEY or pass --vision to read handwriting / check appliances)")

    local_by_acct, vision_by_acct = {}, {}
    t0 = time.time()
    for n, (acct, b, s, _) in enumerate(rows, 1):
        local_by_acct[acct] = {}
        if local_engine:
            print(f"[{n}/{len(rows)}] {acct} local analysis", flush=True)
            for kind, p in paths[acct].items():
                local_by_acct[acct][kind] = local_engine.analyse(p, kind)
        if vision_engine and (paths[acct] or isinstance(vision_engine, FileVisionEngine)):
            if not isinstance(vision_engine, FileVisionEngine):
                print(f"[{n}/{len(rows)}] {acct} vision", flush=True)
            vision_by_acct[acct] = vision_engine.analyse(acct, paths[acct])
    dups = duplicate_pairs(local_by_acct)

    # ---- verify
    report, claim_rows, issue_rows, fix_rows, evidence_rows = [], [], [], [], []
    ready, hold, hold_issues = [], [], []
    for acct, b, s, in_sub in rows:
        E = Evidence(acct, b, s, local_by_acct.get(acct, {}), vision_by_acct.get(acct))
        comment = to_str(b.get("rejection comment"))
        claims = [check_claim(cat, E, dups) for cat in classify_comment(comment)]
        issues = extra_issues(E, dups, prices)
        claimed = {c["claim"] for c in claims}
        extra = [i for i in issues if ISSUE_CATEGORY.get(i["code"]) not in claimed]
        fixes = [] if args.no_fixes else propose_fixes(E, claims, issues, dups)

        verdicts = [c["verdict"] for c in claims]
        if claims[0]["claim"] == "NO_REASON":
            status = "NO REASON GIVEN"
        elif "DISPUTED" in verdicts:
            status = "DISPUTED - escalate to CLASP"
        elif all(v == "CONFIRMED" for v in verdicts):
            status = "CONFIRMED"
        elif "CONFIRMED" in verdicts:
            status = "PARTLY CONFIRMED - check the rest"
        else:
            status = "NEEDS MANUAL CHECK"
        errors = [i for i in extra if i["severity"] == "error"]
        discrepancy = "YES" if ("DISPUTED" in verdicts or errors) else "NO"

        name = to_str(b.get("customer_name"))
        report.append({
            "account_id": acct, "customer_name (backoffice)": name,
            "submitted_name": E.sheet_name if in_sub else "(not in submitted file)",
            "rejection_comment": comment,
            "claims": ", ".join(c["claim"] for c in claims),
            "review_status": status,
            "discrepancy_flag": discrepancy,
            "claim_verdicts": " | ".join(f"{c['claim']}: {c['verdict']}" for c in claims),
            "claim_evidence": " | ".join(f"{c['claim']}: {c['evidence']}" for c in claims),
            "extra_issues": " | ".join(f"{i['code']}: {i['message']}" for i in extra),
            "actions": " | ".join(dict.fromkeys(c["action"] for c in claims if c["verdict"] != "DISPUTED")),
            "fixes_applied": " | ".join(f"{f['column']}: '{f['old']}' -> '{f['new']}'" for f in fixes),
            "evidence_source": "vision+ocr" if E.has_vision else ("ocr" if E.cf or E.idf else "data"),
        })
        for c in claims:
            claim_rows.append({"account_id": acct, "customer": name, "comment": comment,
                               **{k: v for k, v in c.items() if k != "fix"}})
        for i in issues:
            issue_rows.append({"account_id": acct, "customer": name, **i,
                               "mentioned_by_reviewer": "yes" if ISSUE_CATEGORY.get(i["code"]) in claimed else "no"})
        for f in fixes:
            fix_rows.append({"account_id": acct, "customer": name, **f})
        ev = {"account_id": acct}
        for k, d in (("id", E.idf), ("contract", E.cf), ("photo", E.pf), ("alt_photo", E.af)):
            for kk, vv in (d or {}).items():
                ev[f"{k}.{kk}"] = json.dumps(vv) if isinstance(vv, (list, dict)) else vv
        for kind, d in E.local.items():
            ev[f"{kind}.sharpness"] = d["sharpness"]
            ev[f"{kind}.ocr_text"] = " | ".join(o["t"] for o in (d.get("ocr") or []))[:3000]
        if E.has_vision:
            for sect in ("id_card", "contract", "customer_photo", "alt_photo"):
                for kk, vv in E.v.get(sect, {}).items():
                    ev[f"vision.{sect}.{kk}"] = vv
            ev["vision.notes"] = E.v.get("notes", "")
        evidence_rows.append(ev)

        # ---- CLASP row
        crow = dict(s)
        for f in fixes:
            crow[f["column"]] = f["new"]
        crow = clasp.clean_row(crow, columns, spec)
        problems = clasp.validate_row(crow, columns, spec)
        unresolved = []
        fixed_cols = {f["column"] for f in fixes if f["verified"]}
        for c in claims:
            if c["verdict"] == "DISPUTED":
                continue
            if c["claim"] == "NAME" and {"customer_firstname", "customer_surname"} & fixed_cols:
                continue
            if c["claim"] == "PUE_PHOTO" and "customer_photo" in fixed_cols:
                continue
            if c["claim"] in ("ID_FRONT", "ID_ILLEGIBLE") and "identification_image" in fixed_cols:
                continue
            if c["fix"] and c["fix"][0] in fixed_cols:
                continue
            unresolved.append((f"claim {c['claim']}", f"{c['verdict']}: {c['evidence']} -> {c['action']}"))
        unresolved += [(f"issue {i['code']}", i["message"]) for i in issues if i["severity"] == "error"
                       and ISSUE_CATEGORY.get(i["code"]) not in claimed
                       and not (FIXED_BY.get(i["code"], set()) & fixed_cols)]
        unresolved += [(f"rule {col}", msg) for col, msg in problems]
        unresolved += [(f"fix {f['column']}", f"unverified fix '{f['new']}' ({f['why']}) - confirm") for f in fixes if not f["verified"]]
        (hold if unresolved else ready).append(crow)
        for what, msg in unresolved:
            hold_issues.append({"account_external_id": acct, "customer": name, "what": what, "problem": msg})

    # ---- write
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    rep = pd.DataFrame(report)
    claims_df = pd.DataFrame(claim_rows)
    summary = build_summary(rep, claims_df, pd.DataFrame(issue_rows), local_by_acct, rows, vision_engine is not None)
    xlsx = out / "Rejected sales - REVIEW CHECK.xlsx"
    with pd.ExcelWriter(xlsx, engine="openpyxl") as w:
        summary.to_excel(w, sheet_name="Summary", index=False)
        rep.to_excel(w, sheet_name="Review Check", index=False)
        claims_df.to_excel(w, sheet_name="Claims", index=False)
        pd.DataFrame(issue_rows or [{}]).to_excel(w, sheet_name="All Issues", index=False)
        pd.DataFrame(fix_rows or [{}]).to_excel(w, sheet_name="Fixes", index=False)
        pd.DataFrame(evidence_rows).to_excel(w, sheet_name="Evidence", index=False)
    style_workbook(xlsx)

    import csv
    for fname, data in (("CLASP resubmission - READY.csv", ready), ("CLASP resubmission - HOLD.csv", hold)):
        with open(out / fname, "w", encoding="utf-8", newline="") as f:
            wr = csv.DictWriter(f, fieldnames=columns)
            wr.writeheader()
            wr.writerows(data)
    pd.DataFrame(hold_issues or [{}]).to_csv(out / "CLASP resubmission - ISSUES.csv", index=False)

    print(f"\nDone in {time.time() - t0:.0f}s")
    print(rep["review_status"].value_counts().to_string())
    print(f"\nClaims: {claims_df.groupby('verdict').size().to_dict()}")
    print(f"Discrepancy flagged on {int((rep['discrepancy_flag'] == 'YES').sum())}/{len(rep)} sales")
    print(f"CLASP rows ready: {len(ready)}, on hold: {len(hold)}")
    print(f"Report: {xlsx}")
    return 0


def build_summary(rep, claims, issues, local_by_acct, rows, vision_on):
    lines = [("Sales checked", len(rep)), ("Evidence", "documents read with Claude vision + OCR" if vision_on
                                           else "local OCR / face detection only (no vision)")]
    for k, v in rep["review_status"].value_counts().items():
        lines.append((f"Status: {k}", v))
    lines.append(("Discrepancy flagged", int((rep["discrepancy_flag"] == "YES").sum())))
    if len(claims):
        for (cat, ver), n in claims.groupby(["claim", "verdict"]).size().items():
            lines.append((f"Claim {cat} - {ver}", n))
    if len(issues):
        for code, n in issues[issues["mentioned_by_reviewer"] == "no"]["code"].value_counts().items():
            lines.append((f"Extra issue {code}", n))
    # root cause hint: submitted photo empty, backoffice picture has a person
    no_person = alt_person = 0
    for acct, *_ in rows:
        loc = local_by_acct.get(acct, {})
        if "photo" in loc:
            p = photo_facts_from_local(loc["photo"])
            if p["faces"] == 0:
                no_person += 1
                if "alt_photo" in loc:
                    a = photo_facts_from_local(loc["alt_photo"])
                    alt_person += a["faces"] > 0 and not a["is_document"]
    if no_person:
        lines.append(("Submitted customer_photo with no person in it", no_person))
        lines.append(("...of which backoffice picture_client shows a person", alt_person))
    return pd.DataFrame(lines, columns=["item", "value"])


def style_workbook(path):
    from openpyxl import load_workbook
    from openpyxl.styles import Alignment, Font, PatternFill
    fills = {"CONFIRMED": "C6EFCE", "DISPUTED": "FFC7CE", "UNVERIFIED": "FFEB9C",
             "PARTLY": "FFEB9C", "NEEDS": "FFEB9C", "NO REASON": "D9D9D9", "YES": "FFC7CE",
             "error": "FFC7CE", "warning": "FFEB9C", "info": "DDEBF7"}
    wb = load_workbook(path)
    for ws in wb.worksheets:
        ws.freeze_panes = "B2"
        ws.auto_filter.ref = ws.dimensions
        for c in ws[1]:
            c.font = Font(bold=True)
        for col in ws.columns:
            width = max((len(str(c.value)) for c in col[:200] if c.value is not None), default=8)
            ws.column_dimensions[col[0].column_letter].width = min(max(width, 10), 70)
        for row in ws.iter_rows(min_row=2):
            for c in row:
                if isinstance(c.value, str):
                    if len(c.value) > 70:
                        c.alignment = Alignment(wrap_text=True, vertical="top")
                    for key, color in fills.items():
                        if c.value.startswith(key):
                            c.fill = PatternFill("solid", fgColor=color)
                            break
    wb.save(path)


if __name__ == "__main__":
    sys.exit(main())
