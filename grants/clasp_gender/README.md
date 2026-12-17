# CLASP Gender

Three steps: put the sales into CLASP's upload format, check the ID and contract photos, and work through the sales CLASP rejects.

```
clasp_gender/
├── sort/
│   ├── clasp-sort.py
│   └── sales_data_from_backoffice_form_template (5).csv   CLASP template v9 (columns, types, rules; no data)
└── ocr/
    ├── ocr_agent.py
    └── rejected_sales/
        ├── review_check.py
        └── README.md
```

## 1. `sort/clasp-sort.py` – upload format

Forces a submission sheet into the CLASP back-office upload format, using the template for column order, field types, allowed values and rules.

- Cleans every row: phone numbers to international format, GPS, dates, dropdown values, and product codes mapped to the model names CLASP accepts (for example `csb2rm2s` → "ClimateSmart Battery2 + RainMaker2S").
- **Out:** the clean upload file, `<submission> - REJECTED.csv` (rows that break a rule) and `<submission> - ISSUES.csv` (what each held row is missing or getting wrong).

```
python sort/clasp-sort.py <submission.csv> [template.csv] [-o output.csv]
```

## 2. `ocr/ocr_agent.py` – ID and contract check

Reads the customer sheet, downloads each row's ID photo and contract photo, and reads them with local OCR (EasyOCR, free, offline after the first run downloads ~100 MB of models).

- Checks the ID number and **gender** against the ID card, the customer name (≥ 70% similar to the name on the card), and that the contract shows the same ID / name.
- **Out:** `output_verified.xlsx` with the extracted values and a `flag` column (`CLEAR` or the list of problems).

```
python ocr/ocr_agent.py "<customer sheet.xlsx>"
pip install -r ocr/requirements.txt
```

The same ID-photo OCR approach is used for UECCC (see [`../ueccc/`](../ueccc/)), without the gender check.

## 3. `ocr/rejected_sales/review_check.py` – rejected sales

Checks every CLASP rejection comment against the back-office record, what was submitted, and the documents (OCR, face detection, image checks, and Claude vision when `ANTHROPIC_API_KEY` is set). Each claim is **CONFIRMED**, **DISPUTED** (escalate to CLASP) or **UNVERIFIED** (a person looks). Writes a review workbook and READY / HOLD / ISSUES resubmission files in the CLASP template. Imports `sort/clasp-sort.py` for the template rules.

Full description, options and outputs: [`ocr/rejected_sales/README.md`](ocr/rejected_sales/README.md).

## Data

Submission sheets, photos (`images/`), OCR caches (`cache/`, `vision_facts.json`) and outputs contain customer names, IDs and photos. They stay on the shared drive; `grants/.gitignore` keeps them out of git.
