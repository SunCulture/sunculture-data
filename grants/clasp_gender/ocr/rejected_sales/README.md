# Rejected Sales Review Checker

`review_check.py` checks every CLASP rejection comment against our data and the
sale's documents, says whether the reviewer is right, flags anything else that is
wrong, and writes a CLASP-format resubmission file.

## What it compares

| Source | File | Used for |
|---|---|---|
| Backoffice | `clap rejected pre-qualified.xlsx` | the rejection comment + our own record |
| Submitted to CLASP | `../../sort/Products + Sample 1045/Untitled spreadsheet (8).xlsx` | what the reviewer actually saw |
| Documents | ID, contract, submitted customer photo, backoffice `picture_client` | the truth on paper |

Documents are read with:
- **Local, free:** EasyOCR (printed ID fields, form labels, serial stickers, photo date stamps),
  YuNet face detection (is anyone in the customer photo?), image hashes (the same picture reused),
  and sharpness/brightness metrics.
- **Claude vision (optional):** set `ANTHROPIC_API_KEY`. One call per sale with all photos. It reads
  handwriting (agreement date, price, dependents, witness), says whether the appliance is in the
  photo, and checks for the engineer's signature. Results are cached, so each sale is paid for once.
  It costs about $0.05 per sale on `claude-opus-5-5`.

- **`vision_facts.json` (current batch):** Claude read every sale's photos in a Claude Code session and
  wrote down the facts in the same format the API returns. When this file exists the script uses it
  instead of calling the API. For a new batch, delete or replace it, or ask Claude to review the new
  photos the same way. An optional `"hold"` text on a sale forces it to HOLD (for things seen but not
  readable exactly).

Vision only *extracts* facts. The comparison and verdict are plain Python rules, so you can trace
every verdict back to a value in the Evidence sheet.

## Verdicts

Each comment is split into claims (`PUE_PHOTO`, `HOUSEHOLD`, `NAME`, `ID_FRONT`, `DATE`, `PRICE`,
`SERIAL`, `CONTRACT_ILLEGIBLE`, `ID_ILLEGIBLE`, `CONTRACT_MISSING`, `ID_CONTRACT`, `NOT_SIGNED`).
Each claim gets a verdict:

- **CONFIRMED**: the reviewer is right. The `actions` column says what to fix.
- **DISPUTED**: our documents say the reviewer is wrong. Escalate to CLASP.
- **UNVERIFIED**: not enough evidence. A person has to look, or run again with vision.

`discrepancy_flag = YES` means at least one claim is disputed, or an error was found that the
reviewer did not mention (see `extra_issues`).

## Outputs

- `Rejected sales - REVIEW CHECK.xlsx`
  - **Summary**: counts per status, claim, and extra issue
  - **Review Check**: one row per sale
  - **Claims**: one row per claim with its evidence
  - **All Issues**: every independent check, marked whether the reviewer mentioned it
  - **Fixes**: document-backed corrections (old to new, source, verified or not)
  - **Evidence**: every extracted value and the raw OCR text
- `CLASP resubmission - READY.csv`: template format, rules pass, every claim resolved
- `CLASP resubmission - HOLD.csv`: template format, still needs work
- `CLASP resubmission - ISSUES.csv`: why each HOLD row is held

The template rules come from `../../sort/clasp-sort.py`, which is imported, not copied.

## Run

```
pip install -r requirements.txt
python review_check.py                  # vision is used automatically if ANTHROPIC_API_KEY is set
python review_check.py --no-vision      # local only
python review_check.py --no-ocr         # data + faces only (fast)
python review_check.py --only 165071,163814
python review_check.py --refresh        # ignore cached OCR/vision
python review_check.py --input "next batch.xlsx" --submitted "what we sent.csv"
```

The first OCR run takes about 20 s per image on CPU. Results are cached in `./cache`, so reruns
take seconds.
