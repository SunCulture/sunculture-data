# UECCC

## `ueccc.py`

Builds the UECCC claim upload from a sales list and records what has been submitted, so a device is never claimed twice. The script's own header is the full manual (providers, ledger commands and the log of past upload rejections); read it before changing a check.

**In:** the sales list (`UECCC List Submission.xlsx` by default, or a batch CSV with `--source`) and `sales_data_from_backoffice_form_template.csv` (the back-office form template: columns, types, rules; no data).

**Checks, in order:**

1. **Duplicates:** drops serials on the built-in double-dipping blocklist, serials listed twice, and serials the ledger says were already sent.
2. **Price vs amount:** sets payment amount to price; every change is listed.
3. **Missing photo link:** dropped.
4. **ID photo OCR:** reads every ID card photo, the same ID-photo OCR approach as CLASP Gender ([`../clasp_gender/ocr/`](../clasp_gender/ocr/)) but **without the gender check**. The name must be ≥ 80% similar to the card; a NIN read cleanly from the card that differs from the sheet is corrected and flagged.
5. **Component serials:** secondary / tertiary serials that repeat the main serial are blanked.
6. **Phone repairs:** an alternative phone the form would reject is replaced with the contact phone.
7. **Form validation:** every rule in the template.

**Out:** `UECCC_Discrepancy_Report.xlsx` (8 sheets: one per check plus the final submission) and `UECCC_Submission_Clean.csv` (upload-ready).

**Run** (one batch per folder, so source, report and CSV stay together):

```
python ueccc.py --source "<batch>/<claim>.csv" --out-dir "<batch>" --provider vision
python ueccc.py --limit 10            # dry run: OCR only 10 photos
python ueccc.py --no-ocr              # skip OCR
python ueccc.py --commit <batch>      # AFTER the upload succeeds
python ueccc.py --uncommit <batch>    # if UECCC bounces the batch
python ueccc.py --block-serials "..." # serials the portal calls duplicates
```

OCR providers: `anthropic` (default, `ANTHROPIC_API_KEY`), `gemini` (`GEMINI_API_KEY`), `vision` (Google Cloud Vision, cheapest; `GCP_VISION_KEY_FILE` or `GOOGLE_APPLICATION_CREDENTIALS`). See [`../README.md`](../README.md).

## Data and keys

`ueccc_ledger.db` (the submission ledger), `ueccc_ocr_cache.json` (OCR of ID cards), the sales lists and the reports hold customer data; the Google Vision key file is a credential. All stay on the shared drive and are blocked by `grants/.gitignore`. Keep the ledger with the team's working copy: without it, already-submitted serials are offered again.
