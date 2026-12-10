# Pre-sale model analysis

## Start here

| Document | Purpose |
| :-- | :-- |
| [Pre-sale credit model story](PRE_SALE_CREDIT_MODEL_STORY.md) | Credit-facing score, CDS2 and CRB review |
| [FPD findings](FINDINGS.md) | Six-band FPD result for the 16,716-account snapshot |
| [FPD method](FPD_REVIEW.md) | Source logic, corrections and reproduction |
| [Fixed-horizon review](FPD_FIXED_HORIZON_REVIEW.md) | Equal 180/365-day follow-up and recovery dates |
| [Obligation review](OBLIGATION_REVIEW.md) | Due-date and contractual-obligation checks |

## Reproduce

From the repository root, run `python analysis_and_insights/04_presale_model/run_fpd.py`, then `python analysis_and_insights/04_presale_model/validate_fpd.py`. See the method documents before refreshing connected extracts. The all-PAYG early-warning script is `analyze_fpd_early_warning.py`; it writes to the sibling `pre-sale-model-v2/analysis/outputs/fpd_recovery_warning_*` research directory. Older local tables are in ignored `output/fpd_early_warning/`.

Customer-level extracts in `data/`, generated results in `output/`, and Python cache files are ignored. Keep the scripts, SQL in `queries/`, and interpretation documents together in this folder.
