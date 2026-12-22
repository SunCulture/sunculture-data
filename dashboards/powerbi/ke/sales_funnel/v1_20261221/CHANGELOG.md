# Changelog

## 2026-12-22 (later)

- **Rebuilt** in Sales Dashboard - Ke (v2) as the *Sales Funnel* and *Funnel Details* pages, on that model's own `accounts_mv` with no connection to the Ops dataset ([Ke Sales CHANGELOG](../../sales/v2_20261125/CHANGELOG.md)). Decisions (user, 2026-12-22): card grid with a generated detail page per card (option B, after first trying a stage table), units only (Category = Unit), sum of units (not accounts), labels = `funnel_status` values. Variance against this report is still to run.

## 2026-12-22

- **Added** `Sales Funnel - Ke.pbip` (report only, PBIR) from `Sales Funnel.pbix` with `_scripts/pbix_to_pbip.ps1`. The report keeps its live connection to the published *Operations Dashboard - KE* dataset (`byConnection`); there is no model folder. No report content changed.
- **Added** [inventory.md](inventory.md) (`_scripts/inventory.py`) and the v1 review in [README.md](README.md).
