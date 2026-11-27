# Changelog

## [1.1.1] - 2026-11-27

**Contributors:** Rodgers Nyangweso

### Added

- `pyproject.toml`, `uv.lock` and `.python-version`: the repo now uses uv instead of pip. Set up with `uv sync`, run scripts with `uv run python <script>` (see `README.md`).
- Jupyter as an optional `notebooks` dependency group (installed by default).

### Fixed

- Dependabot security alerts: `aiohttp` bumped to 3.14.5; `salesforce-scripts/leads-upload` packages bumped (`cryptography`, `urllib3`, `PyJWT`, `requests`, `lxml` and others). The locked root dependencies have no known vulnerabilities (`pip-audit`).

### Changed

- Python 3.11.0 → 3.12 for the root project (needed for the patched `soupsieve`).
- Root dependencies cut from a ~230-package `pip freeze` to the 20 packages the code imports, plus Jupyter. `pandas` stays on 2.x.
- Analysis Readmes (`03_refurbs_vs_new`, `06_employee_customer_accounts`) and the root `README.md` use `uv sync` / `uv run` instead of `sd-venv`.

### Deleted

- Root `requirements.txt` (replaced by `pyproject.toml` + `uv.lock`). Sub-projects under `salesforce-scripts/` and `data_engineering/` keep their own.
