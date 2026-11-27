# sunculture-data

## Setup

The repo uses [uv](https://docs.astral.sh/uv/) to manage Python and packages. Dependencies are listed in `pyproject.toml` and pinned in `uv.lock`; the Python version is set in `.python-version`.

1. Install uv (once per machine), in PowerShell:

   ```powershell
   powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
   ```

2. From the repo root, create the environment (`.venv`) and install the packages. uv downloads the right Python version if needed:

   ```powershell
   uv sync
   ```

   Jupyter is installed by default. To skip it: `uv sync --no-group notebooks`.

3. Run scripts with `uv run`, from the repo root:

   ```powershell
   uv run python analysis/03_refurbs_vs_new/analysis_v2/builder.py
   ```

   For notebooks, select the `.venv` interpreter as the kernel in VS Code, or run `uv run jupyter lab`.

### Adding or upgrading packages

```powershell
uv add <package>             # add a dependency (updates pyproject.toml and uv.lock)
uv lock --upgrade-package <package>   # upgrade one package within its allowed range
uv sync                      # apply changes to .venv
```

Commit both `pyproject.toml` and `uv.lock`.

### Sub-projects

`salesforce-scripts/*` and `data_engineering/*` keep their own `requirements.txt` and are installed separately (the fuel card ETL installs inside its Airflow Docker image).
