@echo off
rem Scheduled RBF sync (Task Scheduler: "RBF sync - 15th" and "RBF sync - month end").
rem Loads the RBF sheet + automatic unfunded intake into manual_data_dump.accounts_under_rbf.
rem Runs from this folder; credentials come from .env (see grants/README.md).
rem Set PYTHON to a full python.exe path if "python" is not on PATH for the scheduled task.
cd /d "%~dp0"
if "%PYTHON%"=="" set PYTHON=python
"%PYTHON%" rbf.py >> sync_rbf_scheduled.log 2>&1
