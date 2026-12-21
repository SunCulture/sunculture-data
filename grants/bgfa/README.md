# BGFA

## `prospect_master_1.py`

Formats a BGFA submission for upload to Prospect (BGFA's data platform) and removes double-dipped units.

**In:** four raw exports in `input/` next to the script (rename in the `FILES` block at the bottom):

| Table | File |
|---|---|
| installations | `input/installations.xlsx` |
| payments | `input/payments.xlsx` |
| customers | `input/customers.xlsx` |
| agents | `input/agents.xlsx` |

Set a path to `None` to skip that table. Also reads `Doube dipped verdict.xlsx` (same folder as the script), the per-device decision already made for devices claimed by both BGFA and UECCC.

**What it does:**

1. Cleans each table into Prospect's format: column names, dates, integers written as `24` not `24.0` (Prospect rejects the decimal), booleans, allowed values, required fields.
2. Double-dipping check on installations:
   - rows the verdict file marks **REMOVE FROM BGFA** are dropped; **LEAVE ON BGFA** rows stay;
   - every other device / account is checked against the RBF register in ClickHouse (`manual_data_dump.accounts_under_rbf`, loaded by `../rbf/rbf.py`). A match in UECCC is a double dip and is dropped (`REMOVE_CONFLICTS`); a serial already on BGFA under a different account is dropped (`REMOVE_BGFA_CONTRADICTIONS`).
3. Customers and agents are cut down to those the remaining installations refer to.

**Out:** a dated folder `input/Clean Sheets and Verdict <date>/` with `installations_<date>.csv`, `payments_ts_<date>.csv`, `customers_<date>.csv`, `agents_<date>.csv`, and the list of installations removed for double dipping.

**Run:**

```
python prospect_master_1.py
```

Needs `SC_CH_DB_HOST`, `SC_CH_DB_USER`, `SC_CH_DB_PASSWORD` (see [`../README.md`](../README.md)).
