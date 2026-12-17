# Fuel sheet sort

## `total.py`

Reshapes a TotalEnergies fuel card **Transaction Report** CSV into the standard fuel-transactions layout (customer, date, time, driver, registration, card, receipt, mileage, product, price, quantity, amount). Keeps only "Payment Reconciled" rows, and drops each sale that a later "Timeout Auto Cancel" on the same card reversed.

```
python total.py "<path>\Transaction_Report_<date>.csv"
```

**Out:** `Results/<MON YYYY>/<from> ＜＞ <to> Fuel Transactions.xlsx` next to the script; the month folder is created when needed. Results contain card and driver details and stay out of git (`.gitignore` blocks `.xlsx`).

Needs `openpyxl`.
