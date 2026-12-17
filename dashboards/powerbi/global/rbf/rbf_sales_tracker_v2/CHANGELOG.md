# Changelog

## 2026-12-17

Revamp of the RBF Sales Tracker. Checked against the open model after refresh: every programme matches the RBF register sheet (counting each account once), 20,082 accounts, 15,382 allocated, 4,700 Unfunded Units.

- **Changed** `accounts_mv` loads only the columns the report uses (was 142) and only accounts in the RBF register.
- **Removed** customer phone, ID, GPS, latitude and longitude columns from the model and from Table 1.
- **Added** register accounts with no `accounts_mv` row (4), so programme totals match the sheet.
- **Removed** the page filter Category = Unit, so the 2 add-on accounts in the register count, as in the sheet.
- **Changed** accounts not in a funded programme are `Unfunded Unit`, as in the dataflow; the separate "Not allocated" group is gone.
- **Added** measure and card `% Unfunded Units`; removed the duplicate Unfunded card.
- **Changed** customer cards skip blank customer IDs.
- **Changed** layout: SunCulture theme, Segoe UI, header with logo, title and last-sync line, no sidebar; seven score cards in one row; four numbered charts in one row; full-width table; slicer pane as a hidden group with Show / Hide bookmarks.
- **Removed** unused calculated columns `Sale Month` and `Customer Name (Clean)` and their linguistic entries.
