# RBF Sales Tracker

Results-based financing (RBF): which programme each account in the RBF register is claimed by, how many accounts are funded and how many are Unfunded Units. Covers Kenya and Uganda.

| | |
|---|---|
| Project | `RBF Sales Tracker.pbip` (report in PBIR, model in TMDL) |
| Built from | `RBF Sales Tracker.pbix`; the first commit on this folder is that file saved as a project, unchanged |
| Owner | BI team (TBC) |
| Audience | Finance / RBF programme team |
| Data sources | Power BI dataflows in workspace `6b82f3d7…`: `accounts_under_rbf` (as `RBFs_Accounts`, the RBF register) and `accounts_mv` |
| Refresh | TBC |
| Workspace | not published from this folder |

What every number means: [METRIC_GUIDE.md](METRIC_GUIDE.md).

## Page

One page, **RBF Allocation**, 1280 × 1032, SunCulture theme. No sidebar, because there is only one page.

| Area | What it shows |
|---|---|
| Header | Logo, title, "Last synced …" (latest `syncedAt` in the register). **Show Filters** opens the slicer pane; the number next to it counts active filters. |
| Score cards (one row) | Customers, Accounts, Allocated customers, Allocated accounts, % Allocated, Unfunded units, % Unfunded units |
| Charts (one row) | Chart 1: #Accounts by RBF Programme · Chart 2: #Allocated Accounts by Country · Chart 3: #Allocated Accounts by Region · Chart 4: #Allocated Accounts by Account Status |
| Table 1: Customer Details | One row per account: programme, RBF start / end, unit status, sale and JSF dates (accounts and sheet), product, region, engineer, account status |

**Slicer pane** (a hidden group, opened over the header band only): Country, Region, Sale Date, RBF Program, Unit Status, Account Status, Product, Account Type, Customer Type, Gender, Department, Lead Source, Account ID, Customer Name, Device ID. **Reset** clears every slicer; **Hide** closes the pane.

**Page filter:** country is not `civ`.

## Data model

5 tables, 23 measures (in `_Measures`), Import mode.

| Table | Grain | Notes |
|---|---|---|
| `RBFs_Accounts` | One row per register line | The RBF register. Can list an account more than once (for example 41 repeated UECCC lines); every count uses distinct accounts. |
| `accounts_mv` | One row per register account | Loads 25 columns of `accounts_mv`, only for accounts in the register. Register accounts with no `accounts_mv` row are added from the register (ref, name, dates, product; country from the other accounts in the same programme). No phone, GPS or ID columns are loaded. |
| `RBF Account Program` | One row per account per programme | Calculated bridge. Adds a combined row (for example `BGFA + UECCC`) for an account claimed by two or more programmes. Hidden. |
| `RBF Program` | One row per programme or combination | Calculated. Slicer and chart axis. `Entry Type`: Single programme, Multiple programmes, Unfunded. |
| `_Measures` | — | Measures only |

Relationships: `RBFs_Accounts[accountId]` → `accounts_mv[Account ID (text)]`; `RBF Account Program[Account ID]` ↔ `accounts_mv[Account ID (text)]` (both directions, so a programme selection filters accounts); `RBF Account Program[Program]` → `RBF Program[Program]`.

## Definitions

- **Programme:** taken from the register. An account the register lists as `Unfunded Unit` is unfunded. There is no separate "Not allocated" group.
- **Allocated:** the account is in a funded programme (anything except `Unfunded Unit`).
- **Accounts:** distinct accounts. Matches the register sheet programme by programme.
- **Customers:** distinct `customerId`. Accounts added from the register have no customer ID and are not counted as customers.

## Open questions

1. **Sale Date slicer** filters `sale_date` from `accounts_mv`. About 470 register accounts have no sale date there, so they drop out as soon as a date range is picked. `Sale Date (Report)` falls back to the register sale date and then the account created date. Should the slicer use it?
2. **Reset** uses *Clear all slicers*. There is no default date on this page, so nothing is lost, but if a default date is wanted, Reset should become a bookmark (as on the Operations Dashboard).
3. **Combined programmes:** one account is in both BGFA and UECCC. Chart 1 counts it under each and as `BGFA + UECCC`, the same as the sheet. Keep the combined bar?
4. **Register quality:** 41 repeated UECCC lines, and 4 register accounts with no `accounts_mv` row (63107, 158664, 159575, 181537). The fix belongs in the register / pipeline; the report already counts each account once.
