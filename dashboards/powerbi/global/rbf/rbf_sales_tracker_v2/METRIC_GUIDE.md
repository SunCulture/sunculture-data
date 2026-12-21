# RBF Sales Tracker: what every number means

Terms used throughout:

- **Register** – the RBF register (`accounts_under_rbf` dataflow). One line per account per programme.
- **Programme** – the RBF programme the register lists the account under, for example QCF_4000 Units, UECCC, GreenMax.
- **Unfunded Unit** – the register entry for accounts no funded programme has claimed.
- **Account** – a customer's sale record in AMT. An account is counted once, however many register lines it has.

Every number follows the slicers. The page always leaves out country `civ`.

## Score cards

| Card | What it counts | Calculation |
|---|---|---|
| Customers | Distinct customers with a register account | distinct `customerId` (blank IDs not counted) |
| Accounts | Distinct register accounts | distinct account ID |
| Allocated customers | Customers with at least one account in a funded programme | distinct `customerId` where programme ≠ Unfunded Unit |
| Allocated accounts | Accounts in a funded programme | distinct account ID where programme ≠ Unfunded Unit |
| % Allocated | Share of accounts that are funded | Allocated accounts ÷ Accounts |
| Unfunded units | Accounts listed as Unfunded Unit | distinct account ID where programme = Unfunded Unit |
| % Unfunded units | Share of accounts that are unfunded | Unfunded units ÷ Accounts |

Allocated accounts + Unfunded units = Accounts, and % Allocated + % Unfunded units = 100%.

The customer cards do not add up the same way. A customer with one funded and one unfunded account is counted in both Allocated customers and Unfunded customers, but once in Customers.

### Example (all accounts, no slicers, 15 Dec 2026)

| Card | Number |
|---|---:|
| Accounts | 20,082 |
| Allocated accounts | 15,382 |
| Unfunded units | 4,700 |
| % Allocated | 76.6% (15,382 ÷ 20,082) |
| % Unfunded units | 23.4% (4,700 ÷ 20,082) |
| Customers | 19,886 |
| Allocated customers | 15,242 |

31 customers have both a funded and an unfunded account.

## Charts

| Chart | What it shows |
|---|---|
| Chart 1: #Accounts by RBF Programme | Accounts per programme, the same as the register sheet. An account claimed by two programmes is counted under each, and once more under the combined bar (for example `BGFA + UECCC`). |
| Chart 2: #Allocated Accounts by Country | Allocated accounts per country. If the RBF Program slicer is set to Unfunded Unit only, shows those accounts instead, so the chart is not blank. |
| Chart 3: #Allocated Accounts by Region | As Chart 2, by sales region |
| Chart 4: #Allocated Accounts by Account Status | As Chart 2, by account status in AMT |

## Table 1: Customer Details

One row per account. Unit Status comes from the register: Approved, Submitted or Rejected (UECCC claim status), or Paid Off, Sustainable or Unsustainable (sustainability status). Unfunded accounts show `Unfunded Unit`.

## Why a number can differ from the register

- **Repeated lines:** the register can list an account more than once under the same programme. The report counts the account once. Counting register rows gives a higher number.
- **Slicers:** the register has no filters; the report follows the slicers.
- **Sale Date slicer:** uses the sale date in `accounts_mv`; where that is blank, the register sale date; where both are blank, the account created date.
