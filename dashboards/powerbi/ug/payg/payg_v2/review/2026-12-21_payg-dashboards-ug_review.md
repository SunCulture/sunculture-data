# PAYG Dashboard – Ug (v2): findings and recommendations

**Status (2026-12-21):** review complete. The recommendations in [section 6](#6-decisions-needed-before-the-build) were accepted the same day and the report was built; see the [project README](../README.md). This file records the two reports as they were before the build.

**Goal:** one Uganda PAYG report. PAYG Analysis stays the main report and gains one page, **FPD** (first payment default), from PAYG Overview. The other five Overview pages are not carried over.

| | |
|---|---|
| Reviewed | `PAYG Analysis - Ug (6).pbix` (10 pages), `PAYG Overview - Ug (5).pbix` (6 pages) |
| Data in the files | Refreshed 21 Dec 2026 |
| Compared with | [Uganda review, 21 Oct 2026](../../payg_v1/review/2026-10-21_payg-dashboards-ug_review.md), [Kenya consolidation](../../../../ke/payg/payg_v2/README.md), [`STANDARDS.md`](../../../../_templates/STANDARDS.md), [`BRAND.md`](../../../../_templates/BRAND.md) |
| Changes made | None. The .pbix files are untouched. |

## 1. Summary

1. **The merge is simpler than it looks.** The FPD page needs none of Overview's month-by-month engine. A calculation with one row per account gives the same result for all 1,304 accounts: the same 201 defaulters, arrears and month-end balances.
2. **The FPD % on the Overview page is wrong.** With the slicers cleared it shows 2.2%; the balance-based rate is 19.3%. The denominator adds up each account's balance once for every month it has been on the book.
3. **Three FPD definitions are in use**, giving 6.4%, 9.4% and 16.0% of accounts. One has to be chosen as the headline.
4. **Some Analysis pages mislead today.** The landing page opens filtered to one project, PAYG Contracts reports 100% of contracts as available when no contract number is loaded, and Expected Payments opens on 2025.
5. **Most of the model can go.** No page uses 13 of the 26 tables, and the largest tables hold every country's rows when under 2% are Ugandan.

## 2. What is wrong today

### FPD (the page being moved)

**The FPD % denominator is inflated.** `%_ge_FPD1` divides by `Overall_Balance`, which sums *today's* balance over every account-month row.

| Slicers cleared | On the page | Correct |
|---|---|---|
| Balance in the denominator, UGX | 20.9 bn | 2.9 bn (month-end balance of accounts at their first due month) |
| FPD % by balance | 2.2% | 19.3% |
| FPD % by collection officer (10 officers) | 0.03% to 0.64% | 7% to 88% |

- The numerator also uses today's balance, while the FPD balance column beside it uses the month-end balance, so the figures in a row do not divide to the % shown.
- By month, the denominator is the whole book in that month, not the accounts whose first payment was due. February 2026 shows 4.3%, against 33% on that month's own accounts.
- The page opens with *Status Change = Active*, which shows 166 of the 201 defaulters. Of the 35 hidden, 33 are marked Inactive (repossessed, written off or completed).

**Three definitions of FPD:**

| Where | Rule | Defaulters | Accounts in base | Rate |
|---|---|---|---|---|
| Analysis: Overview, PAYG Analysis, PAYG Clients | Paid less than one installment since the deposit **as of today**, status Arrears / Repossession / Pending Repossession | 124 | 1,924 paid | 6.4% |
| Analysis: Expected Payments Analysis | First scheduled installment short by more than UGX 100 today | 122 | 1,303 | 9.4% |
| Overview: FPD | More than UGX 10 behind **at the end of the first due month** | 201 | 1,254 due | 16.0% |

The first rule forgets customers who missed the first payment and paid later. It misses 80 of the 201, including 18 who have since completed their plan. The third records the event itself, which is what "first payment default" normally means.

### PAYG Analysis pages

| # | Finding | Effect | Proposed fix |
|---|---|---|---|
| 1 | *Overview* (landing page) is saved with **Projects = Sunculture** | Shows 1,612 of 3,736 accounts, and only 255 of the 1,924 that have paid. UECCC, BGFA and Ayuda are left out until the reader clears it. | Open on all projects |
| 2 | *Overview* has no "has paid" filter; most other pages do | *Total PAYG Clients* includes 1,565 No Deposit and 216 Refunded accounts. FPD by balance shows 3.5% across all projects, against 11.2% on paid accounts. | Decision 3 |
| 3 | *PAYG Contracts*: the contract number is an empty string for all 3,736 accounts, and the DAX tests for blank, not empty | Page reports **100% available**. The true figure in this data is 0%. | Decision 4 |
| 4 | `JSF` and `PAYG-UG` are excluded from refresh | Last loaded 13 Mar 2026 and 30 Nov 2025. No figure depends on them today (`JSF` is only used in the filters in item 5), but any new visual would show old data. | Remove both; keep their queries only where *PAYG Contracts* needs them |
| 5 | *Turaco Insurance* and *PAYG Portfolio* filter on `JSF[engineer_recommendation] = Installed`, but `JSF` has no relationship to accounts | The filter does nothing | Remove it, or apply it properly to accounts |
| 6 | Three PAR30 measures sit side by side on *PAYG Analysis* | 60.7%, 6.2% and 64.6% on paid accounts. The first counts repossessed and written-off balances, which are 58% of its base. On active accounts it is 7.8%. | Decision 5 |
| 7 | *Expected Payments Analysis* has a saved date range of 1 Jan to 16 Dec 2025 | Opens on last year | Open on the current month |
| 8 | Two *Overview* bar charts take their colour from `payg_clients[arrearsX]`, which does not exist | Colour rule only; the bars still show | Use the theme colour |
| 9 | `Insurance_Premium` is a price list typed into DAX | 4 products have no premium, covering 11 paid accounts in the current data | Move to a maintained source |
| 10 | Expected payments are calculated twice: with a 28-day month, and from the source's payment count | 491 paid accounts get a different number of payments due | Use the source count |
| 11 | *Portfolio Time Series* colour and *Collections Over Time* fields broken in Overview; 13 calculated columns in error | None here: those pages and columns are not carried over | Drop |

### Model and governance

| | PAYG Analysis | PAYG Overview |
|---|---|---|
| Size in memory (approx.) | 537 MB | 321 MB |
| Tables no page uses | 13 of 26 | 13 of 33 |
| Measures unused | 32 of 73 | 108 of 159 |
| Calculated columns unused | 38 of 106 | 165 of 235 |
| Hidden auto date tables | 80 | 119 |
| Relationships (bidirectional / inactive) | 23 (17 / 5) | 43 (16 / 14) |
| Measure descriptions, security roles | none | none |

- **Rows from other countries.** Uganda is 26.7k of 2.04M payment rows, 24.6k of 1.37M schedule rows and 1.3k of 64k survey rows. `payments` (1.9M rows, 154 MB) is not used at all.
- **Personal data.** Pages show customer names and phone numbers. *PAYG Clients* adds GPS and next of kin; *Turaco Insurance* adds national ID, date of birth and next of kin. There is no row-level security.
- **Dates of birth** run from 1798 to 2988, and auto date/time builds a day table across the whole range.
- **Layout.** Three canvas sizes in Analysis (up to 2150 × 1280) and 2160 × 1800 on the FPD page, against the 1280 × 720 standard. Slicers per page reach 16; the limit is 6.
- **Custom visuals.** Two embedded (10 MB) and three declared are unused. Only the text filter is used.

## 3. Compared with the October review

| October finding | Now |
|---|---|
| Uganda accounts: 3,233 in Analysis, 1,239 in Overview | 3,736 and 1,304. **The gap is only filters:** paid accounts with an installment date number 1,304 in both files. |
| FPD is defined differently in the two files | Confirmed and measured. A third definition also exists, on *Expected Payments Analysis*. |
| Overview may be missing Uganda test accounts, because it excludes Kenyan names | No practical effect. None of the five names is in the Uganda data, and the one account with "test" in the name has never paid. |
| `arrearsX` breaks two visuals | Only their colour rule; the values are fine |
| `Expected_start_pay_date` is a text date | Works today, but depends on the machine's date format. Still worth replacing. |
| All-country tables, unused measures, auto date/time, custom visuals | Still true |
| *Not in the October review* | FPD % denominator, landing page filter, contracts at 100%, tables excluded from refresh, JSF filter with no effect, stale 2025 date range |

## 4. Proposed report

One project, `PAYG Analysis - Ug.pbip`, in this folder.

| Section | Page | Notes |
|---|---|---|
| (top) | Overview | All projects by default |
| PORTFOLIO | PAYG Analysis, Aging Analysis, PAYG Clients | |
| COLLECTIONS | Expected Payments, **FPD** | FPD is new, from Overview |
| COMPLIANCE | PAYG Contracts, Turaco Insurance | See decisions 4 and 6 |
| Not carried over | PAYG Portfolio, Account Balances Per Customer, Reserve | Hidden today; decision 2 |

**Layout.** SunCulture theme, 1280 × 720, header with refresh time, and the navigation sidebar built from a `nav.json`. Up to 6 slicers per page, with the rest in the *Filter Here* pane that Operations and Carbon (Kenya) already use.

**FPD.** A small `fpd_accounts` table, one row per account, filterable by the same product, status and officer as the other pages. The rule, unchanged from Overview:

- Accounts: PAYG, Uganda, paid something, has an installment date and a product, not refunded or rejected.
- Check date: end of the month after the installment-date month.
- Arrears: one installment (at most the credit after deposit) minus payments after deposit up to the check date.
- Defaulted: arrears above UGX 10. Not assessed until the first due date has passed.

This replaces `Vintage_data`, `CH`, `PAYG_clients`, `PAYG_clients2`, `Calendar_vd` and `Relationship Managers`. `Addons` and `payplan_changes` go too: no Uganda account has an add-on. The flag, arrears and balance are already checked against Overview. The *Status Change* slicer and the paid and expected columns still need the same check during the build.

**Model.**

- Filter every table to Uganda and load only the columns used.
- Turn auto date/time off after rewriting the `.[Date]` formulas, and use one Date table.
- Remove what no page uses. With the hidden pages gone, that is 37 of 73 measures and 42 of 106 calculated columns in Analysis.
- Make relationships single-direction where the visuals allow.
- Put measures in one `_Measures` table, with descriptions and formats, and use `DIVIDE()` for ratios.

## 5. Recommendations beyond this build

1. **Check what else reads these models before publishing.** Operations v2 (Kenya) broke the Raw Data and SLT dashboards on 2 Dec 2026 because it dropped fields they used. Check lineage in the Service, and publish to a dev workspace first.
2. **Agree PAYG definitions with Kenya.** Kenya v2 keeps both versions of each metric and labels them. A shared FPD and PAR30 definition would let the two countries be compared.
3. **Move the FPD and status logic into the warehouse** (`accounts_mv` or a small mart), so every report reads the same flag.
4. **Fix source data:** empty contract numbers, impossible dates of birth, insurance premiums.
5. **Add row-level security** if the audience goes beyond the credit and collections team.
6. **Move the .pbix originals to `payg_v1/`**, which is the repo convention. They are ignored by git, so also keep a copy in shared storage.

## 6. Decisions needed before the build

| # | Question | Recommendation |
|---|---|---|
| 1 | Which FPD definition is the headline? | Overview's (end of first due month), used on every page. FPD on the *Overview* and *PAYG Analysis* pages will rise. |
| 2 | Drop the three hidden pages? | Yes. Nobody can open them from the published report's page list. |
| 3 | Should *Overview* count only accounts that have paid? | Yes, 1,924 instead of 3,736, to match the other pages |
| 4 | What should *PAYG Contracts* do while contract numbers are empty? | Leave the page out until the source is fixed |
| 5 | Which PAR30? | One headline on active accounts (7.8%), plus one labelled "including repossessed and written off" (60.7%) |
| 6 | Who needs phone, GPS, national ID and next of kin? | Remove GPS and next of kin from *PAYG Clients*. Move *Turaco Insurance* to a separate restricted report. |

Decisions 1, 3 and 5 change published numbers, so the metric owner should confirm them.

## 7. Build steps

1. Save Analysis as a .pbip in this folder; record the current headline numbers as a baseline.
2. Clean the model, checking the baseline after each group of changes.
3. Add `fpd_accounts` and the FPD page; check against Overview's 201 defaulters.
4. Apply the theme, layout, sidebar and filter pane.
5. Refresh in Desktop, check every page, then write the README, metric guide and changelog.
6. Raise a PR and publish to a dev workspace.

## Appendix: how this was checked

- Report definitions and models were extracted with `pbi-tools`. Scratch copies were opened in Power BI Desktop and queried with DAX; the originals were not opened.
- "Unused" means no visual, filter or slicer uses the item, directly or through another calculation, a sort column or a relationship. Some unused tables still feed another query during refresh (for example `PAYG-UG` feeds `PAYG Contracts`), so those queries are kept or merged, not just deleted. Other reports connected to the published models are **not** covered.
- FPD was compared account by account. All 1,260 Overview accounts that have reached a first due month are also in Analysis.
- Figures are from the 21 Dec 2026 refresh and will move with new data.
