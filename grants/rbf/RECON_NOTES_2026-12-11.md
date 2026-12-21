# RBF / CLASP recon notes (11 Dec 2026)

## 1. ClickHouse: manual_data_dump.accounts_under_rbf
Last sync: 2026-12-01 16:06 EAT, 20,124 rows (run `python rbf.py` to refresh)

| program | programStatus | rows | unique accounts |
|---|---|---:|---:|
| ABINDEV | | 575 | 575 |
| BGFA | In-Progress | 1,557 | 1,557 |
| Clasp Gender | 143 Units pending | 1,222 | 1,222 |
| Clasp -REJECTED | Rejected - pending resubmission | 87 | 87 |
| ENDEV RVO - Internal Allocation | | 185 | 185 |
| Endev RVO | | 1,149 | 1,149 |
| GIZ | Target Achieved | 489 | 489 |
| GreenMax | | 1,600 | 1,600 |
| GreenMax - Internal Allocation | | 697 | 697 |
| QCF - Internal Allocation | | 1,745 | 1,745 |
| QCF_4000 Units | | 4,000 | 4,000 |
| UECCC | | 2,118 | 2,077 (41 accounts appear twice) |
| Unfunded Unit | Eligible - Unallocated | 4,700 | 4,700 |

Unfunded units are labelled `program = 'Unfunded Unit'` and `programStatus = 'Eligible - Unallocated'`.

The sheet has these programmes, but they are empty (0 rows): PUFF 2.0 Expanded (500), Round 2_ Greenmax (1190), Round 2_QCF (20000), GENEM 1724.

## 2. CLASP split (rbf.py)
- **Clasp Gender (1,222)** holds only units on the CLASP standing lists in `clasp_standing\`:
  - clasp standing.xlsx
  - !24 Clasp 25th Nov - FORMATTED.csv
  - 51 clasp add (2) - FORMATTED.csv
  - 83 rejected resubmission - FORMATTED.csv
  - House Hold sort resub (1) - FORMATTED.csv
- A unit matches if any one of these is on those lists:
  - its sheet serial;
  - any of its mart device_id / deviceId values (this covers swaps);
  - its account id.
- **Clasp -REJECTED (87)** holds everything else from the CLASP tab. The list is in `Clasp REJECTED - 87 units.xlsx`.
- To move units back into Clasp Gender, drop their resubmission file (CSV with serial_number + account_external_id, or xlsx with the serial in column 2) into `clasp_standing\` and run `rbf.py`.
- How the 1,222 is made up:
  - The original submission was 1,045 units: 820 were approved, 137 rejected and 88 got no result.
  - Standing 1,222 = 820 + 174 + 130 + 40 + 36 + 22, the approved units plus the resubmission batches.

## 3. Dashboard (RBF Sales Tracker pbix) vs ClickHouse
- The page filters are `category = 'Unit'` and `companyRegion <> 'civ'`.
- The dashboard leaves out 2 add-on accounts, 196434 and 191934. Fixes to make in the sheet:
  - Janet: 196434 should be 192923.
  - Langat: 191934.
- 4 accounts from the sheet are missing in marts.mart_accounts.

## 4. CLASP claims 136 / 177 / 460 (customer photo)
- 113 distinct serials were rejected for the customer photo and have not been approved since. 98 of them were rejected for the photo only.
- 62 of the 113 are still counted in Clasp Gender, and 51 are in Clasp -REJECTED.
- List: `Clasp rejected - customer photo (113).xlsx`.
- Not yet applied in the sync: if you also count the 62 as rejected, Clasp Gender would drop to 1,160.

## 5. New submission candidates (`Clasp Candidates 08 Dec 2026.xlsx`, script `build_clasp_candidates.py`)
- Rules:
  - Kenya only, Unit, sold after 23 Oct 2025.
  - PAYG contract photo and national ID photo filled; the customer photo can be blank.
  - Installed, not in a dead status, and the serial is not duplicated.
  - Not in any RBF programme except Unfunded, and not in the CLASP history.
  - Any field the mart doesn't have is left blank (household size, next-of-kin relationship).
- Sheet 1 Female: 140. Sheet 2 Male / other / blank: 758. Sheet 3 mart rows: 898.
  - 715 of the 898 are in Unfunded.
- Note: 4 of them are second accounts of customers who are already funded under another programme: 192558, 197941, 198967 and 202655.
- Data runs to 08 Dec 2026. Re-run the script to pick up newer sales.

## 6. Resubmission of 69 rejected serials (`Clasp Resubmission 69 - 11 Dec 2026.xlsx`, script `build_clasp_resub.py`)
- The serials are in `clasp_resub_serials.txt`. All 69 are in PUFF2 PROGRESSIVE SALES REPORT (1), and none are in the 11 Dec uploads.
- Each field takes the first non-blank value in this order:
  1. 25 Nov FORMATTED
  2. PUFF2 report tabs
  3. 14 Oct FORMATTED
  4. Products + Sample 1045
  5. mart
- Still to fill by hand:
  - household_size on 21 rows (blank because the source had 0, which CLASP rejects);
  - new customer photos: 63 rows still carry the previously submitted photo, and only 6 got a new one from the mart.
- Tabs: Resubmission, Why rejected, Sources.

## Files in this folder
| file | what |
|---|---|
| rbf.py | sheet → ClickHouse sync (includes the CLASP split) |
| clasp_standing\ | CLASP approved/resubmitted lists that the split reads |
| Clasp REJECTED - 87 units.xlsx | units held in Clasp -REJECTED |
| Clasp rejected - customer photo (113).xlsx | photo rejections from claims 136/177/460 |
| Clasp Candidates 08 Dec 2026.xlsx | new candidates (3 sheets) |
| Clasp Resubmission 69 - 11 Dec 2026.xlsx | 69 resubmission rows in the CLASP template |
| RBF Programmes - Clean.xlsx | cleaned workbook of the programme sheet |
| build_clasp_candidates.py / build_clasp_resub.py / build_clean_workbook.py | scripts that make the files above |

## 7. Unfunded is now automatic (from 11 Dec 2026)
- `rbf.py` adds every Kenya, category Unit, non-refurb sale of a product already on the sheet's Unfunded tab (no insurance, Jifungulie, farm inputs or add-ons) from `marts.mart_accounts` to Unfunded. It covers sales from 1 Dec 2026 (the sheet tab covers everything before that) up to the cut-off:
  - a run on the 15th takes sales up to the 15th;
  - a run on the last day of the month takes sales up to that day;
  - a run on any other day stops at the last cut-off that has passed.
- Each run takes every eligible sale since 1 Dec, not only the latest half-month, so late-captured sales still come in.
- Any account that appears on a programme tab (CLASP, QCF, GreenMax, ...) is dropped from Unfunded automatically on the next run, so nobody has to move it by hand.
- Automatic rows have `remarks = 'Auto-added from mart_accounts (sales ...)'`.
- Schedule: Windows Task Scheduler runs "RBF sync - 15th" and "RBF sync - month end" at 23:00 via `run_rbf_sync.bat`, and writes to `sync_rbf_scheduled.log`. The PC must be on.
- Dry run for 15 Dec: 302 December sales would be added (10 more are already on the sheet tab).
