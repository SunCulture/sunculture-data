# Changelog — 02 Repossessions & Write-offs

## 2026-12-08
- Data extraction (ClickHouse pull, snapshots) moved from `builder.py` to `scripts/extract.py`; report unchanged.

## 2026-11-19
- Report split into two parallel deep dives: Section 1 Repossessions, Section 2 Write-offs, each with
  .1 Stage · .2 Trend · .3 Region · .4 Team · .5 Reasons · .6 Come back? · .7 Product · .8 Credit score.
- Trend now covers year and quarter of the event (since 2022) plus year / quarter of sale; the monthly table is dropped.
- Team adds an RSM table; `accounts_sold_base.sql` now carries `rsm` (fresh snapshot 202611190929 needed).
- Every table shows one kind of case with its own "% paid at repossession / write-off"; tables numbered `Table 1.2.3`.
- Key Highlights grouped under Repossessions / Write-offs; repossession highlights add the highest-rate product.
- Write-offs: no before / after installation table (a note flags written-off accounts with no installation record);
  subsections renumber 2.1 Trend … 2.7 Credit score. The yearly table drops "% of that year's sales" and a new table
  splits each year's write-offs by years since sale.
- "By number of" / "Ranked by rate" wording on the paired ranking tables.
