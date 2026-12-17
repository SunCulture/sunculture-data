-- manual_data_dump.accounts_under_rbf_history: one copy of accounts_under_rbf per
-- sync date (snapshotDate). rbf.py adds a snapshot after every run.
-- If a date has no run, use the latest snapshot on or before it (query 4).

-- 1) Which snapshots exist
SELECT snapshotDate, count() AS rows, uniqExact(accountId) AS accounts
FROM manual_data_dump.accounts_under_rbf_history
GROUP BY snapshotDate ORDER BY snapshotDate;

-- 2) In Unfunded on 15 Dec 2026 but NOT on 16 Feb 2027, and where each went
WITH
a AS (SELECT DISTINCT accountId, customerNames, product, saleDate
      FROM manual_data_dump.accounts_under_rbf_history
      WHERE snapshotDate = '2026-12-15' AND program = 'Unfunded Unit'),
b AS (SELECT accountId, arrayStringConcat(groupUniqArray(program), ' + ') AS program_now
      FROM manual_data_dump.accounts_under_rbf_history
      WHERE snapshotDate = '2027-02-16' GROUP BY accountId)
SELECT a.accountId, a.customerNames, a.product, a.saleDate,
       if(b.accountId = '', 'No longer in the RBF table', b.program_now) AS now_in
FROM a LEFT JOIN b ON b.accountId = a.accountId
WHERE b.program_now NOT LIKE '%Unfunded Unit%'
ORDER BY now_in, a.accountId
SETTINGS join_use_nulls = 0;

-- 3) Programme counts side by side for two dates
SELECT program,
       uniqExactIf(accountId, snapshotDate = '2026-12-15') AS on_15_dec,
       uniqExactIf(accountId, snapshotDate = '2027-02-16') AS on_16_feb,
       on_16_feb - on_15_dec AS change
FROM manual_data_dump.accounts_under_rbf_history
WHERE snapshotDate IN ('2026-12-15', '2027-02-16')
GROUP BY program ORDER BY on_15_dec DESC;

-- 4) An account's journey: each programme it has been in, first and last seen
SELECT accountId, program,
       min(snapshotDate) AS first_seen, max(snapshotDate) AS last_seen
FROM manual_data_dump.accounts_under_rbf_history
WHERE accountId = '195097'
GROUP BY accountId, program ORDER BY first_seen;

-- 5) State on any date even without a run that day: latest snapshot on/before it
SELECT program, uniqExact(accountId) AS accounts
FROM manual_data_dump.accounts_under_rbf_history
WHERE snapshotDate = (SELECT max(snapshotDate) FROM manual_data_dump.accounts_under_rbf_history
                      WHERE snapshotDate <= '2027-02-16')
GROUP BY program ORDER BY accounts DESC;
