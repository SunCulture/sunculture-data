-- RBF recon: what each programme holds in manual_data_dump.accounts_under_rbf
-- vs what the RBF Sales Tracker dashboard can count.
-- The dashboard joins the RBF table to marts.mart_accounts (its "accounts_mv")
-- by account id and keeps only category = 'Unit' and companyRegion <> 'civ'.
-- Any RBF row that fails that join or those filters drops out of the dashboard.

-- 1) SUMMARY: one row per programme -------------------------------------------
WITH
mart AS (                                   -- one row per account (the mart has a few duplicates)
    SELECT toString(account_id) AS accountId,
           any(category)                 AS category,
           any(lower(companyRegion))     AS region
    FROM marts.mart_accounts
    GROUP BY account_id
),
rbf AS (
    SELECT program, trim(accountId) AS accountId
    FROM manual_data_dump.accounts_under_rbf
),
multi AS (                                  -- accounts sitting in more than one programme
    SELECT accountId FROM rbf GROUP BY accountId HAVING uniqExact(program) > 1
),
j AS (
    SELECT r.program, r.accountId,
           m.accountId != ''            AS in_mart,
           m.category, m.region
    FROM rbf r LEFT JOIN mart m ON m.accountId = r.accountId
    SETTINGS join_use_nulls = 0
)
SELECT
    program,
    count()                                                              AS sheet_rows,
    uniqExact(accountId)                                                 AS unique_accounts,
    count() - uniqExact(accountId)                                       AS duplicate_rows,
    uniqExactIf(accountId, NOT in_mart)                                  AS not_in_mart,
    uniqExactIf(accountId, in_mart AND category != 'Unit')               AS not_unit_category,
    uniqExactIf(accountId, in_mart AND category = 'Unit' AND region = 'civ') AS civ_region,
    uniqExactIf(accountId, in_mart AND category = 'Unit' AND region != 'civ') AS dashboard_expected,
    uniqExactIf(accountId, accountId IN (SELECT accountId FROM multi))   AS also_in_other_programme
FROM j
GROUP BY program
ORDER BY sheet_rows DESC;

-- 2) EXCEPTIONS: every account the dashboard will not count the same way -----
WITH
mart AS (
    SELECT toString(account_id) AS accountId, any(category) AS category,
           any(lower(companyRegion)) AS region, any(customer_name) AS mart_name
    FROM marts.mart_accounts GROUP BY account_id
),
rbf AS (
    SELECT program, trim(accountId) AS accountId, customerNames, amtDeviceId
    FROM manual_data_dump.accounts_under_rbf
),
progs AS (
    SELECT accountId, arrayStringConcat(arraySort(groupUniqArray(program)), ' + ') AS programmes,
           count() AS rows_in_table
    FROM rbf GROUP BY accountId
)
SELECT r.program, r.accountId, r.customerNames, r.amtDeviceId,
       multiIf(m.accountId = '',          'Not in mart_accounts (dashboard cannot see it)',
               m.category != 'Unit',      concat('Mart category is ', m.category, ' (dashboard keeps Unit only)'),
               m.region = 'civ',          'CIV region (dashboard excludes civ)',
               p.rows_in_table > 1 AND position(p.programmes, ' + ') > 0,
                                          concat('In more than one programme: ', p.programmes),
               p.rows_in_table > 1,       'Duplicate row in the same programme (counted once)',
               '') AS reason
FROM rbf r
LEFT JOIN mart  m ON m.accountId = r.accountId
LEFT JOIN progs p ON p.accountId = r.accountId
WHERE reason != ''
ORDER BY reason, r.program, r.accountId
SETTINGS join_use_nulls = 0;
