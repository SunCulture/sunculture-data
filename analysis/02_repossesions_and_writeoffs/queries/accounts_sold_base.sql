-- Denominator for repossession / write-off rates: every sold PAYG account (has a sale_date),
-- with how many of them are now repossessed, written off, pending repossession, complete or active.
-- Same latest-snapshot + test-customer filters as repossesion_and_writeoff_accounts.sql.
WITH
--------------------- marts - mart_accounts ----------------------------------
mart_accounts_cte as (
    select *
    from (
        SELECT account_id,
        accountType,
        status,
        product,
        customer_name,
        companyRegion,
        nullIf(region, '') as region,
        salesAgents,
        nullIf(employeePrimaryRole, '') as role,
        nullIf(trim(supervisor_name), '') as supervisor_name,
        nullIf(trim(RSM), '') as rsm,
        date(sale_date) as sale_date,
        creditScore,
        -- Installed = a completed installation job sheet on the account
        toUInt8(jsf_date is not null and jsf_type = 'INSTALLATION' and engineer_recommendation = 'Installed') as installed,
        _generated_at,
    row_number()over(partition by account_id ORDER BY _generated_at desc) as rnk
    FROM marts.mart_accounts
    ) where rnk = 1
    AND customer_name NOT IN ('Test', 'test', 'UGANDA TEST 4304', 'UGANDA TEST 4305', 'Murugi SF Test', 'Ivy Test UG', 'Ivy Test', 'Hellen Test', 'Hellen 8984 TEST', 'demo test')
    AND customer_name not like '%test%'
    AND companyRegion in ('kenya', 'uganda')
    AND accountType = 'PAYG'
    AND sale_date is not null
    )
--------------------- agg - sold accounts ----------------------------------
select companyRegion,
    installed,
    region,
    salesAgents,
    role,
    supervisor_name,
    rsm,
    toYear(sale_date) as sale_year,
    toQuarter(sale_date) as sale_quarter,
    product,
    multiIf(creditScore is null, 'Missing', creditScore = 0, '0 (exactly)', creditScore <= 0.1, '0 - 0.1',
            creditScore <= 0.2, '0.1 - 0.2', creditScore <= 0.3, '0.2 - 0.3', creditScore <= 0.4, '0.3 - 0.4',
            creditScore <= 0.5, '0.4 - 0.5', '> 0.5') as credit_range,
    count() as sold,
    countIf(status in ('Repossession', 'REPOSSESSION')) as repossessed,
    countIf(status = 'Write Off') as written_off,
    countIf(status in ('Pending Repossession', 'Repossession On Hold')) as pending,
    countIf(status in ('Complete', 'Complete - Over Paid')) as complete,
    countIf(status in ('Current', 'Advance', 'Arrears')) as active
from mart_accounts_cte
group by companyRegion, installed, region, salesAgents, role, supervisor_name, rsm, sale_year, sale_quarter, product, credit_range
