-- Every account (Kenya + Uganda, any status), latest snapshot per account, with the customer's ID number hashed
-- (same hash as id_key in employees.sql), to compare employee-customers with other customers.
-- Same latest-snapshot + test-customer filters as the other analyses.
WITH
--------------------- marts - mart_accounts ----------------------------------
mart_accounts_cte as (
    select *
    from (
        SELECT account_id,
        companyRegion,
        status,
        accountType,
        customer_name,
        upper(trim(ifNull(identification_number, ''))) as id_number,
        salesAgents,
        Total_Price,
        Total_Paid,
        toUInt8(jsf_date is not null and jsf_type = 'INSTALLATION' and engineer_recommendation = 'Installed') as installed,
        sale_date,
        _generated_at,
    row_number()over(partition by account_id ORDER BY _generated_at desc) as rnk
    FROM marts.mart_accounts
    ) where rnk = 1
    AND customer_name NOT IN ('Test', 'test', 'UGANDA TEST 4304', 'UGANDA TEST 4305', 'Murugi SF Test', 'Ivy Test UG', 'Ivy Test', 'Hellen Test', 'Hellen 8984 TEST', 'demo test')
    AND customer_name not like '%test%'
    AND companyRegion in ('kenya', 'uganda')
    )
--------------------- agg - accounts ----------------------------------
select account_id,
    companyRegion,
    status,
    accountType,
    if(length(id_number) > 3, toString(cityHash64(id_number)), null) as id_key,
    salesAgents,
    Total_Price,
    Total_Paid,
    installed,
    sale_date
from mart_accounts_cte
