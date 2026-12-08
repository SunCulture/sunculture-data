-- Every account (any status), latest snapshot per account, with hashed customer identifiers.
-- Used to check whether repossessed / written-off customers come back and open a new account
-- (matched on customerId, phone number or ID number). Phone = last 9 digits; phone and ID number
-- are hashed so the snapshot carries no raw contact details.
-- Same latest-snapshot + test-customer filters as repossesion_and_writeoff_accounts.sql.
WITH
--------------------- marts - mart_accounts ----------------------------------
mart_accounts_cte as (
    select *
    from (
        SELECT account_id,
        companyRegion,
        category,
        status,
        accountType,
        product,
        productId,
        customerId,
        customer_name,
        right(replaceRegexpAll(ifNull(phoneNumber, ''), '[^0-9]', ''), 9) as phone_digits,
        upper(trim(ifNull(identification_number, ''))) as id_number,
        nullIf(device_id, '') as device_id,
        createdAt,
        sale_date,
        repossessionDate,
        Repossession_created_at,
        writeOffDate,
        _generated_at,
    row_number()over(partition by account_id ORDER BY _generated_at desc) as rnk
    FROM marts.mart_accounts
    ) where rnk = 1
    AND customer_name NOT IN ('Test', 'test', 'UGANDA TEST 4304', 'UGANDA TEST 4305', 'Murugi SF Test', 'Ivy Test UG', 'Ivy Test', 'Hellen Test', 'Hellen 8984 TEST', 'demo test')
    AND customer_name not like '%test%'
    AND companyRegion in ('kenya', 'uganda')
    ),
--------------------- amt - products ----------------------------------
products_cte as (
    select id, isRefurb
    from amt.products
    )
--------------------- agg - accounts ----------------------------------
select a.account_id as account_id,
    a.companyRegion as companyRegion,
    a.category as category,
    a.status as status,
    a.accountType as accountType,
    a.product as product,
    p.isRefurb as isRefurb,
    a.customerId as customerId,
    if(length(a.phone_digits) = 9, toString(cityHash64(a.phone_digits)), null) as phone_key,
    if(length(a.id_number) > 3, toString(cityHash64(a.id_number)), null) as id_key,
    a.device_id as device_id,
    a.createdAt as createdAt,
    a.sale_date as sale_date,
    a.repossessionDate as repossessionDate,
    a.Repossession_created_at as Repossession_created_at,
    a.writeOffDate as writeOffDate
from mart_accounts_cte a
left join products_cte p on p.id = a.productId
