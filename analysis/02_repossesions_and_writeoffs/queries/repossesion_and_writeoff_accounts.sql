WITH
--------------------- marts - mart_accounts ----------------------------------
mart_accounts_cte as (
    select *
    from (
        SELECT account_id,
        accountRef,
        accountType,
        status,
        funnel_status,
        category,
        product,
        productQty,
        payplan_name,
        customerId,
        customer_name,
        customerType,
        nullIf(gender, '') as gender,
        companyRegion,
        nullIf(region, '') as region,
        nullIf(County, '') as County,
        nullIf(town, '') as town,
        salesAgents,
        employee_name,
        employeePrimaryRole,
        supervisor_id,
        supervisor_name,
        RSM_id,
        RSM,
        nullIf(jsf_engineer, '') as jsf_engineer,
        downpayment_amount,
        installment_amount,
        total_number_payments,
        account_balance,
        Total_Paid,
        Total_Price,
        discountAmount,
        total_payment_minus_deposit,
        expected_number_of_payments,
        PowerBI_balance,
        days_late_current,
        arrears,
        repossession_amount,
        writeoffs_amount,
        nullIf(device_id, '') as device_id,
        nullIf(deviceId, '') as deviceId,
        Repossession_type,
        repossessions_reason,
        writeOffReason,
        repossessionDate,
        writeOffDate,
        date(leadCreatedAt) as leadCreatedAt,
        cds1_date,
        cds2_date,
        creditScoreDate,
        createdAt,
        fullDepositDate,
        Full_Deposit_Date,
        date(sale_date) as sale_date,
        dispatchDate,
        jsfDate,
        jsf_date,
        jsf_type,
        engineer_recommendation,
        LeadSource,
        creditScore,
        Repossession_created_at,
        warranty_expiry_date,
        first_payment_date,
        last_payment_date,
        _generated_at,
    row_number()over(partition by account_id ORDER BY _generated_at desc) as rnk 
    FROM marts.mart_accounts
    ) where rnk = 1
    AND customer_name NOT IN ('Test', 'test', 'UGANDA TEST 4304', 'UGANDA TEST 4305', 'Murugi SF Test', 'Ivy Test UG', 'Ivy Test', 'Hellen Test', 'Hellen 8984 TEST', 'demo test') 
    AND customer_name not like '%test%'
    AND companyRegion in ('kenya', 'uganda')
    AND status in ('Repossession', 'REPOSSESSION', 'Write Off')
    )
--------------------- agg - mart_accounts ----------------------------------
select *
from mart_accounts_cte