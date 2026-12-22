-- Employees who are also customers: every account (Kenya + Uganda, any type / category / status) whose
-- identification_number matches an employee's identificationNumber. Same matching rules as employees.sql:
-- latest employee record, one employee per ID number (the most recently created), IDs of 5 characters or
-- fewer left out. Same latest-snapshot + test-customer filters as customer_accounts.sql.
-- The list sent to the business. Contains names and ID numbers: CSVs are git-ignored, so it stays out of the repo.
WITH
--------------------- amt - employees ----------------------------------
employees_cte as (
    select *
    from (
        SELECT createdAt,
        id,
        name,
        identificationNumber,
        primaryRoleId,
        upper(trim(ifNull(identificationNumber, ''))) as id_number,
        row_number() OVER (partition by id ORDER BY updatedAt DESC) as rnk
        FROM amt.employees
    ) where rnk = 1
    ),
--------------------- amt - view_types (roles) ----------------------------------
view_types_cte as (
    select *
    from (
        SELECT id,
        name,
    row_number() OVER (partition by id ORDER BY updatedAt DESC) as rnk
    FROM amt.view_types
    ) where rnk = 1
    ),
--------------------- one employee record per ID number ----------------------------------
employee_ids_cte as (
    select *
    from (
        select e.id as employee_id,
            e.name as employee_name,
            e.id_number as id_number,
            v.name as employee_role,
            row_number() over (partition by e.id_number order by e.createdAt desc) as id_rnk
        from employees_cte e
        left join view_types_cte v on v.id = e.primaryRoleId
        where length(e.id_number) > 5
    ) where id_rnk = 1
    ),
--------------------- marts - mart_accounts ----------------------------------
mart_accounts_cte as (
    select *
    from (
        SELECT account_id,
        accountRef,
        accountType,
        status,
        category,
        product,
        customerId,
        customer_name,
        identification_number,
        upper(trim(ifNull(identification_number, ''))) as id_number,
        companyRegion,
        region,
        sale_date,
        jsf_date,
        days_late_current,
        salesAgents,
        Total_Paid,
        Total_Price,
        LeadSource,
        repossession_amount,
        writeoffs_amount,
    row_number()over(partition by account_id ORDER BY _generated_at desc) as rnk
    FROM marts.mart_accounts
    ) where rnk = 1
    AND customer_name NOT IN ('Test', 'test', 'UGANDA TEST 4304', 'UGANDA TEST 4305', 'Murugi SF Test', 'Ivy Test UG', 'Ivy Test', 'Hellen Test', 'Hellen 8984 TEST', 'demo test')
    AND customer_name not like '%test%'
    AND companyRegion in ('kenya', 'uganda')
    )
--------------------- agg ----------------------------------
select a.customerId as `Customer Id`,
    e.employee_id as `Employee Id`,
    e.employee_role as `Employee Role`,
    a.identification_number as `Id Number`,
    a.customer_name as `Customer Name`,
    e.employee_name as `Employee Name`,
    a.companyRegion as `Company Region`,
    a.region as `Region`,
    a.account_id as `Account Id`,
    a.accountRef as `Account Ref`,
    a.accountType as `Account Type`,
    a.status as `Account Status`,
    a.category as `category`,
    a.product as `Product`,
    toDate(a.sale_date) as `Sale Date`,
    toDate(a.jsf_date) as `JSF Date`,
    a.days_late_current as `Days Late Current`,
    a.salesAgents as `salesAgents`,
    a.Total_Paid as `Total_Paid`,
    a.Total_Price as `Total_Price`,
    a.LeadSource as `LeadSource`,
    a.repossession_amount as `repossession_amount`,
    a.writeoffs_amount as `writeoffs_amount`
from mart_accounts_cte a
inner join employee_ids_cte e on e.id_number = a.id_number
order by `Company Region`, `Employee Id`, `Sale Date`
