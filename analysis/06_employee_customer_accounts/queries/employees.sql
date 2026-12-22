-- Employees (amt.employees, latest record per employee) with their primary role, one row per ID number,
-- to find employees who are also customers (matched to mart_accounts on identification_number).
-- The ID number is hashed the same way as id_key in customer_accounts.sql, so this file carries no raw IDs.
-- IDs of 5 characters or fewer are left out (placeholders such as '0').
WITH
--------------------- amt - employees ----------------------------------
employees_cte as (
    select *
    from (
        SELECT createdAt,
        endDate,
        id,
        identificationNumber,
        status,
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
--------------------- one employee record per ID number (the most recently created) ----------------------------------
employee_ids_cte as (
    select *
    from (
        select e.id as employee_id,
            e.id_number as id_number,
            e.status as employee_status,
            e.createdAt as employee_createdAt,
            e.endDate as employee_endDate,
            nullIf(v.name, '') as employee_role,
            row_number() over (partition by e.id_number order by e.createdAt desc) as id_rnk
        from employees_cte e
        left join view_types_cte v on v.id = e.primaryRoleId
        where length(e.id_number) > 5
    ) where id_rnk = 1
    )
--------------------- agg ----------------------------------
select toString(cityHash64(id_number)) as id_key,
    employee_id,
    employee_status,
    employee_role,
    employee_createdAt,
    employee_endDate
from employee_ids_cte
