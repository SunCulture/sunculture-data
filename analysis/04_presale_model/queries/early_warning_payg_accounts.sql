SELECT account_id AS accountId,customerId,trimBoth(status) status,companyRegion,country_name,product,sale_date,
      repossessionDate,Repossession_created_at,writeOffDate,_generated_at FROM marts.mart_accounts
      QUALIFY row_number() OVER(PARTITION BY account_id ORDER BY _generated_at DESC)=1