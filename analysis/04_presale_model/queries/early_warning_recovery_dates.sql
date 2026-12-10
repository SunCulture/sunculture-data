WITH deleted AS (SELECT * FROM amt.deleted_records_audit QUALIFY row_number() OVER(PARTITION BY id ORDER BY sync_at DESC)=1),
      r AS (SELECT * FROM amt.repossessions QUALIFY row_number() OVER(PARTITION BY id ORDER BY updatedAt DESC,sync_at DESC)=1),
      w AS (SELECT * FROM amt.writeoffs QUALIFY row_number() OVER(PARTITION BY id ORDER BY updatedAt DESC,sync_at DESC)=1)
      SELECT accountId,'Repo' kind,createdAt AS source_created_at,CAST(NULL AS Nullable(Date32)) business_date,CAST(repossessionType AS Nullable(String)) detail
      FROM r WHERE id NOT IN (SELECT recordId FROM deleted WHERE tableName='repossessions')
      UNION ALL SELECT accountId,'Write-off',createdAt,woDate,toString(type) FROM w WHERE id NOT IN (SELECT recordId FROM deleted WHERE tableName='writeoffs')