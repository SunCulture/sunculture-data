WITH deleted AS (SELECT * FROM amt.deleted_records_audit QUALIFY row_number() OVER(PARTITION BY id ORDER BY sync_at DESC)=1),
    schedules AS (SELECT * FROM amt.installment_schedules WHERE paymentSequence=1 QUALIFY row_number() OVER(PARTITION BY id ORDER BY updatedAt DESC,sync_at DESC)=1),
    valid_schedules AS (SELECT * FROM schedules WHERE id NOT IN (SELECT recordId FROM deleted WHERE tableName='installment_schedules')),
    payments AS (SELECT * FROM amt.wallet_installment_payments QUALIFY row_number() OVER(PARTITION BY id ORDER BY updatedAt DESC,sync_at DESC)=1),
    valid_payments AS (SELECT * FROM payments WHERE id NOT IN (SELECT recordId FROM deleted WHERE tableName='wallet_installment_payments'))
    SELECT s.accountId,s.id schedule_id,s.expectedAmount,s.expectedDate,
      sumIf(coalesce(p.amountPaid,0),toDate(p.paymentDate)<=toDate(s.expectedDate)) AS paid_by_due,
      sumIf(coalesce(p.amountRefunded,0),toDate(p.refundDate)<=toDate(s.expectedDate)) AS refunded_by_due,
      countIf(p.amountPaid!=0 AND p.paymentDate IS NULL) missing_payment_dates,
      countIf(p.amountRefunded!=0 AND p.refundDate IS NULL) missing_refund_dates,
      countIf(p.id!=0 AND p.accountId!=s.accountId) allocation_account_conflicts
    FROM valid_schedules s LEFT JOIN valid_payments p ON p.instalmentScheduleId=s.id
    GROUP BY s.accountId,s.id,s.expectedAmount,s.expectedDate