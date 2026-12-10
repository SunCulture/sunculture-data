"""Calendar-day first-payment evidence; keep separate from production FPD flag."""
from pathlib import Path
from datetime import datetime,timezone
import hashlib,json
import clickhouse_connect
from dotenv import dotenv_values
import os
ANALYSIS=Path(__file__).resolve().parent
ROOT=Path(os.environ.get('PRESALE_SOURCE_ROOT',str(ANALYSIS.parents[2]/'pre-sale-model-v2')))
def main():
    out=max((ROOT/'analysis/outputs').glob('fpd_recovery_warning_*/manifest.json'),key=lambda p:p.stat().st_mtime).parent
    cfg=dotenv_values(ROOT/'.env');c=clickhouse_connect.get_client(host=cfg['HOST'],port=int(cfg.get('PORT',8443)),username=cfg['USER'],password=cfg['PASSWORD'],secure=True,send_receive_timeout=240,settings={'max_execution_time':200})
    sql='''WITH deleted AS (SELECT * FROM amt.deleted_records_audit QUALIFY row_number() OVER(PARTITION BY id ORDER BY sync_at DESC)=1),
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
    GROUP BY s.accountId,s.id,s.expectedAmount,s.expectedDate'''
    started=datetime.now(timezone.utc).isoformat()
    try:
        f=c.query_df(sql);path=out/'due_day_evidence_v2.parquet';f.to_parquet(path,index=False);(out/'due_day_evidence_v2.sql').write_text(sql)
        (out/'due_day_manifest_v2.json').write_text(json.dumps({'started_utc':started,'finished_utc':datetime.now(timezone.utc).isoformat(),'rows':len(f),'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'scope':'All available first schedules, restricted to current PAYG IDs offline; refunds applied by recorded refund date. Evidence uses current source versions. Unmatched LEFT JOIN payment defaults are not allocation conflicts.'},indent=2));print('Schedule groups',len(f))
    finally:c.close()
if __name__=='__main__':main()
