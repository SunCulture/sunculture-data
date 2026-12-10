from pathlib import Path
from datetime import datetime, timezone
import json, hashlib
import pandas as pd
import clickhouse_connect
from dotenv import dotenv_values

import os
ROOT=Path(__file__).resolve().parent
BASE=Path(os.environ.get('SUNCULTURE_ROOT',str(ROOT.parents[2])))
OUT=ROOT/'data'/('fpd_obligation_audit_'+datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S'))

def main():
    OUT.mkdir(parents=True)
    cohort=pd.read_csv(ROOT/'data/fpd_source_audit/account_fpd_corrected.csv')
    missing=cohort[cohort.creditScore.gt(.5)&cohort.is_fpd.isna()]
    assert len(missing)==27
    ids=','.join(str(int(x)) for x in missing.accountId)
    cfg=dotenv_values(BASE/'pre-sale-model-v2/.env')
    ch=clickhouse_connect.get_client(host=cfg['HOST'],port=int(cfg.get('PORT',8443)),username=cfg['USER'],password=cfg['PASSWORD'],secure=True,connect_timeout=15,send_receive_timeout=120,settings={'max_execution_time':100})
    manifest={'started_utc':datetime.now(timezone.utc).isoformat(),'high_unknowns':27,'queries':{}}
    def read(name,sql):
        f=ch.query_df(sql);p=OUT/(name+'.csv');f.to_csv(p,index=False)
        (OUT/(name+'.sql')).write_text(sql,encoding='utf-8')
        manifest['queries'][name]={'rows':len(f),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
        print(name,len(f),flush=True)
        return f
    try:
        schema=read('schemas',"SELECT database,table,name,type FROM system.columns WHERE (database='amt' AND table IN ('account_status_change','account_payplans','account_logs','installment_schedules','wallet_installment_payments','installment_payments','installment_payments_history','accounts','deleted_records_audit')) OR (database='fma' AND (positionCaseInsensitive(table,'install')>0 OR positionCaseInsensitive(table,'job_sheet')>0)) ORDER BY database,table,position")
        for table,key in [('accounts','id'),('account_status_change','account_id'),('account_payplans','accountId'),('account_logs','accountId'),('installment_schedules','accountId'),('wallet_installment_payments','accountId'),('installment_payments','accountId'),('installment_payments_history','accountId')]:
            if key not in set(schema[schema.table.eq(table)].name):continue
            read(table,f'SELECT * FROM amt.{table} WHERE toInt64OrNull(toString({key})) IN ({ids})')
        read('replacement_accounts',f'SELECT * FROM amt.accounts WHERE parentAccountId IN ({ids})')
        read('deletion_records',f"SELECT * FROM amt.deleted_records_audit WHERE (tableName='accounts' AND recordId IN ({ids})) OR (tableName='installment_schedules' AND recordId IN (SELECT id FROM amt.installment_schedules WHERE accountId IN ({ids}))) OR (tableName='wallet_installment_payments' AND recordId IN (SELECT id FROM amt.wallet_installment_payments WHERE accountId IN ({ids})))")
        read('installation_evidence',f'''WITH a AS (SELECT * FROM fma.assignments WHERE account_id IN ({ids}) QUALIFY row_number() OVER(PARTITION BY id ORDER BY updated_at DESC,sync_at DESC)=1),
        s AS (SELECT * FROM fma.schedules QUALIFY row_number() OVER(PARTITION BY id ORDER BY updated_at DESC,sync_at DESC)=1),
        j AS (SELECT * FROM fma.job_satisfaction_forms QUALIFY row_number() OVER(PARTITION BY id ORDER BY updated_at DESC,sync_at DESC)=1)
        SELECT a.account_id,toString(a.id) assignmentId,a.assignment_type,a.is_active assignmentActive,
        toString(s.id) scheduleId,toString(j.id) jsfId,j.jsf_type,j.jsf_status,j.engineer_recommendation,j.completed_date,j.approval_date,j.is_active jsfActive
        FROM a LEFT JOIN s ON s.assignment_id=a.id LEFT JOIN j ON j.schedule_id=s.id''')
        read('related_tables',"SELECT database,name FROM system.tables WHERE database NOT IN ('system','information_schema','INFORMATION_SCHEMA','test') AND (match(lower(name),'install|activat|contract|migration|job_sheet|payplan|wallet|payment')) ORDER BY database,name")
    finally:
        ch.close();manifest['finished_utc']=datetime.now(timezone.utc).isoformat()
        (OUT/'manifest.json').write_text(json.dumps(manifest,indent=2))
        print('OUTPUT',OUT,flush=True)

if __name__=='__main__':main()
