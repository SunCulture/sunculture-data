"""Recover business-event dates; do not equate warehouse creation with recovery."""
from pathlib import Path
from datetime import datetime,timezone
import json,hashlib
import clickhouse_connect
from dotenv import dotenv_values
import os
ANALYSIS=Path(__file__).resolve().parent
ROOT=Path(os.environ.get('PRESALE_SOURCE_ROOT',str(ANALYSIS.parents[2]/'pre-sale-model-v2')))
SOURCE=ANALYSIS
def main():
    out=max((ROOT/'analysis/outputs').glob('fpd_recovery_warning_*/analysis_manifest.json'),key=lambda p:p.stat().st_mtime).parent/'timing_history';out.mkdir(exist_ok=True)
    queries={
      'source_columns':"SELECT database,table,name,type FROM system.columns WHERE database NOT IN ('system','test','information_schema','INFORMATION_SCHEMA') AND (positionCaseInsensitive(table,'reposs')>0 OR positionCaseInsensitive(table,'writeoff')>0 OR (database='fma' AND table IN ('job_satisfaction_forms','assignments','schedules'))) ORDER BY database,table,position",
      'jsf_outcomes':"SELECT jsf_type,engineer_recommendation,jsf_status,count() n FROM fma.job_satisfaction_forms GROUP BY jsf_type,engineer_recommendation,jsf_status ORDER BY n DESC",
      'status_history':"SELECT id,toInt64OrNull(account_id) accountId,current_status,initial_status,status_date,created_at,updated_at FROM amt.account_status_change WHERE upper(trimBoth(current_status)) IN ('REPOSSESSION','WRITE OFF','WRITE-OFF') OR upper(trimBoth(initial_status)) IN ('REPOSSESSION','WRITE OFF','WRITE-OFF') QUALIFY row_number() OVER(PARTITION BY id ORDER BY updated_at DESC,sync_at DESC)=1",
      'writeoffs_business':"WITH d AS (SELECT * FROM amt.deleted_records_audit QUALIFY row_number() OVER(PARTITION BY id ORDER BY sync_at DESC)=1),w AS (SELECT * FROM amt.writeoffs QUALIFY row_number() OVER(PARTITION BY id ORDER BY updatedAt DESC,sync_at DESC)=1) SELECT id,accountId,woDate,createdAt,type,updatedAt FROM w WHERE id NOT IN (SELECT recordId FROM d WHERE tableName='writeoffs')"
    }
    cfg=dotenv_values(ROOT/'.env');c=clickhouse_connect.get_client(host=cfg['HOST'],port=int(cfg.get('PORT',8443)),username=cfg['USER'],password=cfg['PASSWORD'],secure=True,send_receive_timeout=180,settings={'max_execution_time':150})
    meta={'started_utc':datetime.now(timezone.utc).isoformat(),'queries':{}}
    try:
      for n,q in queries.items():
        f=c.query_df(q);p=out/(n+'.parquet');f.to_parquet(p,index=False);(out/(n+'.sql')).write_text(q);meta['queries'][n]={'rows':len(f),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()};print(n,len(f),flush=True)
        if n in ['source_columns','jsf_outcomes']:print(f.to_string(index=False),flush=True)
    finally:c.close();meta['finished_utc']=datetime.now(timezone.utc).isoformat();(out/'manifest.json').write_text(json.dumps(meta,indent=2));print('OUTPUT',out)
if __name__=='__main__':main()
