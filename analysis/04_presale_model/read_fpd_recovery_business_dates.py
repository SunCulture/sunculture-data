"""Read explicit repossession dates and completed recovery fieldwork evidence."""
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
    out=max((ROOT/'analysis/outputs').glob('fpd_recovery_warning_*/timing_history/manifest.json'),key=lambda p:p.stat().st_mtime).parent
    queries={
      'repo_forms':'''SELECT toString(id) id,toInt64OrNull(account_id) accountId,status,repossession_date,installation_date,outcome,is_active,toString(job_satisfaction_form_id) jsfId,created_at,updated_at FROM fma.repossession_form_details QUALIFY row_number() OVER(PARTITION BY id ORDER BY updated_at DESC,sync_at DESC)=1''',
      'repo_completed_jsfs':'''WITH a AS (SELECT * FROM fma.assignments QUALIFY row_number() OVER(PARTITION BY id ORDER BY updated_at DESC,sync_at DESC)=1),
      s AS (SELECT * FROM fma.schedules QUALIFY row_number() OVER(PARTITION BY id ORDER BY updated_at DESC,sync_at DESC)=1),
      j AS (SELECT * FROM fma.job_satisfaction_forms WHERE jsf_type='REPOSSESSION' QUALIFY row_number() OVER(PARTITION BY id ORDER BY updated_at DESC,sync_at DESC)=1)
      SELECT toString(j.id) jsfId,a.account_id accountId,j.jsf_status,j.engineer_recommendation,j.completed_date,j.approval_date,j.jsf_end_time,j.is_active FROM j LEFT JOIN s ON s.id=j.schedule_id LEFT JOIN a ON a.id=s.assignment_id'''
    }
    cfg=dotenv_values(ROOT/'.env');c=clickhouse_connect.get_client(host=cfg['HOST'],port=int(cfg.get('PORT',8443)),username=cfg['USER'],password=cfg['PASSWORD'],secure=True,send_receive_timeout=180)
    meta={'started_utc':datetime.now(timezone.utc).isoformat(),'queries':{}}
    try:
      for n,q in queries.items():
        f=c.query_df(q);p=out/(n+'.parquet');f.to_parquet(p,index=False);(out/(n+'.sql')).write_text(q);meta['queries'][n]={'rows':len(f),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()};print(n,len(f))
    finally:c.close();meta['finished_utc']=datetime.now(timezone.utc).isoformat();(out/'business_date_manifest.json').write_text(json.dumps(meta,indent=2))
if __name__=='__main__':main()
