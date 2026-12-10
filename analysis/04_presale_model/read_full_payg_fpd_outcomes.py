"""Read full PAYG FPD status and recovery outcomes without changing source data."""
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
    out=ROOT/'analysis/outputs'/('fpd_recovery_warning_'+datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S'));out.mkdir(parents=True)
    query=(SOURCE/'queries/fpd_status_full_cohort.sql').read_text().replace(' WHERE account_id IN ({account_ids})','')
    assert '{account_ids}' not in query
    queries={'payg_accounts':'''SELECT account_id AS accountId,customerId,trimBoth(status) status,companyRegion,country_name,product,sale_date,
      repossessionDate,Repossession_created_at,writeOffDate,_generated_at FROM marts.mart_accounts
      QUALIFY row_number() OVER(PARTITION BY account_id ORDER BY _generated_at DESC)=1''',
      'full_fpd':query,
      'recovery_dates':'''WITH deleted AS (SELECT * FROM amt.deleted_records_audit QUALIFY row_number() OVER(PARTITION BY id ORDER BY sync_at DESC)=1),
      r AS (SELECT * FROM amt.repossessions QUALIFY row_number() OVER(PARTITION BY id ORDER BY updatedAt DESC,sync_at DESC)=1),
      w AS (SELECT * FROM amt.writeoffs QUALIFY row_number() OVER(PARTITION BY id ORDER BY updatedAt DESC,sync_at DESC)=1)
      SELECT accountId,'Repo' kind,createdAt AS source_created_at,CAST(NULL AS Nullable(Date32)) business_date,CAST(repossessionType AS Nullable(String)) detail
      FROM r WHERE id NOT IN (SELECT recordId FROM deleted WHERE tableName='repossessions')
      UNION ALL SELECT accountId,'Write-off',createdAt,woDate,toString(type) FROM w WHERE id NOT IN (SELECT recordId FROM deleted WHERE tableName='writeoffs')''',
      'payg_ids':'''SELECT account_id accountId FROM (SELECT * FROM marts.mart_accounts QUALIFY row_number() OVER(PARTITION BY account_id ORDER BY _generated_at DESC)=1) WHERE upper(trimBoth(accountType))='PAYG' '''}
    cfg=dotenv_values(ROOT/'.env');c=clickhouse_connect.get_client(host=cfg['HOST'],port=int(cfg.get('PORT',8443)),username=cfg['USER'],password=cfg['PASSWORD'],secure=True,send_receive_timeout=240,settings={'max_execution_time':200})
    meta={'started_utc':datetime.now(timezone.utc).isoformat(),'scope':'All current PAYG accounts across all company regions; current-status repo/write-off outcomes; no score/date eligibility cuts','fpd_revision':'f046dc27cd6aa44f93c52c2b1569d2c28149de2a','queries':{}}
    try:
      for name,q in queries.items():
        f=c.query_df(q);p=out/(name+'.parquet');f.to_parquet(p,index=False);(out/(name+'.sql')).write_text(q);meta['queries'][name]={'rows':len(f),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()};print(name,len(f),flush=True)
    finally:c.close();meta['finished_utc']=datetime.now(timezone.utc).isoformat();(out/'manifest.json').write_text(json.dumps(meta,indent=2));print('OUTPUT',out)
if __name__=='__main__':main()
