"""Read source records needed to reconcile onboarding dates and FPD scope."""
from pathlib import Path
from datetime import datetime,timezone
import hashlib
import json
import pandas as pd
import clickhouse_connect
from dotenv import dotenv_values

ROOT=Path(__file__).resolve().parent
SOURCE=ROOT.parents[2]/'pre-sale-model-v2'
DATA=ROOT/'data/fpd_source_audit'


def main():
    p=pd.read_csv(ROOT/'data/fpd_20261111/cohort.csv')
    ids=','.join(str(int(i)) for i in p.accountId)
    queries={
      'score_records':"""SELECT * EXCEPT rnk FROM (
        SELECT id,cdsId,accountId,leadId,creditScore,creditScoreDate,cds1CompletionDate,cds2CompletionDate,
        createdAt,updatedAt,sync_at,is_migrated,cdsSource,
        row_number() OVER (PARTITION BY id ORDER BY updatedAt DESC,sync_at DESC) rnk
        FROM `sales-service`.cds WHERE accountId IN ({account_ids})
      ) WHERE rnk=1""",
      'account_dates':"""SELECT * EXCEPT rnk FROM (
        SELECT id AS accountId,createdAt,updatedAt,jsfDate,firstInstallmentDate,installationDate,
        fullDepositDate,expectedStartDate,manualDate,isMigrated,parentAccountId,
        row_number() OVER (PARTITION BY id ORDER BY updatedAt DESC,sync_at DESC) rnk
        FROM amt.accounts WHERE id IN ({account_ids})
      ) WHERE rnk=1""",
      'official_fpd':"SELECT * FROM marts.mart_accounts_fpd_summary WHERE accountId IN ({account_ids})",
      'account_scope':"""SELECT * EXCEPT rnk FROM (
        SELECT account_id AS accountId,accountType,status,companyRegion,_generated_at,
        row_number() OVER (PARTITION BY account_id ORDER BY _generated_at DESC) rnk
        FROM marts.mart_accounts WHERE account_id IN ({account_ids})
      ) WHERE rnk=1"""
    }
    cfg=dotenv_values(SOURCE/'.env')
    ch=clickhouse_connect.get_client(host=cfg['HOST'],port=int(cfg.get('PORT',8443)),username=cfg['USER'],password=cfg['PASSWORD'],secure=True,connect_timeout=15,send_receive_timeout=180,settings={'max_execution_time':150})
    manifest={'started_utc':datetime.now(timezone.utc).isoformat(),'queries':{}}
    try:
        for name,sql in queries.items():
            frame=ch.query_df(sql.replace('{account_ids}',ids))
            path=DATA/(name+'.csv');frame.to_csv(path,index=False)
            (DATA/(name+'.sql')).write_text(sql.replace('{account_ids}',ids),encoding='utf-8')
            manifest['queries'][name]={'rows':len(frame),'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}
            print(name,len(frame),flush=True)
    finally:
        ch.close()
        manifest['finished_utc']=datetime.now(timezone.utc).isoformat()
        (DATA/'audit_manifest.json').write_text(json.dumps(manifest,indent=2),encoding='utf-8')


if __name__=='__main__':main()
