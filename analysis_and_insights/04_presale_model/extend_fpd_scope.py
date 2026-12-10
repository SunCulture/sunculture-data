"""Apply the production FPD definition to the full frozen cohort, across countries."""
from pathlib import Path
from datetime import datetime,timezone
import subprocess
import hashlib
import json
import pandas as pd
import clickhouse_connect
from dotenv import dotenv_values

ROOT=Path(__file__).resolve().parent
SOURCE=ROOT.parents[2]/'pre-sale-model-v2'
PIPELINE=ROOT.parents[2]/'data-pipeline-v2'
DATA=ROOT/'data/fpd_source_audit'


def main():
    args=['git','-c','safe.directory='+PIPELINE.as_posix(),'-C',str(PIPELINE)]
    revision='f046dc27cd6aa44f93c52c2b1569d2c28149de2a'  # Reviewed production definition; do not follow a moving branch
    spec=subprocess.check_output(args+['show',revision+':dagster_pipeline/schemas/clickhouse/marts/mart_accounts_fpd_summary.yml'],text=True,encoding='utf-8')
    body=spec.split('  query: |\n',1)[1].split('\n# ',1)[0]
    sql='\n'.join(line[4:] if line.startswith('    ') else line for line in body.splitlines()).strip()
    p=pd.read_csv(ROOT/'data/fpd_20261111/cohort.csv')
    ids=','.join(str(int(i)) for i in p.accountId)
    sql=sql.replace('FROM marts.mart_accounts','FROM marts.mart_accounts WHERE account_id IN ('+ids+')')
    assert "and companyRegion = 'kenya'" in sql
    sql=sql.replace("and companyRegion = 'kenya'",'-- Country restriction removed for the frozen mixed-country cohort')
    (ROOT/'queries').mkdir(exist_ok=True)
    # Version source logic without embedding customer identifiers.
    template=sql.replace(ids,'{account_ids}')
    (ROOT/'queries/fpd_status_full_cohort.sql').write_text('-- Production source revision: '+revision+'\n'+template+'\n',encoding='utf-8')
    cfg=dotenv_values(SOURCE/'.env')
    ch=clickhouse_connect.get_client(host=cfg['HOST'],port=int(cfg.get('PORT',8443)),username=cfg['USER'],password=cfg['PASSWORD'],secure=True,connect_timeout=15,send_receive_timeout=180,settings={'max_execution_time':150})
    started=datetime.now(timezone.utc).isoformat()
    try:
        result=ch.query_df(sql)
        result.to_csv(DATA/'full_scope_fpd.csv',index=False)
        print('Full scope FPD rows',len(result),flush=True)
    finally:ch.close()
    manifest={'pipeline_revision':revision,'started_utc':started,'finished_utc':datetime.now(timezone.utc).isoformat(),'query_template_sha256':hashlib.sha256(template.encode()).hexdigest(),'change':'Remove companyRegion=kenya; restrict to frozen account IDs. All other production FPD logic retained.'}
    (DATA/'full_scope_manifest.json').write_text(json.dumps(manifest,indent=2),encoding='utf-8')


if __name__=='__main__':main()
