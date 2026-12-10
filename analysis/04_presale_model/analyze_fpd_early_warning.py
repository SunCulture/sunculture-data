"""All-PAYG and frozen-cohort early-warning associations with explicit unknowns."""
from pathlib import Path
import json,hashlib
import pandas as pd
import os
ANALYSIS=Path(__file__).resolve().parent
ROOT=Path(os.environ.get('PRESALE_SOURCE_ROOT',str(ANALYSIS.parents[2]/'pre-sale-model-v2')))
SOURCE=ANALYSIS

def summarize(a):
    rows=[]
    for outcome in ['Repossession','Write-off','Combined']:
        g=a[a.Outcome.eq(outcome)] if outcome!='Combined' else a[a.Loss]
        rows.append({'Outcome':outcome,'Accounts':len(g),'FPD':int(g.is_fpd.eq(1).sum()),'Not FPD':int(g.is_fpd.eq(0).sum()),'Unavailable':int(g.is_fpd.isna().sum())})
    return pd.DataFrame(rows)

def main():
    out=max((ROOT/'analysis/outputs').glob('fpd_recovery_warning_*/manifest.json'),key=lambda p:p.stat().st_mtime).parent
    a=pd.read_parquet(out/'payg_accounts.parquet').merge(pd.read_parquet(out/'payg_ids.parquet'),on='accountId',validate='one_to_one')
    f=pd.read_parquet(out/'full_fpd.parquet');assert a.accountId.is_unique and f.accountId.is_unique
    a=a.merge(f[['accountId','is_fpd','first_expected_date']],on='accountId',how='left',validate='one_to_one');a['is_fpd']=a.is_fpd.astype('float64')
    a['Outcome']=a.status.str.strip().str.upper().map({'REPOSSESSION':'Repossession','WRITE OFF':'Write-off','WRITE-OFF':'Write-off'}).fillna('Other current status');a['Loss']=a.Outcome.ne('Other current status')
    a['FPD group']=a.is_fpd.map({1:'FPD',0:'Not FPD'}).fillna('Unavailable')
    main=summarize(a);main.to_csv(out/'all_payg_recovery_by_fpd.csv',index=False)
    group=a.groupby('FPD group').agg(Accounts=('accountId','size'),Losses=('Loss','sum'));group['Observed recovery rate']=group.Losses/group.Accounts;group.to_csv(out/'all_payg_warning_rates.csv')
    frozen=pd.read_csv(SOURCE/'data/fpd_source_audit/account_fpd_corrected.csv');frozen['Outcome']=frozen.accountStatus.map({'Repossession':'Repossession','Write Off':'Write-off'}).fillna('Other current status');frozen['Loss']=frozen.Outcome.ne('Other current status')
    dashboard=summarize(frozen);dashboard.to_csv(out/'dashboard_recovery_by_fpd.csv',index=False)
    a['business_outcome_date']=pd.to_datetime(a.repossessionDate).where(a.Outcome.eq('Repossession'),pd.to_datetime(a.writeOffDate));a['due']=pd.to_datetime(a.first_expected_date)
    a['Timing']='Unavailable outcome/due date'
    valid=a.Loss&a.business_outcome_date.notna()&a.due.notna()
    a.loc[valid,'Timing']='Outcome on/before first due date'
    before=valid&a.business_outcome_date.dt.normalize().gt(a.due.dt.normalize());a.loc[before,'Timing']='First due before recorded outcome'
    a['Days from first due to outcome']=(a.business_outcome_date.dt.normalize()-a.due.dt.normalize()).dt.days
    timing=a[a.Loss].groupby(['Outcome','FPD group','Timing']).size().rename('Accounts');timing.to_csv(out/'outcome_timing_checks.csv')
    country=a[a.Loss].groupby(['companyRegion','Outcome','FPD group']).size().rename('Accounts');country.to_csv(out/'recovery_by_country.csv')
    # Separate audit of actual net allocations by due day. No silent changes to production flags.
    s=pd.read_parquet(out/'due_day_evidence_v2.parquet');n=s.groupby('accountId').size();s['schedule_groups']=s.accountId.map(n)
    s['cash_check']='Unresolved schedule/payment evidence'
    due=pd.to_datetime(s.expectedDate);mature=due.lt(pd.Timestamp('2026-11-11'))
    good=mature&s.expectedAmount.notna()&s.expectedAmount.gt(0)&s.schedule_groups.eq(1)&s.missing_payment_dates.eq(0)&s.missing_refund_dates.eq(0)&s.allocation_account_conflicts.eq(0)
    net=s.paid_by_due.astype(float)-s.refunded_by_due.astype(float)
    s.loc[good,'cash_check']='Not late by due-day evidence';s.loc[good&net.add(.005).lt(s.expectedAmount.astype(float)),'cash_check']='1+ days late by due-day evidence'
    s.loc[due.ge(pd.Timestamp('2026-11-11')),'cash_check']='Less than one full day past due / future'
    unique=s[s.schedule_groups.eq(1)][['accountId','cash_check']];a=a.merge(unique,on='accountId',how='left',validate='one_to_one');a['cash_check']=a.cash_check.fillna('Unresolved schedule/payment evidence')
    cash=a[a.Loss].groupby(['Outcome','FPD group','cash_check']).size().rename('Accounts');cash.to_csv(out/'recovery_due_day_crosscheck.csv')
    cash_groups=a.groupby('cash_check').agg(Accounts=('accountId','size'),Losses=('Loss','sum'));cash_groups['Observed recovery rate']=cash_groups.Losses/cash_groups.Accounts;cash_groups.to_csv(out/'due_day_warning_rates.csv')
    lead=a[a.Loss&a.is_fpd.eq(1)&a.Timing.eq('First due before recorded outcome')]['Days from first due to outcome'].agg(['count','median','mean'])
    a.to_parquet(out/'account_recovery_analysis.parquet',index=False)
    print('ALL PAYG\n'+main.to_string(index=False));print('GROUP RATES\n'+group.to_string());print('DASHBOARD\n'+dashboard.to_string(index=False));print('TIMING\n'+timing.to_string());print('DUE DAY CROSSCHECK\n'+cash.to_string());print('DUE DAY RATES\n'+cash_groups.to_string());print('POSITIVE DUE-TO-OUTCOME LEAD\n'+lead.to_string())
    assert all(main.FPD+main['Not FPD']+main.Unavailable==main.Accounts)
    assert dashboard.loc[dashboard.Outcome.eq('Combined'),'Accounts'].item()==1887
    meta={'all_payg_accounts':len(a),'current_repo_writeoff_accounts':int(a.Loss.sum()),'all_payg_table':main.to_dict('records'),'dashboard_table':dashboard.to_dict('records'),'raw_snapshot_manifest':str(out/'manifest.json'),'timing_note':'Business outcome dates are current source values, not verified immutable event history. No batch score dates used. Recorded FPD may depend on later allocations/refunds.','cash_check_note':'Current source schedules/net allocations evaluated against due calendar day, separately from production flags; ambiguous dates, conflicts and multiple schedules stay unresolved.','input_hashes':{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in [out/'payg_accounts.parquet',out/'payg_ids.parquet',out/'full_fpd.parquet',out/'due_day_evidence_v2.parquet']}}
    (out/'analysis_manifest.json').write_text(json.dumps(meta,indent=2));print('OUTPUT',out)

if __name__=='__main__':main()
