"""Day-1 landmark analysis with equal 180/365-day follow-up and explicit date unknowns."""
from pathlib import Path
import json,math,hashlib
import pandas as pd
import os
ANALYSIS=Path(__file__).resolve().parent
ROOT=Path(os.environ.get('PRESALE_SOURCE_ROOT',str(ANALYSIS.parents[2]/'pre-sale-model-v2')))
SOURCE=ANALYSIS

def wilson(k,n):
    if not n:return [None,None]
    z=1.96;p=k/n;den=1+z*z/n;c=(p+z*z/2/n)/den;r=z*math.sqrt(p*(1-p)/n+z*z/4/n/n)/den;return [c-r,c+r]

def main():
    base=max((ROOT/'analysis/outputs').glob('fpd_recovery_warning_*/analysis_manifest.json'),key=lambda p:p.stat().st_mtime).parent
    out=base/'fixed_horizons';out.mkdir(exist_ok=True);hist=base/'timing_history'
    a=pd.read_parquet(base/'account_recovery_analysis.parquet')
    h=pd.read_parquet(hist/'status_history.parquet');w=pd.read_parquet(hist/'writeoffs_business.parquet');r=pd.read_parquet(hist/'repo_forms.parquet');j=pd.read_parquet(hist/'repo_completed_jsfs.parquet').rename(columns=lambda c:c.removeprefix('j.'))
    records=[];positive=set()
    def add(frame,kind,date,source,idcol='accountId'):
        for row in frame[[idcol,date]].itertuples(index=False,name=None):
            aid,dt=row
            if pd.isna(aid):continue
            aid=int(aid);positive.add((aid,kind))
            if pd.notna(dt):records.append({'accountId':aid,'kind':kind,'date':pd.Timestamp(dt).normalize(),'source':source})
    status=h.current_status.str.strip().str.upper()
    add(h[status.eq('REPOSSESSION')],'Repo','status_date','status_date')
    add(h[status.isin(['WRITE OFF','WRITE-OFF'])],'Write-off','status_date','status_date')
    # An exit from a recovery state establishes a previous event but not its date.
    for row in h[['accountId','initial_status']].itertuples(index=False):
        if pd.notna(row.accountId):
            value=str(row.initial_status).strip().upper()
            if value in ['REPOSSESSION','WRITE OFF','WRITE-OFF']:positive.add((int(row.accountId),'Repo' if value=='REPOSSESSION' else 'Write-off'))
    add(w,'Write-off','woDate','writeoff_woDate')
    add(r[r.outcome.str.upper().eq('REPOSSESSED')&r.is_active.eq(1)],'Repo','repossession_date','repo_form_date')
    add(j[j.engineer_recommendation.eq('Repossessed')&j.jsf_status.isin(['COMPLETED','APPROVED','PENDING_PAYMENT'])&j.is_active.eq(1)],'Repo','completed_date','completed_repo_JSF')
    raw=pd.read_parquet(base/'recovery_dates.parquet')
    for row in raw[['accountId','kind']].itertuples(index=False):positive.add((int(row.accountId),row.kind))
    for row in a[a.Loss][['accountId','Outcome']].itertuples(index=False):positive.add((int(row.accountId),'Repo' if row.Outcome=='Repossession' else 'Write-off'))
    events=pd.DataFrame(records);events=events[events.accountId.isin(a.accountId)].drop_duplicates();events.to_parquet(out/'business_date_evidence.parquet',index=False)
    # One earliest date per source/kind; disagreement between sources stays unresolved.
    dates=events.groupby(['accountId','kind','source']).date.min().reset_index()
    dates=dates.groupby(['accountId','kind']).agg(min_date=('date','min'),max_date=('date','max'),sources=('source','nunique')).reset_index()
    mapping={(int(x.accountId),x.kind):x for x in dates.itertuples(index=False)}
    payg_ids=set(a.accountId)
    positive={key for key in positive if key[0] in payg_ids}
    account_events={}
    for aid,kind in positive:
        e=mapping.get((aid,kind));record=account_events.setdefault(aid,{'dates':[],'missing':False,'conflict':False})
        if e is None:record['missing']=True
        elif e.min_date!=e.max_date:record['conflict']=True
        else:record['dates'].append(e.min_date)
    a['event_date']=pd.NaT;a['timeline']='No recovery record found'
    for ix,row in a.iterrows():
        entry=account_events.get(int(row.accountId))
        if entry:
            a.loc[ix,'timeline']='Missing recovery business date' if entry['missing'] else 'Conflicting business dates' if entry['conflict'] else 'Dated recovery event'
            if entry['dates']:a.loc[ix,'event_date']=min(entry['dates'])
    a['signal']=a.cash_check.map({'1+ days late by due-day evidence':'FPD','Not late by due-day evidence':'Not FPD'})
    # Comparable existing reporting population, not refunded/unactivated schedule artefacts.
    a['base_eligible']=a.is_fpd.notna()&a.signal.notna()&a.due.notna()
    a['landmark']=pd.to_datetime(a.due).dt.normalize()+pd.Timedelta(days=1)
    asof=pd.Timestamp('2026-11-11');outputs=[];flow=[]
    for horizon in [180,365]:
        mature=a.base_eligible & (a.landmark+pd.Timedelta(days=horizon)).le(asof)
        prior=mature&a.timeline.eq('Dated recovery event')&a.event_date.le(a.landmark)
        eligible=mature&~prior
        unknown=eligible&a.timeline.isin(['Missing recovery business date','Conflicting business dates'])
        event=eligible&a.timeline.eq('Dated recovery event')&a.event_date.gt(a.landmark)&a.event_date.le(a.landmark+pd.Timedelta(days=horizon))
        a['outcome_'+str(horizon)]=pd.Series(pd.NA,index=a.index,dtype='Int64');a.loc[eligible&~unknown,'outcome_'+str(horizon)]=event[eligible&~unknown].astype(int)
        flow.append({'horizon_days':horizon,'all_payg':len(a),'reporting_fpd_available':int(a.is_fpd.notna().sum()),'usable_day1_signal':int(a.base_eligible.sum()),'not_yet_full_followup':int((a.base_eligible&~mature).sum()),'mature':int(mature.sum()),'loss_before_or_on_day1':int(prior.sum()),'eligible_including_unknown_outcomes':int(eligible.sum()),'unknown_outcome_date':int(unknown.sum()),'classified':int((eligible&~unknown).sum())})
        for scope,subset in [('All eligible',pd.Series(True,index=a.index)),('Kenya',a.companyRegion.eq('kenya')),('First due from 2025',pd.to_datetime(a.due).ge('2025-01-01'))]:
            for signal in ['FPD','Not FPD']:
                mask=eligible&subset&a.signal.eq(signal);known=mask&~unknown;k=int((event&mask).sum());n=int(known.sum());u=int((mask&unknown).sum());total=int(mask.sum())
                outputs.append({'scope':scope,'horizon_days':horizon,'signal':signal,'eligible':total,'known':n,'unknown':u,'events':k,'rate':k/n if n else None,'risk_lower_bound':k/total if total else None,'risk_upper_bound':(k+u)/total if total else None,'wilson_low':wilson(k,n)[0],'wilson_high':wilson(k,n)[1]})
    result=pd.DataFrame(outputs);result.to_csv(out/'risk_by_fixed_horizon.csv',index=False);pd.DataFrame(flow).to_csv(out/'cohort_flow.csv',index=False)
    a.to_parquet(out/'account_fixed_horizon_analysis.parquet',index=False)
    # Independent hand counts of the final 2x2 tables and capture rates.
    perf=[]
    for horizon in [180,365]:
        d=a[a['outcome_'+str(horizon)].notna()];tp=int((d.signal.eq('FPD')&d['outcome_'+str(horizon)].eq(1)).sum());fn=int((d.signal.eq('Not FPD')&d['outcome_'+str(horizon)].eq(1)).sum());fp=int((d.signal.eq('FPD')&d['outcome_'+str(horizon)].eq(0)).sum());tn=int((d.signal.eq('Not FPD')&d['outcome_'+str(horizon)].eq(0)).sum())
        perf.append({'horizon_days':horizon,'TP':tp,'FN':fn,'FP':fp,'TN':tn,'capture':tp/(tp+fn),'flagged_loss_rate':tp/(tp+fp),'unflagged_loss_rate':fn/(fn+tn),'risk_ratio':(tp/(tp+fp))/(fn/(fn+tn))})
        assert tp+fn+fp+tn==len(d)
    pd.DataFrame(perf).to_csv(out/'warning_performance.csv',index=False)
    standard=[];lead=[]
    for horizon in [180,365]:
        d=a[a['outcome_'+str(horizon)].notna()].copy();d['due_quarter']=pd.to_datetime(d.due).dt.to_period('Q').astype(str)
        cells=d.groupby(['companyRegion','due_quarter','signal']).agg(n=('accountId','size'),events=('outcome_'+str(horizon),'sum')).reset_index()
        own=cells[cells.signal.eq('FPD')].merge(cells[cells.signal.eq('Not FPD')],on=['companyRegion','due_quarter'],suffixes=('_fpd','_peer'))
        own=own[own.n_fpd.ge(20)&own.n_peer.ge(20)];n=int(own.n_fpd.sum());observed=float(own.events_fpd.sum()/n);reference=float((own.n_fpd*own.events_peer/own.n_peer).sum()/n)
        standard.append({'horizon_days':horizon,'strata':'Country x first-due calendar quarter; minimum 20 in each group','FPD_supported':n,'FPD_total':int(d.signal.eq('FPD').sum()),'FPD_rate':observed,'matched_peer_rate':reference,'ratio':observed/reference,'cells':len(own)})
        losses=d[d.signal.eq('FPD')&d['outcome_'+str(horizon)].eq(1)]
        days=(losses.event_date-losses.landmark).dt.days
        lead.append({'horizon_days':horizon,'cases':len(days),'median_warning_lead_days':float(days.median()),'mean_warning_lead_days':float(days.mean()),'min_lead':int(days.min()),'max_lead':int(days.max())})
    pd.DataFrame(standard).to_csv(out/'cohort_country_standardization.csv',index=False);pd.DataFrame(lead).to_csv(out/'warning_lead_time.csv',index=False)
    a.groupby(['Outcome','timeline']).size().rename('accounts').to_csv(out/'recovery_date_quality.csv')
    (out/'method.json').write_text(json.dumps({'asof':'2026-11-11','landmark':'Scheduled first due date + 1 calendar day','window':'After day-1 landmark through landmark + 180/365 days inclusive','endpoint':'Any recorded repo/write-off event, including account histories outside current loss status; record-creation timestamps never substituted','date_policy':'Earliest per source/kind. Sources must agree exactly when overlapping. Missing/conflicting histories retained as unknown. Prior/on-day-1 loss excluded from future prediction.','signal':'Retrospectively reconstructed due-day shortfall; current payment/refund versions. Not a preserved prospective alert.','limitation':'Incomplete historical event sources can miss reversals or prior events. Results are an equal-horizon retrospective assessment, not prospective validation.'},indent=2))
    print('FLOW\n'+pd.DataFrame(flow).to_string(index=False));print('RISKS\n'+result.to_string(index=False));print('PERFORMANCE\n'+pd.DataFrame(perf).to_string(index=False));print('STANDARDIZED\n'+pd.DataFrame(standard).to_string(index=False));print('LEAD\n'+pd.DataFrame(lead).to_string(index=False));print('DATE QUALITY\n'+a.groupby(['Outcome','timeline']).size().to_string());print('OUTPUT',out)

if __name__=='__main__':main()
