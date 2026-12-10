"""Compare production FPD status with frozen screenshot scores, across countries.

First run extend_fpd_scope.py for source refresh; this builder is offline.
"""
from pathlib import Path
import hashlib
import json
import math
import pandas as pd
from scipy.stats import chi2_contingency, fisher_exact
from build_insight import BANDS, SCREENSHOT

ROOT=Path(__file__).resolve().parent
DATA=ROOT/'data/fpd_source_audit'
OUT=ROOT/'output'


def wilson(k,n):
    if not n:return float('nan'),float('nan')
    z=1.959963984540054;p=k/n
    center=(p+z*z/(2*n))/(1+z*z/n)
    radius=z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/(1+z*z/n)
    return center-radius,center+radius


def main():
    OUT.mkdir(exist_ok=True)
    p=pd.read_csv(ROOT/'data/fpd_20261111/cohort.csv')
    f=pd.read_csv(DATA/'full_scope_fpd.csv')
    official=pd.read_csv(DATA/'official_fpd.csv')
    assert p.accountId.is_unique and f.accountId.is_unique and official.accountId.is_unique
    assert len(p)==16716
    for band,counts in zip(BANDS,SCREENSHOT):
        g=p[p.score_band.eq(band)]
        actual=[len(g)]+[int((g.accountStatus.str.casefold().str.startswith('complete') if s=='Complete' else g.accountStatus.eq(s)).sum()) for s in ['Advance','Current','Arrears','Complete','Repossession','Write Off','Pending Repossession','Repossession On Hold']]
        assert actual==counts,band
    for column in ['is_fpd','is_fpd_amount']:
        assert set(f[column].dropna().unique())<={0,1}
    # Exact is_fpd reconciliation on records common to the Kenya mart and rebuild.
    check=official.merge(f,on='accountId',suffixes=('_mart','_rebuild'),validate='one_to_one')
    assert check.is_fpd_mart.fillna(-1).eq(check.is_fpd_rebuild.fillna(-1)).all()
    a=p.merge(f,on='accountId',how='left',validate='one_to_one',indicator=True)
    a.to_csv(DATA/'account_fpd_corrected.csv',index=False)
    rows=[]
    for band in BANDS:
        g=a[a.score_band.eq(band)]
        n=int(g.is_fpd.count());k=int(g.is_fpd.sum());lo,hi=wilson(k,n)
        row={'Score range':band,'Accounts':len(g),'FPD classified':n,'Unavailable':len(g)-n,'Coverage':n/len(g),'FPD':k,'Not FPD':n-k,'FPD rate':k/n,'CI low':lo,'CI high':hi,'No summary row':int(g._merge.eq('left_only').sum()),'Null FPD flag':int((g._merge.eq('both')&g.is_fpd.isna()).sum()),'Amount-only FPD':int(g.is_fpd_amount.sum())}
        assert row['FPD classified']+row['No summary row']+row['Null FPD flag']==len(g)
        rows.append(row)
    result=pd.DataFrame(rows)
    result.to_csv(OUT/'fpd_same_cohort_by_score.csv',index=False)
    # Retain the Kenya-only report comparison separately; do not mix scope.
    kenya=p.merge(official,on='accountId',how='left',validate='one_to_one').groupby('score_band',observed=True).agg(Accounts=('accountId','size'),Classified=('is_fpd','count'),FPD=('is_fpd','sum')).reindex(BANDS)
    kenya['Rate']=kenya.FPD/kenya.Classified;kenya.to_csv(OUT/'fpd_kenya_mart_by_score.csv')
    low=a[a.creditScore.le(.5)&a.is_fpd.notna()];high=a[a.creditScore.gt(.5)&a.is_fpd.notna()]
    nl,nh=len(low),len(high);kl,kh=int(low.is_fpd.sum()),int(high.is_fpd.sum())
    pl,ph=kl/nl,kh/nh;ll,ul=wilson(kl,nl);lh,uh=wilson(kh,nh)
    difference=ph-pl
    interval=[difference-math.sqrt((ph-lh)**2+(ul-pl)**2),difference+math.sqrt((uh-ph)**2+(pl-ll)**2)]
    _,pv=fisher_exact([[kh,nh-kh],[kl,nl-kl]])
    chi,chi_p,df,_=chi2_contingency(result[['FPD','Not FPD']].to_numpy())
    missing=a[a.creditScore.gt(.5)&a.is_fpd.isna()]
    assert len(missing)==27 and missing.accountStatus.value_counts().to_dict()=={'Pending Installation':25,'Full Deposit':2}
    meta=json.loads((DATA/'full_scope_manifest.json').read_text())
    meta.update({'accounts':len(a),'classified':int(a.is_fpd.count()),'fpd':int(a.is_fpd.sum()),'high_fpd':kh,'high_classified':nh,'low_fpd':kl,'low_classified':nl,'rate_difference':difference,'difference_95ci':interval,'fisher_p':float(pv),'six_band_chi_square':float(chi),'six_band_p':float(chi_p),'kenya_common_records_reconciled':len(check),'kenya_mart_generated_at':str(official._generated_at.max()),'input_hashes':{str(path.relative_to(ROOT)):hashlib.sha256(path.read_bytes()).hexdigest() for path in [ROOT/'data/fpd_20261111/cohort.csv',DATA/'full_scope_fpd.csv',DATA/'official_fpd.csv']}})
    meta['amount_only_flag_differences']=int(check.is_fpd_amount_mart.fillna(-1).ne(check.is_fpd_amount_rebuild.fillna(-1)).sum())
    diagnostic=pd.read_csv(ROOT/'data/fpd_20261111/account_fpd.csv')
    high_cash=high.merge(diagnostic[['accountId','paid_by_due','amount']],on='accountId',validate='one_to_one')
    assert high_cash.amount.notna().all() and high_cash.paid_by_due.notna().all()
    meta['high_cash_by_due_defaults']=int(high_cash.paid_by_due.add(.01).lt(high_cash.amount).sum())
    meta['high_reporting_flags_with_sufficient_cash_by_due']=int((high_cash.is_fpd.eq(1)&high_cash.paid_by_due.add(.01).ge(high_cash.amount)).sum())
    (OUT/'fpd_corrected_manifest.json').write_text(json.dumps(meta,indent=2),encoding='utf-8')
    lines=['# FPD status by score: corrected matched-cohort results','', 'Uses production FPD status logic across Kenya and Uganda. No additional installation evidence gate and no filtering by migrated score timestamps.','', '| Score range | Original accounts | Classified | FPD | Not FPD | Unavailable | Coverage | FPD rate (95% CI) |','|---|---:|---:|---:|---:|---:|---:|---:|']
    for r in rows:lines.append(f"| {r['Score range']} | {r['Accounts']:,} | {r['FPD classified']:,} | {r['FPD']:,} | {r['Not FPD']:,} | {r['Unavailable']:,} | {r['Coverage']:.1%} | {r['FPD rate']:.1%} ({r['CI low']:.1%}-{r['CI high']:.1%}) |")
    lines+=['',f'Above 0.50: {kh}/{nh} ({ph:.1%}); <=0.50: {kl}/{nl} ({pl:.1%}). Difference {difference*100:.1f} percentage points; 95% CI {interval[0]*100:.1f} to {interval[1]*100:.1f}; Fisher p={pv:.4g}.',f'All six bands: chi-square={chi:.2f}, df={df}, p={chi_p:.4g}. This tests any difference, not a monotonic relationship.', '', 'The high band has 27 unclassified accounts: 25 pending installation and two full deposit. All 27 remain unresolved. Account firstInstallmentDate values match payment dates; 15 are explicitly supported by fulfilment logs. No schedule due date was recovered. See OBLIGATION_REVIEW.md.', '',f'Rebuild matched the production is_fpd flag on all {len(check):,} overlapping Kenya summary records. See FPD_REVIEW.md for the definition and limitations.','']
    (OUT/'fpd_same_cohort_results.md').write_text('\n'.join(lines),encoding='utf-8')
    print(result[['Score range','Accounts','FPD classified','FPD','FPD rate']].to_string(index=False))
    print(json.dumps({k:meta[k] for k in ['classified','fpd','high_fpd','high_classified','low_fpd','low_classified','rate_difference','difference_95ci','fisher_p','kenya_common_records_reconciled']},indent=2))


if __name__=='__main__':main()
