from pathlib import Path
import json
import pandas as pd
ROOT=Path(__file__).resolve().parent
import argparse,hashlib
parser=argparse.ArgumentParser();parser.add_argument('--audit-dir',type=Path,default=ROOT/'data/fpd_obligation_audit_20261111_095912');args=parser.parse_args();D=args.audit_dir
a=pd.read_csv(D/'accounts.csv');l=pd.read_csv(D/'account_logs.csv');s=pd.read_csv(D/'installment_schedules.csv');w=pd.read_csv(D/'wallet_installment_payments.csv');p=pd.read_csv(D/'installment_payments.csv')
events=l[l.eventType.eq('UPDATE_FIRST_INSTALLMENT_DATE_SUCCESS')].copy()
events['json']=events.payload.map(json.loads)
matches=[]
for _,row in a.iterrows():
    ev=events[events.accountId.eq(row.id)]
    matched=any(str(x.get('fulfillmentDate',''))[:10]==str(row.firstInstallmentDate)[:10] for x in ev['json']) if pd.notna(row.firstInstallmentDate) else False
    legacy=p[p.accountId.eq(row.id)]
    paymatch=legacy.paidDate.astype(str).str[:10].eq(str(row.firstInstallmentDate)[:10]).any() if pd.notna(row.firstInstallmentDate) else False
    matches.append({'accountId':int(row.id),'date_present':pd.notna(row.firstInstallmentDate),'fulfillment_log_match':matched,'legacy_payment_date_match':bool(paymatch)})
jsf_path=D/'installation_evidence.csv'
if not jsf_path.exists():jsf_path=D/'followup/installation_evidence.csv'
jsf=pd.read_csv(jsf_path)
summary={'account_count':len(a),'account_first_date_present':int(a.firstInstallmentDate.notna().sum()),'date_matches_fulfillment_logs':sum(x['fulfillment_log_match'] for x in matches),'date_matches_legacy_payment_dates':sum(x['legacy_payment_date_match'] for x in matches),'all_schedule_rows':len(s),'dated_schedule_rows':int(s.expectedDate.notna().sum()),'installed_jsf_accounts':int(jsf.loc[jsf.engineer_recommendation.eq('Installed'),'account_id'].nunique()),'jsf_outcomes':jsf.engineer_recommendation.fillna('No recorded JSF outcome').value_counts().to_dict(),'wallet_accounts':int(w.accountId.nunique()),'legacy_payment_accounts':int(p.accountId.nunique()),'replacement_accounts':json.loads((D/'manifest.json').read_text())['queries']['replacement_accounts']['rows'],'all_migrated':bool(a.isMigrated.eq(1).all())}
print(json.dumps(summary,indent=2));print(pd.DataFrame(matches).to_string(index=False))
print('SEQUENCE1 WALLET',w.merge(s[['id','paymentSequence']],left_on='instalmentScheduleId',right_on='id').groupby('paymentSequence').agg(n=('id_x','size'),accounts=('accountId','nunique'),paid=('amountPaid','sum')).head(5).to_string())
print('log sources',events['json'].map(lambda x:x.get('paymentSource')).value_counts().to_dict())


assert len(a)==27 and a.id.is_unique
assert s.expectedDate.isna().all()
assert sum(x['fulfillment_log_match'] for x in matches)==15
assert sum(x['legacy_payment_date_match'] for x in matches)==21
assert jsf.engineer_recommendation.eq('Not Installed').all()
summary['classification']='Unresolved contractual obligation; retain missing FPD status for all 27'
summary['evidence_hashes']={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in [D/'accounts.csv',D/'account_logs.csv',D/'installment_schedules.csv',D/'installment_payments.csv',jsf_path]}
out=ROOT/'output';out.mkdir(exist_ok=True)
(out/'fpd_obligation_review.json').write_text(json.dumps(summary,indent=2))
pd.DataFrame(matches).to_csv(D/'date_semantics_reconciliation.csv',index=False)
