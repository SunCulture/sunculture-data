"""Independent CSV/standard-library validation of published FPD-status aggregates."""
import csv
from collections import Counter
from pathlib import Path

ROOT=Path(__file__).resolve().parent


def read(path):
    with path.open(encoding='utf-8',newline='') as stream:return list(csv.DictReader(stream))


def main():
    cohort=read(ROOT/'data/fpd_20261111/cohort.csv')
    source=read(ROOT/'data/fpd_source_audit/full_scope_fpd.csv')
    flags={r['accountId']:r['is_fpd'] for r in source}
    assert len(flags)==len(source)
    counts=Counter();fpd=Counter();totals=Counter()
    for row in cohort:
        band=row['score_band'];totals[band]+=1
        value=flags.get(row['accountId'],'')
        if value:
            assert float(value) in [0,1]
            counts[band]+=1;fpd[band]+=int(float(value))
    for row in read(ROOT/'output/fpd_same_cohort_by_score.csv'):
        band=row['Score range']
        assert totals[band]==int(row['Accounts'])
        assert counts[band]==int(row['FPD classified'])
        assert int(row['FPD'])+int(row['Not FPD'])+int(row['Unavailable'])==totals[band]
        assert abs(float(row['Coverage'])-counts[band]/totals[band])<1e-12
        assert fpd[band]==int(row['FPD'])
        assert abs(fpd[band]/counts[band]-float(row['FPD rate']))<1e-12
    assert sum(totals.values())==16716 and counts['>0.50-1.00']==685 and fpd['>0.50-1.00']==323
    print('Independent six-band CSV/count validation passed for all 16,716 accounts.')


if __name__=='__main__':main()
