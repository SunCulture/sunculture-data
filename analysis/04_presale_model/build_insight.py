"""Build aggregate evidence from the supplied screenshot and saved source tables.

Uses only Python's standard library. Never queries or changes a database.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
BANDS = ['0.00-0.10', '>0.10-0.20', '>0.20-0.30', '>0.30-0.40', '>0.40-0.50', '>0.50-1.00']
# Manually transcribed from the user-supplied screenshot. Its cutoff is unknown.
SCREENSHOT = [
    [272, 11, 93, 54, 34, 58, 0, 9, 1],
    [773, 45, 277, 145, 67, 157, 3, 61, 1],
    [909, 44, 285, 193, 58, 221, 4, 76, 5],
    [3346, 220, 1411, 740, 27, 347, 5, 130, 1],
    [10704, 596, 4375, 2567, 16, 885, 5, 411, 4],
    [712, 31, 180, 179, 8, 199, 3, 78, 6],
]
COLUMNS = ['Accounts', 'Advance', 'Current', 'Arrears', 'Complete', 'Repo', 'Write-off', 'Pending repo', 'Repo on hold']


def read_csv(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        return list(csv.DictReader(stream))


def write_csv(path, rows):
    with path.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-root', type=Path, default=ROOT.parents[2] / 'pre-sale-model-v2')
    args = parser.parse_args()
    source = args.source_root.resolve()
    output = ROOT / 'output'
    output.mkdir(exist_ok=True)
    screenshot = []
    for band, values in zip(BANDS, SCREENSHOT):
        row = dict(zip(COLUMNS, values))
        assert sum(values[1:]) <= values[0], band
        row['Other statuses'] = values[0] - sum(values[1:])
        for status in ['Repo', 'Write-off', 'Pending repo']:
            row[f'{status} rate'] = row[status] / row['Accounts']
        screenshot.append({'Score range': band, **row})
    assert screenshot[-1]['Repo'] == 199 and screenshot[-1]['Accounts'] == 712
    assert max(screenshot, key=lambda r: r['Repo rate'])['Score range'] == BANDS[-1]
    assert max(screenshot, key=lambda r: r['Pending repo rate'])['Score range'] == BANDS[-1]
    write_csv(output / 'screenshot_status_by_score.csv', screenshot)
    paths = {
        'historical_fpd': source / 'analysis/outputs/fpd_by_model_score.csv',
        'historical_report': source / 'analysis/outputs/model_assessment_report.md',
        'november_status': source / 'analysis/outputs/portfolio_opening_20261108/score_buckets.csv',
        'november_manifest': source / 'analysis/outputs/portfolio_opening_20261108/summary.json',
        'policy_config': source / 'src/config.py',
    }
    # Hash evidence files; copy only aggregate inputs, never customer records.
    manifest = {'source_root': str(source), 'screenshot_cutoff': 'unknown', 'sources': {}}
    for name, path in paths.items():
        manifest['sources'][name] = {'relative_path': str(path.relative_to(source)),
                                     'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}
    historical = read_csv(paths['historical_fpd'])
    assert len(historical) == 5
    for row in historical:
        assert int(row['fpd_eligible_accounts']) <= int(row['scored_accounts'])
        assert abs(float(row['fpd_rate']) - float(row['fpd_accounts']) / int(row['fpd_eligible_accounts'])) < 1e-10
        exclusions = sum(int(row[k]) for k in ['not_yet_due', 'missing_first_due_date', 'no_first_installment_schedule', 'no_confirmed_installation', 'due_before_installation'])
        assert int(row['scored_accounts']) == int(row['fpd_eligible_accounts']) + exclusions
    write_csv(output / 'historical_fpd_by_score.csv', historical)
    november = read_csv(paths['november_status'])
    write_csv(output / 'november_status_by_score.csv', november)
    manifest['november_snapshot'] = json.loads(paths['november_manifest'].read_text(encoding='utf-8'))
    manifest['historical_fpd_observation_date'] = '2026-07-23'
    manifest['fresh_database_query'] = False
    (output / 'source_manifest.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    lines = ['# Historical FPD comparison', '', 'Payment observation cutoff: 23 July 2026. Separate cohort from the supplied screenshot and November status snapshot.', '', '| Score range | Accounts | FPD eligible | FPD | FPD rate |', '|---|---:|---:|---:|---:|']
    for band, row in zip(['0.00-0.10', '>0.10-0.20', '>0.20-0.30', '>0.30-0.50', '>0.50-1.00'], historical):
        lines.append(f"| {band} | {int(row['scored_accounts']):,} | {int(row['fpd_eligible_accounts']):,} | {int(float(row['fpd_accounts'])):,} | {float(row['fpd_rate']):.1%} |")
    lines += ['', 'The highest band has the highest observed FPD rate, but rates do not rise at every band boundary. These stale inputs cannot establish the current relationship or answer for the original 712 accounts.', '']
    (output / 'historical_fpd_comparison.md').write_text('\n'.join(lines), encoding='utf-8')
    print(f'Built aggregate evidence in {output}')
    print(f"Screenshot: {sum(row['Accounts'] for row in screenshot):,} accounts; >0.50: 199/712 repo, 78/712 pending, 3/712 write-off.")
    print('Historical FPD: 395/824 (47.9%) above 0.50; payment cutoff 2026-07-23.')


if __name__ == '__main__':
    main()
