#!/usr/bin/env bash
cd ~/seismic-pulse
python3 - <<'EOF'
import json
d=json.load(open('course-assets-v1/fixtures/ordering_expected.json'))
for case, byL in d['cases'].items():
    for L, e in byL.items():
        print(case, L, 'triggers', len(e['triggers']), [t['kind'] for t in e['triggers']][:8], 'dups', e['duplicates'], 'too_late', e['too_late'], 'resets', e['resets'])
print('sensitivity', d.get('sensitivity'))
EOF
echo ==== uc3 fixture tests
grep -n 'revision\|fixture' tests/test_uc3_profiles.py | head -20
echo ==== fixtures
head -8 course-assets-v1/fixtures/revision_m29_to_m31.csv
head -8 course-assets-v1/fixtures/revision_moves_cell.csv
ls course-assets-v1/fixtures
