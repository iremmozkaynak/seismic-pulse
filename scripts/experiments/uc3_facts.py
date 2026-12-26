import csv
from datetime import datetime

def ms(s):
    return int(datetime.fromisoformat(s.replace('Z', '+00:00')).timestamp() * 1000)

t0 = ms('2019-07-04T17:33:00Z'); t1 = ms('2019-07-04T17:35:00Z')
t2 = ms('2019-07-06T03:19:00Z'); t3 = ms('2019-07-06T03:21:00Z')
print('=== catalog versions for M6.4 and M7.1 origins')
with open('course-assets-v1/data/catalog_feed.csv') as fh:
    for r in csv.DictReader(fh):
        if r['is_slot_tick'] == 'true':
            continue
        o = ms(r['origin_time'])
        if t0 <= o < t1 or t2 <= o < t3:
            print(r['event_id'], 'v' + r['version'], 'origin', r['origin_time'], 'available', r['available_at'],
                  'mag', r['magnitude'], 'lat', round(float(r['lat']), 3), 'lon', round(float(r['lon']), 3),
                  'depth', r.get('depth_km') or r.get('depth'))
print('=== ridgecrest cell 2019-07-08..17')
with open('reports/data/uc3_ridgecrest_cell.csv') as fh:
    for r in csv.DictReader(fh):
        if r['slot_utc'][:10] >= '2019-07-08':
            print(r['slot_utc'], 'p=%.6f' % float(r['prediction']),
                  'n7=%s' % r['n_7d'], 'nm3=%s' % r['n_m3_30d'], 'max7=%s' % r['max_mag_7d'],
                  'rr=%s' % (round(float(r['rate_ratio_7d']), 2) if r['rate_ratio_7d'] else None),
                  'warm=%s' % r['is_warmup'])
print('=== calibration csv head')
with open('reports/data/uc3_calibration_2019.csv') as fh:
    lines = fh.read().splitlines()
print(len(lines), 'lines')
for ln in lines[:14]:
    print(ln)
