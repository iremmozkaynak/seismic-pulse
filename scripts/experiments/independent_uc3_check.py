import csv, json, math, sys
from datetime import datetime, timezone

ROOT = '/home/adnan/seismic-pulse'
FEATURES = ['n_1d','n_7d','n_30d','n_m3_30d','max_mag_7d','hours_since_m3','rate_ratio_7d','fault_km']
SLOT = int(datetime(2019,7,4,0,0,tzinfo=timezone.utc).timestamp()*1000)
DAY = 86_400_000

def ms(s):
    return int(datetime.fromisoformat(s.replace('Z','+00:00')).timestamp()*1000)

# independent latest-version map: highest version wins among rows with available_at <= SLOT
ev = {}
with open(ROOT + '/course-assets-v1/data/catalog_feed.csv') as fh:
    for r in csv.DictReader(fh):
        if r['is_slot_tick'] == 'true':
            continue
        av = ms(r['available_at'])
        if av > SLOT:
            continue
        k = r['event_id']
        ver = int(r['version'])
        if k not in ev or ver >= ev[k][0]:
            ev[k] = (ver, av, ms(r['origin_time']), float(r['lat']), float(r['lon']), float(r['magnitude']))
print('events in latest-version map as of slot:', len(ev))

regions = {}
with open(ROOT + '/course-assets-v1/data/regions.geojson') as fh:
    for ft in json.load(fh)['features']:
        p = ft['properties']
        regions[str(p['region_cell'])] = float(p['fault_km'])

def cell_id(lat, lon):
    lat_i = int((lat - 32.0) // 0.5); lon_i = int((lon + 121.0) // 0.5)
    return f'{32.0 + lat_i*0.5:.1f}_{-121.0 + lon_i*0.5:.1f}'

# group by cell
by_cell = {}
for k,(ver,av,orig,lat,lon,mag) in ev.items():
    if orig >= SLOT:  # origin in (t-W, t]
        continue
    c = cell_id(lat, lon)
    by_cell.setdefault(c, []).append((orig, mag))

for cell in ['35.5_-118.0', '33.5_-116.5', '34.0_-118.0']:
    rows = by_cell.get(cell, [])
    n1 = sum(1 for o,m in rows if SLOT - DAY < o <= SLOT and m >= 1.5)
    n7 = sum(1 for o,m in rows if SLOT - 7*DAY < o <= SLOT and m >= 1.5)
    n30 = sum(1 for o,m in rows if SLOT - 30*DAY < o <= SLOT and m >= 1.5)
    nm3 = sum(1 for o,m in rows if SLOT - 30*DAY < o <= SLOT and m >= 3.0)
    m7 = max([m for o,m in rows if SLOT - 7*DAY < o <= SLOT] or [0.0])
    m3o = [o for o,m in rows if m >= 3.0]
    hrs = min(8760.0, (SLOT - max(m3o))/3.6e6) if m3o else 8760.0
    print(cell, dict(n_1d=n1, n_7d=n7, n_30d=n30, n_m3_30d=nm3, max_mag_7d=round(m7,3),
                     hours_since_m3=round(hrs,3), n_events_in_map=len(rows), fault_km=regions.get(cell)))
