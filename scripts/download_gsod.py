#!/usr/bin/env python3
"""Download NOAA GSOD daily files for ~500 stations, 2015-2024, into ~/gsod_data."""
import csv, io, os, urllib.request, concurrent.futures as cf

YEARS = range(2015, 2025)          # 2015..2024
TARGET_STATIONS = 500
OUT = os.path.expanduser("~/gsod_data")
INV = "https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv"
BASE = "https://www.ncei.noaa.gov/data/global-summary-of-the-day/access"

os.makedirs(OUT, exist_ok=True)

print("Fetching station inventory...")
raw = urllib.request.urlopen(INV, timeout=60).read().decode("latin-1")
rows = list(csv.DictReader(io.StringIO(raw)))

# keep stations with good 2015-2024 coverage and a real lat/lon
cands = []
for r in rows:
    try:
        beg, end = int(r["BEGIN"]), int(r["END"])
        lat, lon = float(r["LAT"]), float(r["LON"])
    except (ValueError, KeyError):
        continue
    if beg <= 20150101 and end >= 20240101 and (lat or lon):
        sid = f'{r["USAF"]}{r["WBAN"]}'
        cands.append((sid, r["CTRY"]))

# spread across countries so we cover multiple regions
by_ctry = {}
for sid, ctry in cands:
    by_ctry.setdefault(ctry, []).append(sid)
picked, i = [], 0
while len(picked) < TARGET_STATIONS and any(by_ctry.values()):
    for c in list(by_ctry):
        if by_ctry[c]:
            picked.append(by_ctry[c].pop())
            if len(picked) >= TARGET_STATIONS:
                break
print(f"Selected {len(picked)} stations.")

def grab(args):
    sid, year = args
    path = os.path.join(OUT, str(year), f"{sid}.csv")
    if os.path.exists(path):
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    url = f"{BASE}/{year}/{sid}.csv"
    try:
        data = urllib.request.urlopen(url, timeout=30).read()
        with open(path, "wb") as f:
            f.write(data)
    except Exception:
        pass   # station has no file that year -> skip silently

jobs = [(sid, y) for sid in picked for y in YEARS]
print(f"Downloading up to {len(jobs)} files...")
with cf.ThreadPoolExecutor(max_workers=16) as ex:
    list(ex.map(grab, jobs))

total = sum(len(files) for _,_,files in os.walk(OUT))
print(f"Done. Files under {OUT}")
