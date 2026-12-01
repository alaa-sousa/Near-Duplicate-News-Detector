# Downloads GDELT GKG files (one file every 15 minutes) and unzips them into data/raw/
#
# Usage (from the project folder):
#   python scripts/download_gkg.py 2026-11-29 24
#        -> downloads 24 hours of 2026-11-29 starting at 00:00 (96 files)
#
# Each GKG file has a few thousand articles. One day is enough for ~50,000+
# articles with titles after PrepareGkgData filters them.

import io
import os
import sys
import urllib.request
import zipfile
from datetime import datetime, timedelta

day = sys.argv[1] if len(sys.argv) > 1 else "2026-11-29"
hours = int(sys.argv[2]) if len(sys.argv) > 2 else 24

out_dir = os.path.join("data", "raw")
os.makedirs(out_dir, exist_ok=True)

start = datetime.strptime(day, "%Y-%m-%d")
files_needed = hours * 4  # one file every 15 minutes

for i in range(files_needed):
    t = start + timedelta(minutes=15 * i)
    stamp = t.strftime("%Y%m%d%H%M%S")
    url = "http://data.gdeltproject.org/gdeltv2/" + stamp + ".gkg.csv.zip"
    target = os.path.join(out_dir, stamp + ".gkg.csv")

    if os.path.exists(target):
        print("already have", stamp)
        continue

    try:
        data = urllib.request.urlopen(url, timeout=60).read()
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            z.extractall(out_dir)
        print("downloaded", stamp)
    except Exception as e:
        print("skip", stamp, "->", e)

print("done, files are in", out_dir)
