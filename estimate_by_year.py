"""Per-year size of the GDELT 2.0 archive, from GDELT's own file lists.

Reads masterfilelist.txt (English) and masterfilelist-translation.txt
(translated), which list every 15-minute file with its size, and sums
compressed size and batch count per year, table and stream. Downloads only
the two lists (roughly 100-200 MB of text), no data files.

Usage:  .venv/bin/python estimate_by_year.py [--from 2015] [--out data/archive_by_year.csv]
"""
import argparse
import csv
import re
from collections import defaultdict

import requests

LISTS = {
    "english": "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt",
    "translated": "http://data.gdeltproject.org/gdeltv2/masterfilelist-translation.txt",
}
NAME = re.compile(r"/(\d{14})\.(?:translation\.)?(export|mentions|gkg)\.", re.I)
TABLE = {"export": "events", "mentions": "mentions", "gkg": "gkg"}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="first", type=int, default=2015)
    ap.add_argument("--out", default="data/archive_by_year.csv")
    a = ap.parse_args()

    size = defaultdict(int)
    files = defaultdict(int)
    for stream, url in LISTS.items():
        with requests.get(url, stream=True, timeout=60) as r:
            r.raise_for_status()
            for line in r.iter_lines(decode_unicode=True):
                parts = line.split()
                if len(parts) != 3:
                    continue
                m = NAME.search(parts[2])
                if not m or not parts[0].isdigit():
                    continue
                year = int(m.group(1)[:4])
                if year < a.first:
                    continue
                key = (year, TABLE[m.group(2).lower()], stream)
                size[key] += int(parts[0])
                files[key] += 1

    rows = [
        {"year": y, "table": t, "stream": s, "files": files[(y, t, s)],
         "zip_gb": round(size[(y, t, s)] / 1e9, 2)}
        for (y, t, s) in sorted(size)
    ]
    with open(a.out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    # compact view: GB per year for events+mentions (what we load) and gkg
    print(f"{'year':<6}{'batches':>9}{'ev+men GB':>11}{'gkg GB':>9}")
    for y in sorted({r['year'] for r in rows}):
        sel = [r for r in rows if r["year"] == y]
        em = sum(r["zip_gb"] for r in sel if r["table"] in ("events", "mentions"))
        gkg = sum(r["zip_gb"] for r in sel if r["table"] == "gkg")
        batches = max((r["files"] for r in sel if r["table"] == "events" and r["stream"] == "english"), default=0)
        print(f"{y:<6}{batches:>9}{em:>11.1f}{gkg:>9.1f}")
    print(f"\nFull table: {a.out}  (a full year has about 35,040 batches)")


if __name__ == "__main__":
    main()
