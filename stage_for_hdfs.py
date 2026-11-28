"""Arrange gdeltforge output into the data-lake layout used on HDFS.

Creates hard links (no extra disk space) under <data-dir>/_lake:

  raw/gdelt/<table>/stream=<english|translated>/dt=YYYY-MM-DD/<file>.zip
  canonical/gdelt_<table>/stream=<english|translated>/dt=YYYY-MM-DD/part-0.parquet

<table> is "events" or "mentions". dt is the UTC day of the 15-minute batch,
taken from the file name (the time GDELT published it, i.e. DATEADDED), so
backtests can replay "what was available on day dt".

Idempotent: links that already exist are left alone. Only the Python
standard library is used.

Usage: python3 stage_for_hdfs.py --data-dir data [--start 2026-11-19 --end 2026-11-20]
"""
import argparse
import datetime as dt
import os
import re
from pathlib import Path

# gdeltforge folder -> lake table name
TABLES = {"events_15min": "events", "mentions": "mentions"}
STREAMS = {"english": "", "translated": "translated/"}
STAMP = re.compile(r"^(\d{8})(\d{6})?\.")  # 20261119001500.export... or 20261119.parquet


def day_of(name: str):
    m = STAMP.match(name)
    if not m:
        return None
    return dt.date(int(m.group(1)[:4]), int(m.group(1)[4:6]), int(m.group(1)[6:8]))


def link(src: Path, dst: Path) -> bool:
    if dst.exists():
        return False
    dst.parent.mkdir(parents=True, exist_ok=True)
    os.link(src, dst)
    return True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--start", help="first day to stage (inclusive), YYYY-MM-DD")
    ap.add_argument("--end", help="last day to stage (inclusive), YYYY-MM-DD")
    a = ap.parse_args()
    root = Path(a.data_dir)
    lake = root / "_lake"
    lo = dt.date.fromisoformat(a.start) if a.start else dt.date.min
    hi = dt.date.fromisoformat(a.end) if a.end else dt.date.max

    counts = {}
    for folder, table in TABLES.items():
        for stream, prefix in STREAMS.items():
            base = root / f"{prefix}{folder}"
            jobs = [
                ("raw", base / "raw", "*.zip",
                 lambda d, f: lake / "raw/gdelt" / table / f"stream={stream}" / f"dt={d}" / f.name),
                ("canonical", base / "aggregated_day", "*.parquet",
                 lambda d, f: lake / "canonical" / f"gdelt_{table}" / f"stream={stream}" / f"dt={d}" / "part-0.parquet"),
            ]
            for layer, src_dir, pattern, dest in jobs:
                new = seen = 0
                for f in sorted(src_dir.glob(pattern)) if src_dir.exists() else []:
                    d = day_of(f.name)
                    if d is None or not (lo <= d <= hi):
                        continue
                    seen += 1
                    new += link(f, dest(d, f))
                counts[(layer, table, stream)] = (seen, new)

    print(f"{'layer':<10} {'table':<9} {'stream':<11} {'files':>6} {'new links':>10}")
    for (layer, table, stream), (seen, new) in sorted(counts.items()):
        print(f"{layer:<10} {table:<9} {stream:<11} {seen:>6} {new:>10}")
    print(f"\nLake layout ready under {lake}")


if __name__ == "__main__":
    main()
