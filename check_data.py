"""Coverage and quality check for the daily GDELT Parquet files.

For every day from start to end (both inclusive, like gdeltforge) it reports, per dataset and stream:
  rows, distinct 15-minute batches seen (expected 96), duplicate keys,
  and rows with usable city-level coordinates (Events only).
Writes data/coverage_report.csv and prints a summary plus missing batches.

Usage: python check_data.py --data-dir data --start 2025-11-20 --end 2026-11-20
"""
import argparse
import datetime as dt
from pathlib import Path

import polars as pl

# dataset -> (aggregated-day subdir, timestamp column, duplicate key)
DATASETS = {
    "events": ("events_15min/aggregated_day", "DATEADDED", ["GlobalEventID"]),
    "mentions": ("mentions/aggregated_day", "MentionTimeDate",
                 ["GLOBALEVENTID", "MentionIdentifier"]),
}
STREAMS = {"english": "", "translated": "translated/"}


def day_files(root: Path, subdir: str, day: dt.date) -> list[Path]:
    folder = root / subdir
    if not folder.exists():
        return []
    stamp = day.strftime("%Y%m%d")
    return sorted(p for p in folder.rglob("*.parquet") if stamp in p.name)


def check(root: Path, start: dt.date, end: dt.date) -> pl.DataFrame:
    rows = []
    day = start
    while day <= end:
        for name, (subdir, ts_col, key) in DATASETS.items():
            for stream, prefix in STREAMS.items():
                files = day_files(root, prefix + subdir, day)
                rec = {"day": day, "dataset": name, "stream": stream,
                       "files": len(files), "rows": 0, "batches": 0,
                       "dup_keys": 0, "city_geo_rows": None}
                if files:
                    df = pl.read_parquet(files)
                    rec["rows"] = df.height
                    # 15-minute batch = YYYYMMDDHHMM prefix of the timestamp
                    batch = df.get_column(ts_col).cast(pl.Utf8).str.slice(0, 12)
                    rec["batches"] = batch.n_unique()
                    rec["dup_keys"] = df.height - df.select(key).unique().height
                    if name == "events":
                        # ActionGeo_Type 3/4 = US city / world city
                        rec["city_geo_rows"] = df.filter(
                            pl.col("ActionGeo_Type").is_in([3, 4])).height
                rows.append(rec)
        day += dt.timedelta(days=1)
    return pl.DataFrame(rows)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    a = ap.parse_args()
    root = Path(a.data_dir)
    start, end = dt.date.fromisoformat(a.start), dt.date.fromisoformat(a.end)

    rep = check(root, start, end)
    out = root / "coverage_report.csv"
    rep.write_csv(out)

    summary = rep.group_by(["dataset", "stream"]).agg(
        pl.len().alias("days"),
        (pl.col("files") == 0).sum().alias("days_missing"),
        (pl.col("batches") < 96).sum().alias("days_with_gaps"),
        pl.col("rows").sum().alias("total_rows"),
        pl.col("dup_keys").sum().alias("dup_keys"),
        pl.col("city_geo_rows").sum().alias("city_geo_rows"),
    ).sort(["dataset", "stream"])
    with pl.Config(tbl_rows=20, tbl_cols=10):
        print(summary)
    gaps = rep.filter((pl.col("files") > 0) & (pl.col("batches") < 96))
    if gaps.height:
        print(f"\n{gaps.height} day(s) with fewer than 96 batches "
              "(GDELT itself has gaps; compare with masterfilelist before re-scraping):")
        print(gaps.select(["day", "dataset", "stream", "batches"]).head(20))
    print(f"\nFull per-day report: {out}")


if __name__ == "__main__":
    main()
