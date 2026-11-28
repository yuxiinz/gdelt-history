"""Profile the canonical GDELT Parquet (the numbers in README section 7).

Usage: .venv/bin/python analyze_sample.py [--lake data/_lake/canonical]
"""
import argparse

import polars as pl

RELEVANT = ["14", "15", "17", "18", "19", "20"]  # protest, force posture, coerce, assault, fight, mass violence
# Approximate city / strait coordinates, for an illustrative density check only.
PLACES = {
    "Shanghai": (31.23, 121.47), "Singapore": (1.29, 103.85), "Rotterdam": (51.92, 4.48),
    "Los Angeles/Long Beach": (33.76, -118.22), "Busan": (35.10, 129.04),
    "Port Said (Suez)": (31.26, 32.30), "Bab-el-Mandeb": (12.58, 43.33),
    "Strait of Hormuz": (26.57, 56.25),
}


def pct(expr):
    return (expr.mean() * 100).round(1)


def km_from(lat, lon):
    dlat = (pl.col("ActionGeo_Lat") - lat).radians() / 2
    dlon = (pl.col("ActionGeo_Long") - lon).radians() / 2
    a = dlat.sin() ** 2 + pl.lit(lat).radians().cos() * pl.col("ActionGeo_Lat").radians().cos() * dlon.sin() ** 2
    return 2 * 6371 * a.sqrt().arcsin()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", default="data/_lake/canonical")
    a = ap.parse_args()
    pl.Config.set_tbl_rows(30)
    ev = pl.read_parquet(f"{a.lake}/gdelt_events/**/*.parquet", hive_partitioning=True)
    me = pl.read_parquet(f"{a.lake}/gdelt_mentions/**/*.parquet", hive_partitioning=True)
    ev = ev.with_columns(pl.col("EventRootCode").cast(pl.Utf8))

    print("Rows per day", ev.group_by(["stream", "dt"]).len().sort(["stream", "dt"]),
          me.group_by(["stream", "dt"]).len().sort(["stream", "dt"]), sep="\n")
    print("Events per 15-min batch", ev.with_columns((pl.col("DATEADDED") // 100).alias("b"))
          .group_by(["stream", "b"]).len().group_by("stream")
          .agg(pl.col("len").min().alias("min"), pl.col("len").median().alias("median"),
               pl.col("len").max().alias("max")), sep="\n")
    print("Events profile", ev.group_by("stream").agg(
        pct(pl.col("EventRootCode").is_in(RELEVANT)).alias("pct_relevant_root"),
        pct(pl.col("QuadClass") == 4).alias("pct_material_conflict"),
        pl.col("GoldsteinScale").median().alias("goldstein_median"),
        pct(pl.col("GoldsteinScale") <= -5).alias("pct_goldstein_le_-5"),
        pct(pl.col("ActionGeo_Type").is_in([3, 4])).alias("pct_city_geo"),
        pct(pl.col("ActionGeo_Type") == 1).alias("pct_country_geo"),
        pl.col("NumMentions").median().alias("num_mentions_median"),
    ), sep="\n")
    print("Mentions profile", me.group_by("stream").agg(
        pl.len().alias("rows"),
        pct(pl.struct(["GLOBALEVENTID", "MentionIdentifier"]).is_duplicated()).alias("pct_in_dup_pairs"),
        pl.col("MentionIdentifier").n_unique().alias("urls"),
        pl.col("Confidence").median().alias("confidence_median"),
    ), sep="\n")
    lang = (me.filter(pl.col("stream") == "translated")
            .with_columns(pl.col("MentionDocTranslationInfo").str.extract(r"srclc:([a-z]+)", 1).alias("lang")))
    print("Translated source languages", lang.group_by("lang").len().sort("len", descending=True).head(10), sep="\n")

    city = ev.filter(pl.col("ActionGeo_Type").is_in([3, 4]))
    rows = []
    for name, (lat, lon) in PLACES.items():
        near = city.filter(km_from(lat, lon) <= 50)
        rows.append({"place": name, "events_50km": near.height,
                     "relevant_50km": near.filter(pl.col("EventRootCode").is_in(RELEVANT)).height})
    print("City-level events within 50 km (whole sample)", pl.DataFrame(rows), sep="\n")


if __name__ == "__main__":
    main()
