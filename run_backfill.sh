#!/usr/bin/env bash
# One-year local GDELT 2.0 backfill with gdeltforge.
#
# Usage:
#   ./run_backfill.sh estimate              # sizes only, downloads nothing
#   ./run_backfill.sh run                   # download + convert + daily files
#   ./run_backfill.sh gkg 2026-11-13 2026-11-20   # optional GKG sample
#
# Date range defaults to 2025-11-20 .. 2026-11-20; override with
#   START=2026-11-19 END=2026-11-20 ./run_backfill.sh run
set -euo pipefail
cd "$(dirname "$0")"

START="${START:-2025-11-20}"
END="${END:-2026-11-20}"
CFG="config/settings.yaml"
GF="gdeltforge --config $CFG"

# Events + Mentions, English and machine-translated streams.
DATASETS=(events-15min mentions)
STREAMS=(english translated)

estimate() {
  echo "== Size estimate for $START .. $END (nothing is downloaded) =="
  for ds in "${DATASETS[@]}"; do
    for st in "${STREAMS[@]}"; do
      echo "-- $ds / $st"
      $GF scrape --dataset "$ds" --stream "$st" \
        --start-date "$START" --end-date "$END" --dry-run
    done
  done
  echo
  echo "Free disk space here:"; df -h . | tail -1
  echo "Rough rule: keep at least 2.5x the zip total free (zips + Parquet + headroom)."
}

run_one() {  # $1=dataset $2=stream $3=start $4=end
  echo "== $1 / $2 : scrape =="
  $GF scrape --dataset "$1" --stream "$2" --start-date "$3" --end-date "$4"
  echo "== $1 / $2 : convert zip -> parquet (zips are kept as the raw layer) =="
  $GF convert --dataset "$1" --stream "$2" --start-date "$3" --end-date "$4"
  echo "== $1 / $2 : aggregate 15-min parquet -> one file per day =="
  # --delete-source removes the 15-min parquet once its day file is written;
  # the raw zips stay, so nothing is lost.
  $GF aggregate --dataset "$1" --stream "$2" --source converted --period day \
    --start-date "$3" --end-date "$4" --delete-source
}

case "${1:-}" in
  estimate)
    estimate ;;
  run)
    for ds in "${DATASETS[@]}"; do
      for st in "${STREAMS[@]}"; do run_one "$ds" "$st" "$START" "$END"; done
    done
    python check_data.py --data-dir data --start "$START" --end "$END" ;;
  gkg)
    # GKG is ~70x larger than Events; only pull a short window locally.
    GS="${2:?start date}"; GE="${3:?end date}"
    $GF scrape --dataset gkg-v2 --start-date "$GS" --end-date "$GE" --dry-run
    read -r -p "Proceed with this GKG download? [y/N] " ok
    [[ "$ok" == "y" ]] && run_one gkg-v2 english "$GS" "$GE" ;;
  *)
    sed -n 2,11p "$0"; exit 1 ;;
esac
