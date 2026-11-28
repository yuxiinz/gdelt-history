#!/usr/bin/env bash
# Load the local GDELT files into the local HDFS (raw zips + day Parquet).
#
# Usage (run on the Mac, from the gdelt-risk folder, after `cd hdfs && docker compose up -d`):
#   ./load_to_hdfs.sh                         # everything downloaded so far
#   ./load_to_hdfs.sh 2026-11-19 2026-11-20   # only these days (inclusive)
set -euo pipefail
cd "$(dirname "$0")"

START="${1:-}"; END="${2:-}"
RANGE=()
[[ -n "$START" ]] && RANGE=(--start "$START" --end "${END:-$START}")

PY=python3; [[ -x .venv/bin/python ]] && PY=.venv/bin/python
HDFS=(docker compose -f hdfs/docker-compose.yml exec -T namenode hdfs)
ROOT=/gdelt-risk

echo "== 1. Arrange files into the lake layout (hard links, no extra space)"
"$PY" stage_for_hdfs.py --data-dir data ${RANGE[@]+"${RANGE[@]}"}   # bash 3.2-safe empty array

echo "== 2. Wait for HDFS to leave safe mode"
"${HDFS[@]}" dfsadmin -safemode wait

echo "== 3. Copy raw + canonical layers into HDFS ($ROOT)"
# -f overwrites files already there, so re-running is safe.
"${HDFS[@]}" dfs -mkdir -p "$ROOT"
"${HDFS[@]}" dfs -put -f /gdelt-data/_lake/raw /gdelt-data/_lake/canonical "$ROOT"/

echo "== 4. Verify: file counts local vs HDFS"
fail=0
# one line per table and stream, e.g. raw/gdelt/events/stream=english
for dir in data/_lake/raw/gdelt/*/stream=* data/_lake/canonical/*/stream=*; do
  [[ -d "$dir" ]] || continue
  rel="${dir#data/_lake/}"
  local_n=$(find "$dir" -type f | wc -l | tr -d ' ')
  hdfs_n=$("${HDFS[@]}" dfs -count "$ROOT/$rel" | awk '{print $2}')
  status=OK; [[ "$local_n" == "$hdfs_n" ]] || { status=MISMATCH; fail=1; }
  printf "%-48s local=%-6s hdfs=%-6s %s\n" "$rel" "$local_n" "$hdfs_n" "$status"
done
echo
"${HDFS[@]}" dfs -du -s -h "$ROOT/raw" "$ROOT/canonical"
echo
echo "Browse: http://localhost:19870/explorer.html#$ROOT"
exit $fail
