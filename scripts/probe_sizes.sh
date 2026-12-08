#!/usr/bin/env bash
# Probe GH Archive hourly file sizes with HTTP HEAD (no download).
# Usage: bash scripts/probe_sizes.sh <hour> <date1> [date2 ...] > out.csv
# Example: bash scripts/probe_sizes.sh 12 2025-03-01 2025-03-02
# Output CSV: date,weekday,hour,bytes   (bytes empty = file missing)
set -u
hour=$1; shift
echo "date,weekday,hour,bytes"
for d in "$@"; do
  s=$(curl -sIL "https://data.gharchive.org/${d}-${hour}.json.gz" \
      | grep -i '^content-length' | tail -1 | tr -d '\r' | awk '{print $2}')
  echo "${d},$(date -d "$d" +%a),${hour},${s:-}"
done
