#!/usr/bin/env bash
# E8 (stretch goal "Iceberg schema evolution"): evolve the schema of a PushEvent table while data keeps
# arriving day by day, the way GitHub's payload really changes, and check after every step that
#   (1) files already written are never rewritten (same paths, same bytes),
#   (2) old data is still read correctly under the new schema,
#   (3) only a new metadata.json is written (no new snapshot) for a schema change.
# Runs on Trino only (the Iceberg connector writes to the same JDBC catalog `lake` as Spark).
#   bash experiments/run_e8.sh          # about 3 minutes; Trino must be running (1 pod)
# Steps on lake.exp.e8_push_events (rows = PushEvent of one bronze day, payload parsed with json_extract):
#   v1_create       CTAS day 03-03 with schema v1 (push_id, ref, head, size, distinct_size)
#   add_column      ADD COLUMN repository_id bigint (a payload field v1 did not keep)
#   insert_day2     INSERT day 03-04, now with repository_id
#   widen_type      size integer -> bigint
#   rename_column   head -> head_sha
#   insert_day3     INSERT day 03-05 from a payload with "size"/"distinct_size" removed, i.e. the
#                   PushEvent format GitHub uses from 07/10/2025 -> the same parser returns NULL
#   drop_readd      DROP COLUMN distinct_size, then ADD COLUMN distinct_size again
#   insert_day4     INSERT day 03-06 with every field (columns named: the column order has changed)
# Output (experiments/results/): e8_steps.csv (one row per step), e8_checks.txt (per-day checks after
#   every step), e8_time_travel.txt (old snapshot vs current), e8_schemas.txt (schema versions and
#   field ids from the current metadata.json), e8_log.txt (every statement and its output).
set -euo pipefail
res=experiments/results; mkdir -p "$res"
T=lake.exp.e8_push_events
M='lake.exp."e8_push_events$'   # prefix of the Iceberg metadata tables, closed with "

trino() { kubectl -n serving exec -i deploy/trino-coordinator -- trino --output-format="${FMT:-CSV_UNQUOTED}" 2>&1 \
          | grep -v -e 'org.jline.utils.Log' -e 'Unable to create a system terminal'; }
sql() {  # run one statement, fail loudly, keep a log
  local out; out=$(echo "$1;" | trino)
  printf -- '-- %s\n%s\n\n' "$1" "$out" >> "$res/e8_log.txt"
  if grep -q '^Query .* failed' <<<"$out"; then echo "$out" >&2; exit 1; fi
  echo "$out"
}
kubectl -n serving scale deploy/trino-coordinator --replicas=1 >/dev/null
kubectl -n serving rollout status deploy/trino-coordinator --timeout=300s >/dev/null
until echo "SELECT 1;" | trino 2>/dev/null | grep -qx 1; do sleep 5; done
: > "$res/e8_log.txt"; : > "$res/e8_checks.txt"

# PushEvent rows of one bronze day; $2 = payload expression (lets insert_day3 drop fields first)
src() {
  local p=${2:-payload}
  echo "SELECT event_id, created_at, actor_id, repo_id,
          CAST(json_extract_scalar($p, '\$.push_id') AS bigint) AS push_id,
          json_extract_scalar($p, '\$.ref') AS ref,
          json_extract_scalar($p, '\$.head') AS head,
          CAST(json_extract_scalar($p, '\$.size') AS integer) AS size,
          CAST(json_extract_scalar($p, '\$.distinct_size') AS integer) AS distinct_size
        FROM lake.bronze.gh_events WHERE source_date = DATE '$1' AND event_type = 'PushEvent'"
}
src_v2() {  # schema after add_column: + repository_id
  src "$@" | sed "s/AS distinct_size/AS distinct_size,\n          CAST(json_extract_scalar(${2:-payload}, '\$.repository_id') AS bigint) AS repository_id/"
}

day1_files() { echo "SELECT file_path || ' ' || CAST(file_size_in_bytes AS varchar) FROM ${M}files\" WHERE file_path LIKE '%created_at_day=2025-03-03%' ORDER BY 1;" | trino; }
last_ms() {  # Trino's own elapsed time of the last finished statement that starts with $1
  echo "SELECT date_diff('millisecond', created, \"end\") FROM system.runtime.queries
        WHERE query LIKE '$1%' AND state = 'FINISHED' ORDER BY created DESC LIMIT 1;" | trino
}
cols() { echo "SELECT array_join(array_agg(column_name ORDER BY ordinal_position), ' ') FROM lake.information_schema.columns
               WHERE table_schema = 'exp' AND table_name = 'e8_push_events';" | trino; }
has() { [[ " $(cols) " == *" $1 "* ]]; }

echo "step,statement_ms,snapshots,metadata_files,data_files,data_mb,day1_files_unchanged,columns" > "$res/e8_steps.csv"
record() {  # $1 step, $2 statement prefix used to read its elapsed time
  local ms snaps meta files mb same
  ms=$(last_ms "$2")
  snaps=$(echo "SELECT count(*) FROM ${M}snapshots\";" | trino)
  meta=$(echo "SELECT count(*) FROM ${M}metadata_log_entries\";" | trino)
  files=$(echo "SELECT count(*) FROM ${M}files\";" | trino)
  mb=$(echo "SELECT round(sum(file_size_in_bytes) / 1e6, 1) FROM ${M}files\";" | trino)
  if [ "$(day1_files)" = "$DAY1" ]; then same=yes; else same=NO; fi
  echo "$1,$ms,$snaps,$meta,$files,$mb,$same,$(cols)" | tee -a "$res/e8_steps.csv"
  check "$1"
}
check() {  # per-day view of the table under the current schema
  local size_col=size dsz='NULL' rid='NULL' head=head
  has head_sha && head=head_sha
  has distinct_size && dsz='count(distinct_size)'
  has repository_id && rid='count(repository_id)'
  {
    echo "== after $1   columns: $(cols)"
    echo "SELECT date(created_at) AS day, count(*) AS rows, count($head) AS head_not_null,
            count($size_col) AS size_not_null, sum($size_col) AS size_sum, $dsz AS distinct_size_not_null,
            $rid AS repository_id_not_null, typeof(max($size_col)) AS size_type
          FROM $T GROUP BY 1 ORDER BY 1;" | FMT=ALIGNED trino
  } >> "$res/e8_checks.txt"
}

echo "== v1_create"
sql "DROP TABLE IF EXISTS lake.exp.e8_probe" >/dev/null
sql "DROP TABLE IF EXISTS $T" >/dev/null
sql "CREATE TABLE $T WITH (partitioning = ARRAY['day(created_at)']) AS $(src 2025-03-03)"
S1=$(echo "SELECT snapshot_id FROM ${M}snapshots\" ORDER BY committed_at LIMIT 1;" | trino)
DAY1=$(day1_files)
record v1_create "CREATE TABLE $T"

echo "== add_column";    sql "ALTER TABLE $T ADD COLUMN repository_id bigint";                  record add_column "ALTER TABLE $T ADD COLUMN repository_id"
echo "== insert_day2";   sql "INSERT INTO $T $(src_v2 2025-03-04)";                               record insert_day2 "INSERT INTO $T"
echo "== widen_type";    sql "ALTER TABLE $T ALTER COLUMN size SET DATA TYPE bigint";            record widen_type "ALTER TABLE $T ALTER COLUMN size"
echo "== rename_column"; sql "ALTER TABLE $T RENAME COLUMN head TO head_sha";                    record rename_column "ALTER TABLE $T RENAME COLUMN head"
echo "== insert_day3"
NOSIZE="regexp_replace(payload, '\"(size|distinct_size)\":[0-9]+,', '')"   # payload in the post-07/10/2025 format
sql "INSERT INTO $T $(src_v2 2025-03-05 "$NOSIZE")"
record insert_day3 "INSERT INTO $T"
echo "== drop_readd"
sql "ALTER TABLE $T DROP COLUMN distinct_size"
sql "ALTER TABLE $T ADD COLUMN distinct_size integer"
record drop_readd "ALTER TABLE $T ADD COLUMN distinct_size"
echo "== insert_day4"
# column order of the table is now ... repository_id, distinct_size: name the columns explicitly
sql "INSERT INTO $T (event_id, created_at, actor_id, repo_id, push_id, ref, head_sha, size, repository_id, distinct_size)
     SELECT event_id, created_at, actor_id, repo_id, push_id, ref, head, size, repository_id, distinct_size
     FROM ($(src_v2 2025-03-06))"
record insert_day4 "INSERT INTO $T"

# Time travel: the first snapshot, read with the schema it was written with
{
  echo "== FOR VERSION AS OF $S1 (snapshot of v1_create)"
  echo "SELECT * FROM $T FOR VERSION AS OF $S1 LIMIT 1;" | FMT=ALIGNED trino
  echo "SELECT date(created_at) AS day, count(*) AS rows FROM $T FOR VERSION AS OF $S1 GROUP BY 1 ORDER BY 1;" | FMT=ALIGNED trino
  echo "== current snapshot"
  echo "SELECT * FROM $T WHERE created_at < TIMESTAMP '2025-03-04 00:00:00 UTC' LIMIT 1;" | FMT=ALIGNED trino
  echo "== snapshots"
  echo "SELECT committed_at, snapshot_id, operation, summary['added-data-files'] AS added_files, summary['added-records'] AS added_rows
        FROM ${M}snapshots\" ORDER BY committed_at;" | FMT=ALIGNED trino
  echo "== data files per day"
  echo "SELECT partition.created_at_day AS day, count(*) AS files, sum(record_count) AS rows,
               round(sum(file_size_in_bytes) / 1e6, 1) AS mb
        FROM ${M}files\" GROUP BY 1 ORDER BY 1;" | FMT=ALIGNED trino
} > "$res/e8_time_travel.txt"

# Schema versions as Iceberg stores them: field ids show why rename / drop+re-add behave as they do
meta=$(echo "SELECT file FROM ${M}metadata_log_entries\" ORDER BY timestamp DESC LIMIT 1;" | trino | sed 's#^s3a\?://##')
kubectl -n storage exec deploy/minio -- mc cat "local/$meta" | python3 -c '
import json, sys
m = json.load(sys.stdin)
print("current-schema-id:", m["current-schema-id"], " default-spec-id:", m["default-spec-id"])
for s in m["schemas"]:
    print("schema %d: %s" % (s["schema-id"], ", ".join("%s(id=%d,%s)" % (f["name"], f["id"], f["type"]) for f in s["fields"])))
for p in m["partition-specs"]:
    print("partition-spec %d: %s" % (p["spec-id"], ", ".join("%s(%s of field %d)" % (f["name"], f["transform"], f["source-id"]) for f in p["fields"])))
' > "$res/e8_schemas.txt"

echo; column -s, -t < "$res/e8_steps.csv"; echo; cat "$res/e8_schemas.txt"
