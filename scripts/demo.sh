#!/usr/bin/env bash
# End-to-end demo: create the backfill task, start a run, watch progress.
set -euo pipefail

API=${API:-http://localhost:8000}

echo "==> Creating backfill task"
TASK_JSON=$(curl -sf -X POST "$API/tasks" -H 'Content-Type: application/json' -d '{
  "name": "backfill-full-name",
  "target_dsn": "postgres://demo:demo@localhost:5434/demo?sslmode=disable",
  "source_table": "users",
  "cursor_column": "id",
  "row_filter": "full_name IS NULL",
  "batch_size": 5000,
  "rate_per_sec": 200000,
  "operation_sql": "UPDATE users SET full_name = first_name || '"'"' '"'"' || last_name WHERE id >= $1 AND id <= $2 AND full_name IS NULL"
}')
TASK_ID=$(echo "$TASK_JSON" | python3 -c 'import sys,json; print(json.load(sys.stdin)["data"]["id"])')
echo "    task id: $TASK_ID"

echo "==> Starting run"
RUN_JSON=$(curl -sf -X POST "$API/tasks/$TASK_ID/runs")
RUN_ID=$(echo "$RUN_JSON" | python3 -c 'import sys,json; print(json.load(sys.stdin)["data"]["id"])')
echo "    run id: $RUN_ID"

echo "==> Watching progress (Ctrl-C to stop watching; the run keeps going)"
while true; do
  STATUS=$(curl -sf "$API/runs/$RUN_ID")
  echo "$STATUS" | python3 -c '
import sys, json
d = json.load(sys.stdin)["data"]
print(f"    state={d[\"state\"]} processed={d[\"rows_processed\"]}/{d[\"rows_total\"]} ({d[\"percent\"]:.1f}%) affected={d[\"rows_affected\"]}")'
  STATE=$(echo "$STATUS" | python3 -c 'import sys,json; print(json.load(sys.stdin)["data"]["state"])')
  [ "$STATE" = "succeeded" ] || [ "$STATE" = "failed" ] || [ "$STATE" = "killed" ] && break
  sleep 1
done

echo "==> Final state: $STATE"
