#!/usr/bin/env bash
set -euo pipefail

# FlashCart DLT Replay CLI
# Defaults to --dry-run (safe preview). Pass --execute to publish records.
# Requires ORDER_ADMIN_TOKEN in the environment (fail-closed).

ORDER_SERVICE_URL="${ORDER_SERVICE_URL:-http://127.0.0.1:8085}"
DLT_TOPIC=""
PARTITION=""
FROM_OFFSET=""
TO_OFFSET=""
MAX_RECORDS="50"
RATE_LIMIT="50"
DRY_RUN="true"
ACTOR="${USER:-admin}"
REASON=""
LIST_MODE="false"
JOB_ID=""

usage() {
  cat <<'EOF'
Usage:
  ORDER_ADMIN_TOKEN=<token> tools/dlt-replay.sh --dlt-topic <topic> [options]
  ORDER_ADMIN_TOKEN=<token> tools/dlt-replay.sh --list
  ORDER_ADMIN_TOKEN=<token> tools/dlt-replay.sh --job-id <uuid>

Options:
  --dlt-topic <topic>      Allowlisted DLT topic (required for replay/dry-run)
  --partition <int>        Optional single partition filter
  --from-offset <long>     Optional inclusive start offset
  --to-offset <long>       Optional inclusive end offset
  --max-records <int>      Bounded batch limit (default: 50)
  --rate-limit <int>       Max records/sec (default: 50)
  --dry-run                Preview only without publishing (default)
  --execute                Actually publish selected records to target topic
  --actor <name>           Operator identity recorded in audit log (default: $USER)
  --reason <text>          Operator reason recorded in audit log
  --list                   List recent replay audit jobs
  --job-id <uuid>          Inspect a specific replay audit job
  -h, --help               Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dlt-topic) DLT_TOPIC="$2"; shift 2 ;;
    --partition) PARTITION="$2"; shift 2 ;;
    --from-offset) FROM_OFFSET="$2"; shift 2 ;;
    --to-offset) TO_OFFSET="$2"; shift 2 ;;
    --max-records) MAX_RECORDS="$2"; shift 2 ;;
    --rate-limit) RATE_LIMIT="$2"; shift 2 ;;
    --dry-run) DRY_RUN="true"; shift ;;
    --execute) DRY_RUN="false"; shift ;;
    --actor) ACTOR="$2"; shift 2 ;;
    --reason) REASON="$2"; shift 2 ;;
    --list) LIST_MODE="true"; shift ;;
    --job-id) JOB_ID="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

if [[ -z "${ORDER_ADMIN_TOKEN:-}" ]]; then
  echo "ERROR: ORDER_ADMIN_TOKEN environment variable is required." >&2
  exit 1
fi

if [[ "$LIST_MODE" == "true" ]]; then
  curl -fsS \
    -H "X-Admin-Token: ${ORDER_ADMIN_TOKEN}" \
    "${ORDER_SERVICE_URL}/admin/dlt/replays"
  echo ""
  exit 0
fi

if [[ -n "$JOB_ID" ]]; then
  curl -fsS \
    -H "X-Admin-Token: ${ORDER_ADMIN_TOKEN}" \
    "${ORDER_SERVICE_URL}/admin/dlt/replays/${JOB_ID}"
  echo ""
  exit 0
fi

if [[ -z "$DLT_TOPIC" ]]; then
  echo "ERROR: --dlt-topic is required unless --list or --job-id is specified." >&2
  usage
  exit 1
fi

PAYLOAD=$(python3 - "$DLT_TOPIC" "$PARTITION" "$FROM_OFFSET" "$TO_OFFSET" "$MAX_RECORDS" "$DRY_RUN" "$RATE_LIMIT" "$REASON" <<'PY'
import json, sys
topic, part, from_off, to_off, max_rec, dry_run, rate, reason = sys.argv[1:]
body = {
    "dltTopic": topic,
    "maxRecords": int(max_rec),
    "dryRun": dry_run == "true",
    "rateLimitPerSecond": int(rate),
}
if part:
    body["partition"] = int(part)
if from_off:
    body["fromOffset"] = int(from_off)
if to_off:
    body["toOffset"] = int(to_off)
if reason:
    body["reason"] = reason
print(json.dumps(body))
PY
)

curl -fsS -X POST \
  -H "Content-Type: application/json" \
  -H "X-Admin-Token: ${ORDER_ADMIN_TOKEN}" \
  -H "X-Admin-Actor: ${ACTOR}" \
  -d "$PAYLOAD" \
  "${ORDER_SERVICE_URL}/admin/dlt/replay"
echo ""
