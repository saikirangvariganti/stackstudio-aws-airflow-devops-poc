#!/usr/bin/env bash
# ============================================================
# Incident Runbook: MWAA Airflow Pipeline Restart
# Usage: ./runbook_restart.sh [--env ENV_NAME] [--dag DAG_ID]
# ============================================================
set -euo pipefail

MWAA_ENV="${MWAA_ENV_NAME:-ukbank-data-airflow}"
DAG_ID="${DAG_ID_ARG:-data_ingestion_dag}"
REGION="${AWS_DEFAULT_REGION:-eu-west-2}"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

# Parse arguments
while [[ $# -gt 0 ]]; do
  case $1 in
    --env)   MWAA_ENV="$2"; shift 2 ;;
    --dag)   DAG_ID="$2";   shift 2 ;;
    --region) REGION="$2";  shift 2 ;;
    *) echo "Unknown arg: $1"; exit 1 ;;
  esac
done

log "=== MWAA Pipeline Restart Runbook ==="
log "Environment : $MWAA_ENV"
log "DAG         : $DAG_ID"
log "Region      : $REGION"

# Step 1: Check MWAA environment status
log "Step 1: Checking MWAA environment status..."
STATUS=$(aws mwaa get-environment --name "$MWAA_ENV" --region "$REGION" \
  --query 'Environment.Status' --output text 2>/dev/null || echo "UNKNOWN")
log "  MWAA status: $STATUS"

if [[ "$STATUS" != "AVAILABLE" ]]; then
  log "WARNING: MWAA environment is not AVAILABLE (current: $STATUS)"
  log "  Waiting up to 10 minutes for environment to become available..."
  for i in $(seq 1 20); do
    sleep 30
    STATUS=$(aws mwaa get-environment --name "$MWAA_ENV" --region "$REGION" \
      --query 'Environment.Status' --output text 2>/dev/null || echo "UNKNOWN")
    log "  Attempt $i/20 — status: $STATUS"
    [[ "$STATUS" == "AVAILABLE" ]] && break
  done
fi

if [[ "$STATUS" != "AVAILABLE" ]]; then
  log "ERROR: MWAA environment did not become available. Escalating to on-call."
  exit 1
fi

# Step 2: Get CLI token
log "Step 2: Obtaining MWAA CLI token..."
TOKEN_RESPONSE=$(aws mwaa create-cli-token --name "$MWAA_ENV" --region "$REGION" 2>/dev/null)
HOSTNAME=$(echo "$TOKEN_RESPONSE" | python3 -c "import sys,json; print(json.load(sys.stdin)['WebServerHostname'])")
CLI_TOKEN=$(echo "$TOKEN_RESPONSE" | python3 -c "import sys,json; print(json.load(sys.stdin)['CliToken'])")
log "  CLI token obtained for: $HOSTNAME"

# Step 3: Check for stuck/failed runs
log "Step 3: Checking for stuck DAG runs..."
FAILED_RUNS=$(curl -s -X POST \
  "https://$HOSTNAME/aws_mwaa/cli" \
  -H "Authorization: Bearer $CLI_TOKEN" \
  -H "Content-Type: text/plain" \
  -d "dags list-runs -d $DAG_ID --state failed" 2>/dev/null | head -20)
log "  Failed runs: $FAILED_RUNS"

# Step 4: Clear stuck tasks (if any)
log "Step 4: Clearing stuck tasks for last 24h..."
YESTERDAY=$(date -d '1 day ago' '+%Y-%m-%d' 2>/dev/null || date -v-1d '+%Y-%m-%d')
curl -s -X POST \
  "https://$HOSTNAME/aws_mwaa/cli" \
  -H "Authorization: Bearer $CLI_TOKEN" \
  -H "Content-Type: text/plain" \
  -d "tasks clear -d $DAG_ID --start-date $YESTERDAY --yes" > /dev/null
log "  Tasks cleared"

# Step 5: Trigger fresh DAG run
log "Step 5: Triggering fresh DAG run..."
TRIGGER_RESULT=$(curl -s -X POST \
  "https://$HOSTNAME/aws_mwaa/cli" \
  -H "Authorization: Bearer $CLI_TOKEN" \
  -H "Content-Type: text/plain" \
  -d "dags trigger $DAG_ID --conf '{\"triggered_by\": \"runbook\", \"restart\": true}'")
log "  Trigger result: $TRIGGER_RESULT"

# Step 6: Monitor for 5 minutes
log "Step 6: Monitoring pipeline for 5 minutes..."
for i in $(seq 1 5); do
  sleep 60
  RUN_STATUS=$(curl -s -X POST \
    "https://$HOSTNAME/aws_mwaa/cli" \
    -H "Authorization: Bearer $CLI_TOKEN" \
    -H "Content-Type: text/plain" \
    -d "dags list-runs -d $DAG_ID --state running" 2>/dev/null | wc -l)
  log "  Minute $i/5 — active runs: $((RUN_STATUS - 1))"
done

log "=== Runbook complete. Verify pipeline status in CloudWatch dashboard ==="
log "Dashboard: https://$REGION.console.aws.amazon.com/cloudwatch/home#dashboards:name=ukbank-data-airflow-slo-dashboard"
