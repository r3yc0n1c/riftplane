#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${NAMESPACE:-riftplane}"
LOCAL_PORT="${LOCAL_PORT:-18080}"
GATEWAY_URL="http://127.0.0.1:${LOCAL_PORT}"
TENANT_ID="proof-$(date +%s)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKDIR="$(mktemp -d)"
SUMMARY_FILE="${WORKDIR}/summary.json"
PF_PID=""
DELAY_ACTIVE=0

cleanup() {
  if [[ "${DELAY_ACTIVE}" -eq 1 ]]; then
    kubectl -n "${NAMESPACE}" exec postgres-0 -- \
      psql -U riftplane -d riftplane -c \
      "DROP TRIGGER IF EXISTS trg_proof_delay ON documents; DROP FUNCTION IF EXISTS proof_delay_fn();" \
      >/dev/null 2>&1 || true
  fi
  if [[ -n "${PF_PID}" ]]; then
    kill "${PF_PID}" >/dev/null 2>&1 || true
  fi
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

metric_val() {
  local name="$1"
  curl -sf "${GATEWAY_URL}/metrics" | awk -v n="${name}" '$1 == n {print $2; exit}'
}

gateway_rss_mib() {
  local bytes
  bytes="$(metric_val process_resident_memory_bytes || true)"
  if [[ -z "${bytes}" ]]; then
    echo "0"
    return
  fi
  python3 -c "print(f'{float(\"${bytes}\") / (1024*1024):.2f}')"
}

GATEWAY_POD="$(kubectl -n "${NAMESPACE}" get pod -l app=gateway -o jsonpath='{.items[0].metadata.name}')"
echo "Gateway pod: ${GATEWAY_POD}"
echo "Tenant ID:   ${TENANT_ID}"

kubectl -n "${NAMESPACE}" port-forward svc/gateway "${LOCAL_PORT}:8080" >"${WORKDIR}/pf.log" 2>&1 &
PF_PID=$!

for _ in $(seq 1 30); do
  if curl -sf "${GATEWAY_URL}/readyz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done
curl -sf "${GATEWAY_URL}/readyz" >/dev/null

# Sample AIMD metrics in background while k6 runs
SAMPLE_LOG="${WORKDIR}/samples.csv"
echo "t_sec,phase,aimd_limit,rtt_min_s,rss_mib" > "${SAMPLE_LOG}"
START_EPOCH="$(date +%s)"

(
  # Warmup 30s
  for i in $(seq 1 6); do
    sleep 5
    NOW=$(( $(date +%s) - START_EPOCH ))
    LIM="$(metric_val riftplane_aimd_limit || echo 0)"
    RTT="$(metric_val riftplane_aimd_rtt_min_seconds || echo 0)"
    RSS="$(gateway_rss_mib)"
    echo "${NOW},warmup,${LIM},${RTT},${RSS}" >> "${SAMPLE_LOG}"
  done

  # Inject 50ms Postgres insert delay for spike (60s)
  kubectl -n "${NAMESPACE}" exec postgres-0 -- \
    psql -U riftplane -d riftplane -c \
    "CREATE OR REPLACE FUNCTION proof_delay_fn() RETURNS trigger AS \$\$ BEGIN PERFORM pg_sleep(0.05); RETURN NEW; END; \$\$ LANGUAGE plpgsql; DROP TRIGGER IF EXISTS trg_proof_delay ON documents; CREATE TRIGGER trg_proof_delay BEFORE INSERT ON documents FOR EACH ROW EXECUTE FUNCTION proof_delay_fn();" \
    >/dev/null
  touch "${WORKDIR}/delay_active"

  for i in $(seq 1 12); do
    sleep 5
    NOW=$(( $(date +%s) - START_EPOCH ))
    LIM="$(metric_val riftplane_aimd_limit || echo 0)"
    RTT="$(metric_val riftplane_aimd_rtt_min_seconds || echo 0)"
    RSS="$(gateway_rss_mib)"
    echo "${NOW},spike,${LIM},${RTT},${RSS}" >> "${SAMPLE_LOG}"
  done

  # Remove delay for cooldown (30s)
  kubectl -n "${NAMESPACE}" exec postgres-0 -- \
    psql -U riftplane -d riftplane -c \
    "DROP TRIGGER IF EXISTS trg_proof_delay ON documents; DROP FUNCTION IF EXISTS proof_delay_fn();" \
    >/dev/null
  rm -f "${WORKDIR}/delay_active"

  for i in $(seq 1 6); do
    sleep 5
    NOW=$(( $(date +%s) - START_EPOCH ))
    LIM="$(metric_val riftplane_aimd_limit || echo 0)"
    RTT="$(metric_val riftplane_aimd_rtt_min_seconds || echo 0)"
    RSS="$(gateway_rss_mib)"
    echo "${NOW},cooldown,${LIM},${RTT},${RSS}" >> "${SAMPLE_LOG}"
  done
) &
SAMPLER_PID=$!

# Run k6 (prefer local binary, fallback to docker grafana/k6)
if command -v k6 >/dev/null 2>&1; then
  GATEWAY_URL="${GATEWAY_URL}" TENANT_ID="${TENANT_ID}" SUMMARY_PATH="${SUMMARY_FILE}" \
    k6 run "${SCRIPT_DIR}/phase1_burst.js"
else
  touch "${SUMMARY_FILE}"
  chmod 666 "${SUMMARY_FILE}"
  docker run --rm --network=host --user "$(id -u):$(id -g)" \
    -e GATEWAY_URL="${GATEWAY_URL}" \
    -e TENANT_ID="${TENANT_ID}" \
    -e SUMMARY_PATH="/tmp/summary.json" \
    -v "${SCRIPT_DIR}/phase1_burst.js:/scripts/phase1_burst.js:ro" \
    -v "${SUMMARY_FILE}:/tmp/summary.json" \
    grafana/k6:latest run /scripts/phase1_burst.js
fi

wait "${SAMPLER_PID}"
# Ensure delay trigger removed even if sampler exited early
kubectl -n "${NAMESPACE}" exec postgres-0 -- \
  psql -U riftplane -d riftplane -c \
  "DROP TRIGGER IF EXISTS trg_proof_delay ON documents; DROP FUNCTION IF EXISTS proof_delay_fn();" \
  >/dev/null 2>&1 || true

echo ""
echo "=== AIMD & RSS Samples ==="
cat "${SAMPLE_LOG}"
echo ""

# Extract key numbers
RESTARTS="$(kubectl -n "${NAMESPACE}" get pod "${GATEWAY_POD}" -o jsonpath='{.status.containerStatuses[0].restartCount}')"
DB_ROWS="$(kubectl -n "${NAMESPACE}" exec postgres-0 -- \
  psql -U riftplane -d riftplane -tAc "SELECT count(*) FROM documents WHERE tenant_id = '${TENANT_ID}';")"
ACCEPTED="$(python3 -c "import json; print(int(json.load(open('${SUMMARY_FILE}'))['accepted']))")"
SHED="$(python3 -c "import json; print(int(json.load(open('${SUMMARY_FILE}'))['shed_429']))")"
P99_MS="$(python3 -c "import json; print(f\"{json.load(open('${SUMMARY_FILE}'))['accepted_p99_ms']:.2f}\")")"

MIN_SPIKE_LIMIT="$(awk -F, '$2=="spike" {if (m=="" || $3<m) m=$3} END {print m}' "${SAMPLE_LOG}")"
MAX_COOLDOWN_LIMIT="$(awk -F, '$2=="cooldown" {if (m=="" || $3>m) m=$3} END {print m}' "${SAMPLE_LOG}")"
WARMUP_RTT_MIN="$(awk -F, '$2=="warmup" {v=$4} END {print v}' "${SAMPLE_LOG}")"
PEAK_RSS_MIB="$(awk -F, 'NR>1 {if (m=="" || $5>m) m=$5} END {print m}' "${SAMPLE_LOG}")"

echo "=== Assertions ==="
echo "restartCount:        ${RESTARTS} (expect 0)"
echo "peak RSS (MiB):      ${PEAK_RSS_MIB} (expect < 200)"
echo "warmup RTT_min (s):  ${WARMUP_RTT_MIN}"
echo "min spike limit:     ${MIN_SPIKE_LIMIT}"
echo "max cooldown limit:  ${MAX_COOLDOWN_LIMIT}"
echo "accepted (200/202):  ${ACCEPTED}"
echo "shed (429):          ${SHED}"
echo "accepted p99 (ms):   ${P99_MS}"
echo "db rows (tenant):    ${DB_ROWS} (expect == ${ACCEPTED})"

FAIL=0
[[ "${RESTARTS}" -eq 0 ]] || { echo "FAIL: restartCount != 0"; FAIL=1; }
python3 -c "import sys; sys.exit(0 if float('${PEAK_RSS_MIB}') < 200.0 else 1)" || { echo "FAIL: peak RSS >= 200 MiB"; FAIL=1; }
[[ "${DB_ROWS}" -eq "${ACCEPTED}" ]] || { echo "FAIL: db rows (${DB_ROWS}) != accepted (${ACCEPTED})"; FAIL=1; }
[[ "${SHED}" -gt 0 ]] || { echo "FAIL: expected shed_429 > 0 under 10x burst + DB delay"; FAIL=1; }
python3 -c "import sys; sys.exit(0 if float('${MAX_COOLDOWN_LIMIT}') >= float('${MIN_SPIKE_LIMIT}') else 1)" || { echo "FAIL: AIMD limit did not recover during cooldown"; FAIL=1; }

if [[ "${FAIL}" -ne 0 ]]; then
  echo "PROOF FAILED"
  exit 1
fi
echo "PROOF PASSED"
