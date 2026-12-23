#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${NAMESPACE:-riftplane}"
GW_PORT="${GW_PORT:-18080}"
PG_PORT="${PG_PORT:-15432}"
RP_PORT="${RP_PORT:-19092}"
RELAY_PORT="${RELAY_PORT:-18081}"
TENANT_ID="p2-proof-$(date +%s)"
WORKDIR="$(mktemp -d)"
PF_PIDS=()

cleanup() {
  for pid in "${PF_PIDS[@]:-}"; do
    kill "${pid}" >/dev/null 2>&1 || true
  done
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

mapfile -t RELAY_PODS < <(kubectl -n "${NAMESPACE}" get pod -l app=relay -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
if [[ "${#RELAY_PODS[@]}" -lt 2 ]]; then
  echo "ERROR: expected at least 2 relay pods, found ${#RELAY_PODS[@]}" >&2
  exit 1
fi
KILL_POD="${RELAY_PODS[0]}"
SURVIVOR_POD="${RELAY_PODS[1]}"
echo "Kill pod:     ${KILL_POD}"
echo "Survivor pod: ${SURVIVOR_POD}"
echo "Tenant ID:    ${TENANT_ID}"

kubectl -n "${NAMESPACE}" port-forward svc/gateway "${GW_PORT}:8080" >"${WORKDIR}/pf-gw.log" 2>&1 &
PF_PIDS+=($!)
kubectl -n "${NAMESPACE}" port-forward svc/postgres "${PG_PORT}:5432" >"${WORKDIR}/pf-pg.log" 2>&1 &
PF_PIDS+=($!)
kubectl -n "${NAMESPACE}" port-forward svc/redpanda "${RP_PORT}:9092" >"${WORKDIR}/pf-rp.log" 2>&1 &
PF_PIDS+=($!)
kubectl -n "${NAMESPACE}" port-forward "pod/${SURVIVOR_POD}" "${RELAY_PORT}:8081" >"${WORKDIR}/pf-relay.log" 2>&1 &
PF_PIDS+=($!)

for _ in $(seq 1 30); do
  if curl -sf "http://127.0.0.1:${GW_PORT}/readyz" >/dev/null 2>&1 && \
     curl -sf "http://127.0.0.1:${RELAY_PORT}/readyz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

# Build riftctl locally for replay check
RIFTCTL_BIN="${WORKDIR}/riftctl"
go build -o "${RIFTCTL_BIN}" ./cmd/riftctl

# Poll survivor relay RSS in background
RSS_LOG="${WORKDIR}/relay_rss.log"
: > "${RSS_LOG}"
(
  while true; do
    bytes="$(curl -sf "http://127.0.0.1:${RELAY_PORT}/metrics" 2>/dev/null | awk '$1 == "process_resident_memory_bytes" {print $2; exit}' || true)"
    if [[ -n "${bytes}" ]]; then
      echo "${bytes}" >> "${RSS_LOG}"
    fi
    sleep 1
  done
) &
PF_PIDS+=($!)

RIFTPLANE_E2E=1 \
GATEWAY_URL="http://127.0.0.1:${GW_PORT}" \
DATABASE_URL="postgres://riftplane:riftplane@127.0.0.1:${PG_PORT}/riftplane?sslmode=disable" \
REDPANDA_BROKERS="127.0.0.1:${RP_PORT}" \
K8S_NAMESPACE="${NAMESPACE}" \
RELAY_POD_TO_KILL="${KILL_POD}" \
TENANT_ID="${TENANT_ID}" \
RIFTCTL_BIN="${RIFTCTL_BIN}" \
go test -v -count=1 ./tests/e2e -run TestPhase2RelayKillAndReplay

PEAK_MIB="$(python3 -c "
import sys
vals = [float(x) for x in open('${RSS_LOG}').read().split() if x.strip()]
print(f'{max(vals)/(1024*1024):.2f}' if vals else '0.00')
")"
echo "Survivor relay (${SURVIVOR_POD}) peak RSS: ${PEAK_MIB} MiB (limit 96.00 MiB)"
python3 -c "import sys; sys.exit(0 if float('${PEAK_MIB}') < 96.0 else 1)"
