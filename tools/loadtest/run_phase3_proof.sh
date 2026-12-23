#!/usr/bin/env bash
set -euo pipefail

# Phase 3 Golden 50-PDF Corpus E2E Proof
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CORPUS_DIR="$(mktemp -d "${TMPDIR:-/tmp}/riftplane-phase3-XXXXXX")"
TENANT_ID="phase3-proof-$(date +%s)"
NAMESPACE="${NAMESPACE:-riftplane}"
GATEWAY_LOCAL_PORT="${GATEWAY_LOCAL_PORT:-18080}"
TIMEOUT_SECS="${TIMEOUT_SECS:-180}"

cleanup() {
  if [[ -n "${PF_PID:-}" ]]; then
    kill "${PF_PID}" 2>/dev/null || true
    wait "${PF_PID}" 2>/dev/null || true
  fi
  rm -rf "${CORPUS_DIR}"
}
trap cleanup EXIT

echo "[phase3] generating 50-PDF seeded corpus (seed=42) into ${CORPUS_DIR}"
(
  cd "${ROOT_DIR}/tools/synthgen"
  uv run python -m synthgen --seed 42 --count 50 --out "${CORPUS_DIR}"
)

echo "[phase3] port-forwarding gateway:${GATEWAY_LOCAL_PORT}"
kubectl -n "${NAMESPACE}" port-forward svc/gateway "${GATEWAY_LOCAL_PORT}:8080" >/dev/null 2>&1 &
PF_PID=$!
for _ in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:${GATEWAY_LOCAL_PORT}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

echo "[phase3] ingesting 50 PDFs under tenant=${TENANT_ID}"
INGEST_JSON="$(python3 - "${CORPUS_DIR}" "${TENANT_ID}" "http://127.0.0.1:${GATEWAY_LOCAL_PORT}" <<'PY'
import json, sys, urllib.request
from pathlib import Path

corpus_dir = Path(sys.argv[1])
tenant_id = sys.argv[2]
base_url = sys.argv[3]
manifest = json.loads((corpus_dir / "manifest.json").read_text())

items = manifest if isinstance(manifest, list) else manifest.get("documents", [])
assert len(items) == 50, f"expected 50 manifest items, got {len(items)}"

edge_rejected = []
accepted = 0
for i, entry in enumerate(items):
    filename = entry.get("filename") or entry.get("file") or entry.get("path")
    pdf_path = corpus_dir / filename
    boundary = f"----riftplane-{i}"
    body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="tenant_id"\r\n\r\n{tenant_id}\r\n'
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="idempotency_key"\r\n\r\n{tenant_id}-{i}\r\n'
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{pdf_path.name}"\r\n'
        f"Content-Type: application/pdf\r\n\r\n"
    ).encode("utf-8") + pdf_path.read_bytes() + f"\r\n--{boundary}--\r\n".encode("utf-8")
    req = urllib.request.Request(
        f"{base_url}/v1/documents",
        data=body,
        method="POST",
        headers={
            "Content-Type": f"multipart/form-data; boundary={boundary}",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            assert 200 <= resp.status < 300, f"upload failed for {filename}: HTTP {resp.status}"
            accepted += 1
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace").strip()
        if exc.code == 400 and entry.get("expected_status") == "QUARANTINED":
            edge_rejected.append(f"{tenant_id}-{i}")
            print(f"[phase3] edge-rejected poison pill #{i} {filename}: HTTP 400 ({err_body})", file=sys.stderr)
            continue
        raise RuntimeError(f"upload failed for #{i} {filename} (expected={entry.get('expected_status')}): HTTP {exc.code}: {err_body}") from exc
print(json.dumps({"accepted": accepted, "edge_rejected": edge_rejected}))
PY
)"
ACCEPTED_COUNT="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["accepted"])' "${INGEST_JSON}")"
EDGE_REJECTED_JSON="$(python3 -c 'import json,sys; print(json.dumps(json.loads(sys.argv[1])["edge_rejected"]))' "${INGEST_JSON}")"
echo "[phase3] accepted=${ACCEPTED_COUNT} edge_rejected=$(python3 -c 'import json,sys; print(len(json.loads(sys.argv[1])))' "${EDGE_REJECTED_JSON}")"

echo "[phase3] waiting for terminal states (VALIDATED, NEEDS_REVIEW, QUARANTINED) for ${ACCEPTED_COUNT} docs"
deadline=$((SECONDS + TIMEOUT_SECS))
while (( SECONDS < deadline )); do
  terminal_count="$(kubectl -n "${NAMESPACE}" exec -i postgres-0 -- psql -U riftplane -d riftplane -tAc \
    "SELECT count(*) FROM documents WHERE tenant_id = '${TENANT_ID}' AND status IN ('VALIDATED','NEEDS_REVIEW','QUARANTINED');" | tr -d '[:space:]')"
  unpublished_count="$(kubectl -n "${NAMESPACE}" exec -i postgres-0 -- psql -U riftplane -d riftplane -tAc \
    "SELECT count(*) FROM outbox_events o JOIN documents d ON d.doc_id = o.doc_id WHERE d.tenant_id = '${TENANT_ID}' AND o.published_at IS NULL;" | tr -d '[:space:]')"
  if [[ "${terminal_count}" == "${ACCEPTED_COUNT}" && "${unpublished_count}" == "0" ]]; then
    echo "[phase3] all ${ACCEPTED_COUNT} accepted documents terminal and outbox drained (0 unpublished)"
    break
  fi
  sleep 2
done

if [[ "${terminal_count:-0}" != "${ACCEPTED_COUNT}" || "${unpublished_count:-1}" != "0" ]]; then
  echo "[phase3] TIMEOUT: terminal=${terminal_count:-0}/${ACCEPTED_COUNT} unpublished=${unpublished_count:-?}" >&2
  exit 1
fi

echo "[phase3] verifying manifest parity against Postgres"
DB_JSON="$(kubectl -n "${NAMESPACE}" exec -i postgres-0 -- psql -U riftplane -d riftplane -tAc \
  "SELECT json_agg(row_to_json(t)) FROM (
     SELECT d.idempotency_key, d.status, COALESCE(to_json(e.violation_codes), '[]'::json) AS violation_codes
     FROM documents d
     LEFT JOIN extraction_results e ON e.doc_id = d.doc_id
     WHERE d.tenant_id = '${TENANT_ID}'
     ORDER BY d.idempotency_key
   ) t;")"

python3 - "${CORPUS_DIR}/manifest.json" "${TENANT_ID}" "${DB_JSON}" "${EDGE_REJECTED_JSON}" <<'PY'
import json, sys
from pathlib import Path

manifest = json.loads(Path(sys.argv[1]).read_text())
tenant_id = sys.argv[2]
rows = json.loads(sys.argv[3])
edge_rejected = set(json.loads(sys.argv[4]))
items = manifest if isinstance(manifest, list) else manifest.get("documents", [])
by_key = {r["idempotency_key"]: r for r in rows}

digital_mismatches = []
ocr_mismatches = []
false_validated = []
counts = {}
ocr_total = 0
for i, entry in enumerate(items):
    key = f"{tenant_id}-{i}"
    expected_status = entry["expected_status"]
    expected_violations = sorted(entry.get("expected_violations", entry.get("expected_violation_codes", [])))
    is_ocr = entry.get("expected_lane") == "docs.ingested.ocr"
    if is_ocr:
        ocr_total += 1
    counts[expected_status] = counts.get(expected_status, 0) + 1
    if key in edge_rejected and expected_status == "QUARANTINED":
        continue
    got = by_key.get(key)
    if not got:
        (ocr_mismatches if is_ocr else digital_mismatches).append(
            (key, "MISSING", expected_status, [], expected_violations)
        )
        continue
    got_status = got["status"]
    got_violations = sorted(got["violation_codes"] or [])
    if got_status != expected_status or (expected_status == "NEEDS_REVIEW" and got_violations != expected_violations):
        item = (key, got_status, expected_status, got_violations, expected_violations)
        if is_ocr:
            ocr_mismatches.append(item)
            if got_status == "VALIDATED":
                false_validated.append(item)
        else:
            digital_mismatches.append(item)

if digital_mismatches:
    for m in digital_mismatches[:10]:
        print("DIGITAL/POISON MISMATCH:", m, file=sys.stderr)
    sys.exit(f"[phase3] parity failed: {len(digital_mismatches)} digital/poison mismatches")

if false_validated:
    for m in false_validated[:10]:
        print("FALSE VALIDATED (OCR):", m, file=sys.stderr)
    sys.exit(f"[phase3] parity failed: {len(false_validated)} silent false-VALIDATED OCR records")

ocr_matched = ocr_total - len(ocr_mismatches)
ocr_pct = (ocr_matched / ocr_total * 100.0) if ocr_total else 100.0
for m in ocr_mismatches:
    print("OCR NEEDS_REVIEW MISMATCH (allowed >=95%):", m, file=sys.stderr)
if ocr_pct < 95.0:
    sys.exit(f"[phase3] OCR parity {ocr_matched}/{ocr_total} ({ocr_pct:.1f}%) below 95.0% gate")

total_matched = len(items) - len(digital_mismatches) - len(ocr_mismatches)
print(f"[phase3] PARITY OK total={total_matched}/{len(items)} digital/poison=100% ocr={ocr_matched}/{ocr_total} ({ocr_pct:.1f}%) false_validated=0 counts={counts}")
PY

echo "[phase3] checking pod restarts (OOMKilled == 0)"
for app in gateway relay worker-fast worker-ocr; do
  restarts="$(kubectl -n "${NAMESPACE}" get pods -l "app=${app}" -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | awk '{s+=$1} END {print s+0}')"
  if [[ "${restarts}" != "0" ]]; then
    echo "[phase3] FAIL: app=${app} has restarts=${restarts}" >&2
    exit 1
  fi
  echo "[phase3] app=${app} restarts=0"
done

echo "[phase3] checking cluster RAM"
make -C "${ROOT_DIR}" cluster-ram
echo "[phase3] PROOF PASSED"
