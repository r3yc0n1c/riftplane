#!/usr/bin/env bash
set -euo pipefail

DIRS=(
    ".github/workflows"
    "proto/riftplane/ingest/v1"
    "pkg/common"
    "services/gateway/cmd/gateway"
    "services/gateway/internal"
    "services/outbox-relay/cmd/relay"
    "services/outbox-relay/internal"
    "services/pdf-worker/cmd/worker"
    "services/pdf-worker/internal"
    "services/bff/cmd/bff"
    "services/loadgen/cmd/loadgen"
    "cli/riftctl/cmd/riftctl"
    "operator"
    "chaos/scenarios"
    "chaos/postmortem"
    "infra/opentofu/local/cluster/templates"
    "infra/opentofu/local/platform/values"
    "infra/opentofu/oci"
    "infra/helm"
    "infra/argocd"
    "observability/prometheus"
    "observability/beyla"
    "observability/grafana"
    "migrations"
    "web"
    "docs"
)

for d in "${DIRS[@]}"; do
    mkdir -p "$d"
done

GO_MODULES=(
    "pkg/common"
    "services/gateway"
    "services/outbox-relay"
    "services/pdf-worker"
    "services/bff"
    "services/loadgen"
    "cli/riftctl"
)

for mod in "${GO_MODULES[@]}"; do
    if [[ ! -f "${mod}/go.mod" ]]; then
        (cd "$mod" && go mod init "github.com/r3yc0n1c/riftplane/${mod}")
    fi
done

echo "Repo initialized. Run 'go work sync' after adding deps."
