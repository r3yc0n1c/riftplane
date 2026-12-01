SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

CLUSTER_DIR  := infra/opentofu/local/cluster
PLATFORM_DIR := infra/opentofu/local/platform
KUBECONFIG   := $(CURDIR)/infra/opentofu/local/.kube/config

export KUBECONFIG

.PHONY: help up down status cilium-verify hubble-ui test lint proto tofu-validate mentor-review

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

up: ## Provision 3-node k3s (k3d) cluster and Cilium eBPF CNI
	tofu -chdir=$(CLUSTER_DIR) init -upgrade
	tofu -chdir=$(CLUSTER_DIR) apply -auto-approve
	tofu -chdir=$(PLATFORM_DIR) init -upgrade
	tofu -chdir=$(PLATFORM_DIR) apply -auto-approve
	@$(MAKE) cilium-verify

down: ## Destroy platform Helm releases and local k3d cluster
	-tofu -chdir=$(PLATFORM_DIR) destroy -auto-approve
	tofu -chdir=$(CLUSTER_DIR) destroy -auto-approve
	rm -rf infra/opentofu/local/.kube

status: ## Check node readiness, pod health, and container RAM footprint
	kubectl get nodes -o wide
	@echo "--- Cluster Memory Usage (Docker) ---"
	docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" $$(docker ps --filter "name=k3d-riftplane" -q)

cilium-verify: ## Verify Cilium kube-proxy replacement and Hubble status
	kubectl -n kube-system rollout status daemonset/cilium --timeout=180s
	kubectl -n kube-system exec ds/cilium -- cilium-dbg status --brief
	@echo "--- Verify KubeProxyReplacement is True ---"
	kubectl -n kube-system exec ds/cilium -- cilium-dbg status | grep -i "KubeProxyReplacement"

hubble-ui: ## Port-forward Hubble eBPF Flow UI to http://localhost:12000
	kubectl -n kube-system port-forward svc/hubble-ui 12000:80

test: ## Run Go unit and race tests across all workspace modules
	for m in pkg/common services/gateway services/outbox-relay services/pdf-worker services/bff services/loadgen cli/riftctl; do \
		echo "==> Testing $$m"; \
		(cd $$m && go test -race -count=1 ./...); \
	done

lint: ## Run golangci-lint across workspace
	golangci-lint run ./...

proto: ## Lint and generate Go protobuf stubs
	buf lint proto/
	buf generate proto/

tofu-validate: ## Format-check and validate all local OpenTofu stacks
	tofu -chdir=$(CLUSTER_DIR) fmt -check
	tofu -chdir=$(CLUSTER_DIR) validate
	tofu -chdir=$(PLATFORM_DIR) fmt -check
	tofu -chdir=$(PLATFORM_DIR) validate
