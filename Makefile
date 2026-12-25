.PHONY: proto manifests generate lint test-unit test-integration migrate-up migrate-down cluster-ram stop-all port-forward port-forward-obs

CONTROLLER_GEN ?= go run sigs.k8s.io/controller-tools/cmd/controller-gen@latest

GO_TEST_FLAGS := -race -count=1

proto:
	buf lint proto
	buf generate proto

generate:
	$(CONTROLLER_GEN) object paths="./api/..."

manifests:
	$(CONTROLLER_GEN) crd paths="./api/..." output:crd:artifacts:config=deploy/helm/riftplane/crds
	mv deploy/helm/riftplane/crds/riftplane.io_pipelineslos.yaml deploy/helm/riftplane/crds/pipelineslos.riftplane.io.yaml

lint:
	golangci-lint run ./...

test-unit:
	go test $(GO_TEST_FLAGS) -short ./...

test-integration:
	go test $(GO_TEST_FLAGS) ./...

migrate-up:
	goose -dir migrations postgres "$${DATABASE_URL}" up

migrate-down:
	goose -dir migrations postgres "$${DATABASE_URL}" down

cluster-ram:
	docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}" $$(docker ps --filter "name=k3d-riftplane" -q)

stop-all:
	@if command -v k3d >/dev/null 2>&1 && k3d cluster list riftplane >/dev/null 2>&1; then \
		k3d cluster stop riftplane; \
	fi
	@docker ps -q --filter "name=riftplane" | xargs -r docker stop

port-forward:
	@echo "Port-forwarding Postgres (5432), MinIO (9000/9001), Redpanda (9092)..."
	@kubectl --kubeconfig infra/tofu/cluster/.kubeconfig -n riftplane port-forward svc/postgres 5432:5432 & \
	kubectl --kubeconfig infra/tofu/cluster/.kubeconfig -n riftplane port-forward svc/minio 9000:9000 9001:9001 & \
	kubectl --kubeconfig infra/tofu/cluster/.kubeconfig -n riftplane port-forward svc/redpanda 9092:9092 & \
	wait

port-forward-obs:
	@echo "Port-forwarding Grafana (3000), Prometheus (9091), Tempo (3200)..."
	@kubectl --kubeconfig infra/tofu/cluster/.kubeconfig -n riftplane port-forward svc/grafana 3000:3000 & \
	kubectl --kubeconfig infra/tofu/cluster/.kubeconfig -n riftplane port-forward svc/prometheus 9091:9090 & \
	kubectl --kubeconfig infra/tofu/cluster/.kubeconfig -n riftplane port-forward svc/tempo 3200:3200 & \
	wait
