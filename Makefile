.PHONY: proto lint test-unit test-integration migrate-up migrate-down cluster-ram

GO_TEST_FLAGS := -race -count=1

proto:
	buf lint proto
	buf generate proto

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