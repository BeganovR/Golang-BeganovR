-include .env
export
.DEFAULT_GOAL := require-database-url

GOOSE_DRIVER := postgres
GOOSE_DBSTRING = $(DATABASE_URL)
GOOSE_MIGRATION_DIR := migrations
PROTO_ROOT := contracts/proto
PROTO_OUT := internal/generated
PUSH_PROTO := push/v1/push.proto
PUSH_GO_PACKAGE := github.com/BeganovR/Golang-BeganovR/internal/generated/push/v1
TRIP_COMMANDS_DLQ_TOPIC ?= trip.commands.v1.dlq
BROKER_DLQ_MAX_BATCH_BYTES ?= 1052672

.PHONY: generate migrate migrate-down require-database-url prepare-broker run test test-integration lint docker-build docker-run

prepare-broker:
	@test -n "$$BROKER_BROKERS" || { echo "BROKER_BROKERS не задан: выполните tripgoctl connect" >&2; exit 1; }
	rpk topic alter-config "$$TRIP_COMMANDS_DLQ_TOPIC" --set "max.message.bytes=$$BROKER_DLQ_MAX_BATCH_BYTES" -X "brokers=$$BROKER_BROKERS"

require-database-url:
	@test -n "$$DATABASE_URL" || { echo "DATABASE_URL не задан: выполните tripgoctl environment start, он создаёт .env" >&2; exit 1; }

generate:
	go tool oapi-codegen -config oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	mkdir -p $(PROTO_OUT)
	@set -e; tools=$$(mktemp -d); trap 'rm -rf "$$tools"' EXIT; \
	go build -o "$$tools/" google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc; \
	protoc -I $(PROTO_ROOT) \
		--plugin=protoc-gen-go="$$tools/protoc-gen-go" \
		--plugin=protoc-gen-go-grpc="$$tools/protoc-gen-go-grpc" \
		--go_out=$(PROTO_OUT) --go_opt=paths=source_relative --go_opt=M$(PUSH_PROTO)=$(PUSH_GO_PACKAGE) \
		--go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative --go-grpc_opt=M$(PUSH_PROTO)=$(PUSH_GO_PACKAGE) \
		$(PROTO_ROOT)/trip/v1/trip_service.proto $(PROTO_ROOT)/$(PUSH_PROTO)
	go generate ./internal/...

migrate: require-database-url
	go tool goose up

migrate-down: require-database-url
	go tool goose down

run:
	go run ./cmd/trip-service

test:
	@mkdir -p bin
	go test -race -coverprofile=bin/coverage.out ./...
	go tool cover -func=bin/coverage.out

test-integration:
	@test -n "$${INTEGRATION_DATABASE_URL:-$${DATABASE_URL:-}}" || { echo "Задайте INTEGRATION_DATABASE_URL или DATABASE_URL" >&2; exit 1; }
	go test -race -tags=integration -count=2 ./internal/repository/... ./internal/infra/postgres/transaction/... ./internal/container

lint:
	golangci-lint run ./...

docker-build:
	docker build -f deploy/Dockerfile -t trip-service .

docker-run: require-database-url
	docker run --rm --network host --env-file .env trip-service
