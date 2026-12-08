OAPI_CODEGEN_VERSION := v2.7.0
OAPI_CODEGEN := $(CURDIR)/bin/oapi-codegen
DOCKER_COMPOSE_FILE := $(CURDIR)/deployments/docker-compose/docker-compose.yaml

.PHONY: build run oapi-codegen generate generate-mocks generate-check lint fmt migrate up seed down clean

build:
	go build -trimpath -o bin/inspector ./cmd/inspector
	go build -trimpath -o bin/migrator ./cmd/migrator

migrate:
	MIGRATOR_CONFIG_PATH=config/local.yaml go run ./cmd/migrator

run:
	CONFIG_PATH=config/local.yaml go run ./cmd/inspector

oapi-codegen:
	mkdir -p bin
	GOBIN=$(CURDIR)/bin go install github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@$(OAPI_CODEGEN_VERSION)

generate: oapi-codegen generate-mocks
	PATH="$(CURDIR)/bin:$(PATH)" go generate -run=oapi-codegen ./internal/api/oapi

generate-mocks:
	go generate -run='tool moq' ./internal/api/rest ./internal/service

generate-check: oapi-codegen
	@set -e; generated=$$(mktemp -d); trap 'rm -rf "$$generated"' EXIT; \
	cp "$(CURDIR)/go.mod" "$$generated/go.mod"; \
	cd "$$generated"; \
	$(OAPI_CODEGEN) -config "$(CURDIR)/internal/api/oapi/gen_config.yaml" "$(CURDIR)/swagger.yaml"; \
	diff -u "$(CURDIR)/internal/api/oapi/error_inspector.go" error_inspector.go

lint:
	task lint

fmt:
	task fmt

up:
	docker compose -f "$(DOCKER_COMPOSE_FILE)" up --build -d --wait
	$(MAKE) seed
	@printf '\n  UI and API  http://127.0.0.1:8083\n  River UI    http://127.0.0.1:8083/river/\n\n'

seed:
	docker compose -f "$(DOCKER_COMPOSE_FILE)" run --rm seed

clean:
	docker compose -f "$(DOCKER_COMPOSE_FILE)" down -v --remove-orphans

down:
	docker compose -f "$(DOCKER_COMPOSE_FILE)" down
