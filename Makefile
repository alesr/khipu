.DEFAULT_GOAL := help
PROJECT_NAME := khipu

# Create .env from .env.example on first use so docker compose and tools get variables
ifeq (,$(wildcard .env))
  ifneq (,$(wildcard .env.example))
    $(shell cp .env.example .env)
  endif
endif
ifneq (,$(wildcard .env))
  include .env
  export
endif

.PHONY: help
help:
	@echo "------------------------------------------------------------------------"
	@echo "${PROJECT_NAME}"
	@echo "------------------------------------------------------------------------"
	@awk 'BEGIN {FS = ":.*?## "}; $$0 ~ "^[[:alnum:]_/%-]+:.*?## " {printf "\033[36m%-30s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST) | sort

.PHONY: build
build: ## Build the binary
	go build -o bin/$(PROJECT_NAME) ./cmd/khipu/

.PHONY: run
run: ## Run the ingest server (requires db-up)
	@echo "Waiting for ClickHouse to be healthy..."
	@until docker compose -f build/docker-compose.yml exec clickhouse clickhouse-client --query "SELECT 1" >/dev/null 2>&1; do sleep 1; done
	go run ./cmd/khipu/

.PHONY: db-up
db-up: ## Start ClickHouse container
	docker compose -f build/docker-compose.yml up -d

.PHONY: db-down
db-down: ## Stop and remove ClickHouse container
	docker compose -f build/docker-compose.yml down -v

.PHONY: metricgen
metricgen: ## Run metric generation
	go run ./cmd/metricgen/ $(ARGS)

.PHONY: ch
ch: ## Connect to ClickHouse
	docker compose -f build/docker-compose.yml exec clickhouse clickhouse-client --user default --password dev

.PHONY: test
test: ## Run unit tests
	go test -short -race -count=1 -v ./...

.PHONY: test-integration
test-integration: ## Run integration tests
	go test -count=1 -v ./...

.PHONY: test-all
test-all: test-integration ## Run all tests

.PHONY: fmt
fmt: ## Format code
	go fmt ./...

.PHONY: vet
vet: ## Vet code
	go vet ./...

.PHONY: lint
lint: vet ## Lint code
	@if command -v staticcheck >/dev/null 2>&1; then \
		staticcheck ./...; \
	else \
		echo "staticcheck not installed, skipping (go install honnef.co/go/tools/cmd/staticcheck@latest)"; \
	fi

.PHONY: tidy
tidy: ## Tidy dependencies
	go mod tidy

.PHONY: clean
clean: ## Clean build artifacts
	go clean ./...
