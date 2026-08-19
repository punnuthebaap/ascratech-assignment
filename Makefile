# Development tasks. Run `make help` for a summary.

SHELL := /bin/sh
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
TEST_DB ?= postgres://contacts:contacts_dev_password@localhost:5432/contacts?sslmode=disable

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## Build the API binary
	go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o bin/api ./cmd/api

.PHONY: run
run: ## Run the API locally (requires DATABASE_URL)
	go run ./cmd/api

.PHONY: test
test: ## Run unit tests only (no database required)
	go test -race -short ./...

.PHONY: test-integration
test-integration: ## Run all tests including PostgreSQL integration tests
	TEST_DATABASE_URL="$(TEST_DB)" go test -race -count=1 ./...

.PHONY: cover
cover: ## Run all tests and open an HTML coverage report
	TEST_DATABASE_URL="$(TEST_DB)" go test -race -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out

.PHONY: lint
lint: ## Check formatting and run go vet
	@test -z "$$(gofmt -l ./cmd ./internal ./migrations)" || \
		(echo "gofmt issues in:"; gofmt -l ./cmd ./internal ./migrations; exit 1)
	go vet ./...

.PHONY: up
up: ## Start the full local stack (Postgres + API)
	docker compose up --build

.PHONY: down
down: ## Stop the stack and remove volumes
	docker compose down -v

.PHONY: db
db: ## Start only PostgreSQL (to run the API or tests on the host)
	docker compose up -d postgres

.PHONY: psql
psql: ## Open a psql shell against the local database
	docker compose exec postgres psql -U contacts -d contacts
