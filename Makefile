unexport GOROOT
SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
GO ?= go
NPM ?= npm
.DEFAULT_GOAL := help

GOFMT := $(shell $(GO) env GOROOT)/bin/gofmt

# Tools are pinned here and built into TOOLS_BIN on first use; nothing is
# installed system-wide. The version is part of the file name, so changing a
# pin rebuilds the tool. Point TOOLS_BIN at a shared directory to reuse the
# builds across checkouts.
TOOLS_BIN ?= $(CURDIR)/.cache/tools
GOLANGCI_LINT_VERSION := v2.16.0
GOVULNCHECK_VERSION := v1.11.0
GITLEAKS_VERSION := v8.30.0
GOLANGCI_LINT := $(TOOLS_BIN)/golangci-lint-$(GOLANGCI_LINT_VERSION)
GOVULNCHECK := $(TOOLS_BIN)/govulncheck-$(GOVULNCHECK_VERSION)
GITLEAKS := $(TOOLS_BIN)/gitleaks-$(GITLEAKS_VERSION)

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT ?= $(shell git rev-parse --short=12 HEAD 2>/dev/null || echo unknown)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X github.com/paulgs9988/ccip-sentinel/internal/buildinfo.version=$(VERSION) -X github.com/paulgs9988/ccip-sentinel/internal/buildinfo.commit=$(COMMIT) -X github.com/paulgs9988/ccip-sentinel/internal/buildinfo.date=$(BUILD_DATE)

REPO_FILES := $(shell git ls-files -co --exclude-standard | while IFS= read -r file; do test -f "$$file" && printf '%s\n' "$$file"; done)
GO_FILES := $(filter %.go,$(REPO_FILES))
DATABASE_URL ?= postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable
SENTINEL_TEST_DATABASE_URL ?= postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable
export SENTINEL_TEST_DATABASE_URL
export SENTINEL_TEST_REQUIRE_DB := 1

.PHONY: help build fmt fmt-check vet lint test verify web-install web-verify verify-all security migrate test-db-up test-db-down docker-build up down clean

help: ## List available targets.
	@awk 'BEGIN {FS = ":.*## "; printf "Usage: make <target>\n\nTargets:\n"} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-16s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build bin/sentinel with reproducible paths and build identity.
	@mkdir -p bin
	$(GO) build -trimpath -ldflags '$(LDFLAGS)' -o bin/sentinel ./cmd/sentinel

fmt: ## Format tracked and unignored Go files.
	@if test -n "$(strip $(GO_FILES))"; then $(GOFMT) -w $(GO_FILES); fi

fmt-check: ## Verify formatting without changing files.
	@unformatted="$$($(GOFMT) -l $(GO_FILES))"; test -z "$$unformatted" || { printf 'not formatted:\n%s\n' "$$unformatted"; exit 1; }

vet: ## Run the Go static analyzer.
	$(GO) vet ./...

lint: $(GOLANGCI_LINT) ## Run the pinned golangci-lint v2 suite.
	GOLANGCI_LINT_CACHE=$(CURDIR)/.cache/golangci-lint $(GOLANGCI_LINT) run ./...

test: ## Run all tests once with race detection and shuffled order.
	$(GO) test -race -count=1 -shuffle=on ./...

verify: fmt-check vet lint build test ## Run the Go acceptance gate.

web-install: ## Install the dashboard's locked dependencies.
	cd web && $(NPM) ci --no-audit --no-fund

web-verify: web-install ## Run the dashboard gate: generated API types, lint, types, tests, build, bundle URLs.
	cd web && $(NPM) run verify

verify-all: verify web-verify ## Run both gates.

security: $(GOVULNCHECK) $(GITLEAKS) ## Check Go vulnerabilities and secrets in the tree and history.
	$(GOVULNCHECK) ./...
	$(GITLEAKS) dir --no-banner --redact --config .gitleaks.toml .
	$(GITLEAKS) git --no-banner --redact --config .gitleaks.toml .

migrate: build ## Apply pending migrations using DATABASE_URL.
	DATABASE_URL='$(DATABASE_URL)' bin/sentinel migrate up

test-db-up: ## Start the isolated PostgreSQL 17 test database when absent.
	@if docker container inspect sentinel-test-pg >/dev/null 2>&1; then \
		test "$$(docker inspect -f '{{.State.Running}}' sentinel-test-pg)" = true || docker start sentinel-test-pg >/dev/null; \
	else \
		docker run -d --name sentinel-test-pg --tmpfs /var/lib/postgresql/data -p 127.0.0.1:55432:5432 \
			-e POSTGRES_USER=sentinel -e POSTGRES_PASSWORD=sentinel -e POSTGRES_DB=sentinel \
			postgres:17-alpine -c fsync=off -c max_connections=500 >/dev/null; \
	fi

test-db-down: ## Remove the isolated PostgreSQL test database.
	@docker rm -f sentinel-test-pg >/dev/null 2>&1 || true

docker-build: ## Build the production container image.
	docker build --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) --build-arg BUILD_DATE=$(BUILD_DATE) -t ccip-sentinel:local .

up: ## Start the local observability stack.
	docker compose -f deploy/compose.yaml up -d

down: ## Stop the local observability stack.
	docker compose -f deploy/compose.yaml down

clean: ## Remove local build and tool outputs.
	rm -rf -- bin .cache

# go install names the binary after the package, so build into a scratch
# directory and move the result to its versioned name.
define install-tool
	@mkdir -p $(TOOLS_BIN)/.build
	GOBIN=$(TOOLS_BIN)/.build $(GO) install $(1)
	mv $(TOOLS_BIN)/.build/$(2) $@
endef

$(GOLANGCI_LINT):
	$(call install-tool,github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION),golangci-lint)

$(GOVULNCHECK):
	$(call install-tool,golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION),govulncheck)

$(GITLEAKS):
	$(call install-tool,github.com/zricethezav/gitleaks/v8@$(GITLEAKS_VERSION),gitleaks)
