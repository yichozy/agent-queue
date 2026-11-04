SHELL := /bin/bash

MODULE       := agent-queue
PROTO_DIR    := proto
GEN_DIR      := gen
BIN_DIR      := bin
TOOLS_BIN    := $(CURDIR)/.tools/bin

BUF ?= buf
GO  ?= go

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)

PROTOC_GEN_GO_VERSION      ?= v1.36.12
PROTOC_GEN_CONNECT_VERSION ?= v2.0.1

export PATH := $(TOOLS_BIN):$(PATH)

.PHONY: help tools generate build test test-race vet fmt tidy run-server run-cli smoke docker compose-up compose-down compose-logs clean

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

tools: ## Install pinned protoc plugins into .tools/bin (only if missing)
	@mkdir -p $(TOOLS_BIN)
	@if [ ! -x "$(TOOLS_BIN)/protoc-gen-go" ]; then \
		echo "installing protoc-gen-go $(PROTOC_GEN_GO_VERSION)"; \
		GOBIN=$(TOOLS_BIN) $(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION); \
	fi
	@if [ ! -x "$(TOOLS_BIN)/protoc-gen-connect-go" ]; then \
		echo "installing protoc-gen-connect-go $(PROTOC_GEN_CONNECT_VERSION)"; \
		GOBIN=$(TOOLS_BIN) $(GO) install connectrpc.com/connect/v2/cmd/protoc-gen-connect-go@$(PROTOC_GEN_CONNECT_VERSION); \
	fi

generate: tools ## Regenerate Go sources from proto definitions
	$(BUF) generate $(PROTO_DIR) --template buf.gen.yaml

build: ## Build server and CLI binaries into ./bin
	mkdir -p $(BIN_DIR)
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/agent-queue ./cmd/agent-queue
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/aq ./cmd/aq

test: ## Run all tests
	$(GO) test ./...

test-race: ## Run all tests with the race detector
	$(GO) test -race ./...

vet: ## Run go vet
	$(GO) vet ./...

fmt: ## Format all Go sources
	gofmt -w .

tidy: ## Update go.mod / go.sum
	$(GO) mod tidy

run-server: ## Run the server locally (default :9090)
	$(GO) run ./cmd/agent-queue

run-cli: ## Show CLI usage
	$(GO) run ./cmd/aq --help

smoke: build ## Run the end-to-end smoke test against real binaries
	./scripts/smoke.sh

docker: ## Build the container image
	docker build --build-arg VERSION=$(VERSION) -t agent-queue:$(VERSION) .

compose-up: ## Start agent-queue with docker compose (build + wait for healthy)
	docker compose up -d --build --wait

compose-down: ## Stop and remove the docker compose stack
	docker compose down

compose-logs: ## Follow docker compose logs
	docker compose logs -f agent-queue

clean: ## Remove build and tool artifacts
	rm -rf $(BIN_DIR)
