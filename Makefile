.PHONY: help build test race bench run-dispatcher run-gateway run-demo docker-build

BIN_DIR := bin

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-18s\033[0m %s\n", $$1, $$2}'

build: ## Build static production binaries
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(BIN_DIR)/webhook-dispatcher ./cmd/webhook-dispatcher
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(BIN_DIR)/gateway-proxy ./cmd/gateway-proxy
	@ls -lh $(BIN_DIR)

test: ## Run all unit and integration tests
	go test -v ./...

race: ## Run all tests with Go race detector
	go test -race -count=1 ./...

bench: ## Run Go micro-benchmarks with memory allocations
	go test -bench=. -benchmem -run='^$$' ./...

run-dispatcher: ## Run Webhook & Job Dispatcher on :8081
	go run ./cmd/webhook-dispatcher

run-gateway: ## Run API Gateway & Reverse Proxy on :8080
	go run ./cmd/gateway-proxy

run-demo: ## Run full local demo (upstream + webhook receiver + gateway + dispatcher)
	go run ./cmd/demo-stack

docker-build: ## Build ~15MB multi-stage Docker images
	docker build --build-arg SERVICE=webhook-dispatcher -t go-edge-infra/webhook-dispatcher:latest .
	docker build --build-arg SERVICE=gateway-proxy -t go-edge-infra/gateway-proxy:latest .
