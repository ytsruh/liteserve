.PHONY: help test build run docker

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "%-10s %s\n", $$1, $$2}'

test: ## Run vet (all checks) and all tests with the race detector
	go test -vet=all -race ./...

build: ## Build the static binary
	CGO_ENABLED=0 go build -trimpath -o liteserve .

run: build ## Build and run the server locally
	LITESERVE_TOKEN=example-token ./liteserve serve --addr :8080 --data-path ./data.db

docker: ## Build the Docker image
	docker build -t liteserve .
