GO ?= go

.PHONY: fmt lint test test-integration tidy

fmt:
	golangci-lint fmt

lint:
	golangci-lint run

test:
	$(GO) tool gotestsum --format pkgname -- -race ./...

test-integration:
	$(GO) tool gotestsum --format testname -- -tags integration -race -timeout 300s ./...

tidy:
	$(GO) mod tidy
