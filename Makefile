GO ?= /home/sun/.local/go/bin/go
BIN_DIR := bin

.PHONY: all build test test-unit test-e2e bench clean tidy

all: build

tidy:
	$(GO) mod tidy

build:
	mkdir -p $(BIN_DIR)
	$(GO) build -o $(BIN_DIR)/smartgit-l2-sync ./cmd/smartgit-l2-sync
	$(GO) build -o $(BIN_DIR)/smartgit-l2-edge ./cmd/smartgit-l2-edge
	$(GO) build -o $(BIN_DIR)/smartgit-l1 ./cmd/smartgit-l1
	$(GO) build -o $(BIN_DIR)/smartgit-bench ./cmd/smartgit-bench

test:
	$(GO) test -v -race ./...

test-unit:
	$(GO) test -v -race ./internal/...

test-e2e:
	$(GO) test -v -race -tags=e2e ./tests/e2e/...

clean:
	rm -rf $(BIN_DIR) .smartgit-data coverage.out
