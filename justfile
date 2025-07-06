# Justfile for DFS project

set shell := ["sh", "-cu"]

BIN_DIR := "bin"

# Lint the codebase
lint:
	go vet ./...
	golangci-lint run ./...

test:
	go test ./...

generate:
    go generate ./...

# Build metadata server
build-meta: generate
	mkdir -p {{BIN_DIR}}
	go build -o {{BIN_DIR}}/metadata-server ./cmd/meta

# Build data server
build-data: generate
	mkdir -p {{BIN_DIR}}
	go build -o {{BIN_DIR}}/data-server ./cmd/data

# Build all binaries
build: build-meta build-data

start:
    pkill tmux || true
    {{BIN_DIR}}/start.sh