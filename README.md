# Distributed File System (DFS) MVP

A minimal distributed file system written in Go, designed for learning and experimentation. The system demonstrates core distributed storage concepts using gRPC for communication, with a modular, idiomatic Go codebase and a focus on testability.

## Concept

This DFS splits files into chunks, replicates them across multiple data servers, and tracks metadata (file-to-chunk mapping, chunk locations) in a dedicated metadata server. Clients interact with the system via a Go library, which orchestrates file creation, reading, and chunk placement transparently.

**Key features:**

- Central metadata server (file/chunk mapping, data server health)
- Multiple data servers (chunk storage, replication, heartbeating)
- Go client library (create, read, list files)
- Simple replication and heartbeating
- Modular, idiomatic Go code
- Unit and integration tests

## High-Level Architecture

```
+-------------------+            +-------------------+
|    Client (Go)    | <--GRPC--> |  Metadata Server  |
+-------------------+            +-------------------+
        |                              ^
       GRPC                            |
        |                              |
        v                              |
+-------------------+                  |
|   Data Server(s)  | ------GRPC-------|
+-------------------+
```

- **Metadata Server:**
  - Tracks files, chunk locations, and data server health
  - Handles file creation, chunk placement, and heartbeats

- **Data Servers:**
  - Store file chunks on local disk
  - Send regular heartbeats to the metadata server
  - Serve chunk read/write requests

- **Client Library:**
  - Provides `Create`, `Read`, and (placeholder) `List` methods
  - Handles chunking, placement, and communication with servers

## Getting Started

### Clone and Build

```sh
git clone https://github.com/zaibon/dfs.git
cd dfs
just build
```

### Running the System (Manual)

You can start the metadata and data servers manually, or use the provided tmux script:

```sh
# Start metadata server
cd cmd/meta
# Example: go run main.go --addr=127.0.0.1:50051

# Start data servers (in separate terminals)
cd cmd/data
# Example: go run main.go --addr=127.0.0.1:50052 --meta=127.0.0.1:50051 --data-dir=/tmp/ds1
# Repeat for ds2, ds3 with different ports and data-dirs
```

Or use the provided script:

```sh
./bin/start.sh
```

### Using the Client
See `cmd/client/main.go` for example usage. The Go client library can be imported and used in your own code:

```go
import "github.com/zaibon/dfs/client"

cli, err := client.NewDFSClient("127.0.0.1:50051")
// Use cli.Create(ctx, path, data) and cli.Read(ctx, path)
```

## Running Tests

Unit and integration tests are provided for the metadata server and the full system. To run all tests:

```sh
go test ./...
```

To run only metadata server tests:
```sh
go test ./metadata
```

Integration tests (using the `testutil` package) spin up a full system in-process.

## Running Benchmarks

Benchmarks (if implemented) can be run with:

```sh
go test -bench=. ./...
```

## License

Apache 2.0
