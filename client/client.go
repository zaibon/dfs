package client

import (
	"context"
	"fmt"
	"runtime"
	"time"

	"github.com/zaibon/dfs/client/connpool"
	"github.com/zaibon/dfs/proto"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// DFSClient represents a client for the distributed filesystem
type DFSClient struct {
	metaConn    *grpc.ClientConn
	metaService proto.MetadataServiceClient
	pool        *connpool.Pool
}

// NewDFSClient creates a new DFS client with a connection pool
func NewDFSClient(metaAddr string) (*DFSClient, error) {
	conn, err := grpc.NewClient(metaAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	pool := connpool.NewPool(2 * time.Minute) // expiry configurable as needed
	return &DFSClient{
		metaConn:    conn,
		metaService: proto.NewMetadataServiceClient(conn),
		pool:        pool,
	}, nil
}

func (c *DFSClient) Close() {
	if c.metaConn != nil {
		c.metaConn.Close()
	}
	if c.pool != nil {
		c.pool.Close()
	}
}

// Create creates a file in the DFS with the given path and data
func (c *DFSClient) Create(ctx context.Context, path string, data []byte) error {
	req := &proto.CreateFileRequest{
		Filename: path,
		Size:     uint64(len(data)),
	}
	resp, err := c.metaService.CreateFile(ctx, req)
	if err != nil {
		return fmt.Errorf("CreateFile: %w", err)
	}

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(runtime.NumCPU() * 4)

	// Write each chunk to the data servers
	chunkSize := resp.ChunkSize
	for i, chunk := range resp.Chunks {

		if len(chunk.Loc.ServerAddresses) == 0 {
			return fmt.Errorf("no data server for chunk %d", i)
		}

		start := uint64(i) * chunkSize
		end := start + chunkSize
		if end > uint64(len(data)) {
			end = uint64(len(data))
		}
		chunkData := data[start:end]

		for _, addr := range chunk.Loc.ServerAddresses {
			g.Go(func() error {
				return c.writeChunk(gCtx, addr, chunk.Id, chunkData)
			})
		}
	}

	if err := g.Wait(); err != nil {
		return fmt.Errorf("failed to write chunks: %w", err)
	}

	// Finish write
	_, err = c.metaService.FinishWrite(ctx, &proto.FinishWriteRequest{Filename: path})
	if err != nil {
		return fmt.Errorf("FinishWrite: %w", err)
	}
	return nil
}

// Read reads a file from the DFS and returns its data
func (c *DFSClient) Read(ctx context.Context, path string) ([]byte, error) {
	resp, err := c.metaService.GetFile(ctx, &proto.GetFileRequest{Filename: path})
	if err != nil {
		return nil, fmt.Errorf("GetFile: %w", err)
	}

	// Read all chunks and assemble
	chunks := make([][]byte, len(resp.Chunks))
	for i, chunk := range resp.Chunks {
		if len(chunk.Loc.ServerAddresses) == 0 {
			return nil, fmt.Errorf("no data server for chunk %d", i)
		}

		var lastErr error
		for _, addr := range chunk.Loc.ServerAddresses {
			data, err := c.readChunk(ctx, addr, chunk.Id)
			if err == nil {
				chunks[i] = data
				break
			}
			lastErr = err
		}
		if chunks[i] == nil {
			return nil, fmt.Errorf("failed to read chunk %d from all servers: %v", i, lastErr)
		}
	}
	// Concatenate all chunks
	return joinChunks(chunks), nil
}

// writeChunk writes a chunk using the connection pool
func (c *DFSClient) writeChunk(ctx context.Context, addr, chunkID string, data []byte) error {
	conn, err := c.pool.Get(addr, dial)
	if err != nil {
		return err
	}
	client := proto.NewDataServiceClient(conn)

	var cancel context.CancelFunc
	if _, ok := ctx.Deadline(); !ok {
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}

	_, err = client.WriteChunk(ctx, &proto.WriteChunkRequest{
		ChunkId: chunkID,
		Data:    data,
	})

	return err
}

// readChunk reads a chunk using the connection pool
func (c *DFSClient) readChunk(ctx context.Context, addr, chunkID string) ([]byte, error) {
	conn, err := c.pool.Get(addr, dial)
	if err != nil {
		return nil, err
	}
	client := proto.NewDataServiceClient(conn)

	var cancel context.CancelFunc
	if _, ok := ctx.Deadline(); !ok {
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}

	resp, err := client.ReadChunk(ctx, &proto.ReadChunkRequest{ChunkId: chunkID})
	if err != nil {
		return nil, err
	}

	return resp.Data, nil
}

// dial creates a new gRPC client connection to the given address
func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

// Helper to join chunks
func joinChunks(chunks [][]byte) []byte {
	total := 0
	for _, c := range chunks {
		total += len(c)
	}
	out := make([]byte, 0, total)
	for _, c := range chunks {
		out = append(out, c...)
	}
	return out
}
