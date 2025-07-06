package client

import (
	"context"
	"fmt"
	"time"

	"github.com/zaibon/dfs/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type DFSClient struct {
	metaConn proto.MetadataServiceClient
}

func NewDFSClient(metaAddr string) (*DFSClient, error) {
	conn, err := grpc.NewClient(metaAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}

	return &DFSClient{
		metaConn: proto.NewMetadataServiceClient(conn),
	}, nil
}

// Create creates a file in the DFS with the given path and data
func (c *DFSClient) Create(ctx context.Context, path string, data []byte) error {
	req := &proto.CreateFileRequest{
		Filename: path,
		Size:     int64(len(data)),
	}
	resp, err := c.metaConn.CreateFile(ctx, req)
	if err != nil {
		return fmt.Errorf("CreateFile: %w", err)
	}

	// Write each chunk to the data servers
	chunkSize := resp.ChunkSize
	for chunkID, loc := range resp.Chunks {
		start := int64(0)
		fmt.Sscanf(chunkID, path+"_chunk_%d", &start)
		start = start * chunkSize
		end := start + chunkSize
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		chunkData := data[start:end]
		// Write to the first data server in the list
		if len(loc.ServerAddresses) == 0 {
			return fmt.Errorf("no data server for chunk %s", chunkID)
		}
		addr := loc.ServerAddresses[0]
		if err := writeChunk(ctx, addr, chunkID, chunkData); err != nil {
			return fmt.Errorf("writeChunk: %w", err)
		}
	}

	// Finish write
	_, err = c.metaConn.FinishWrite(ctx, &proto.FinishWriteRequest{Filename: path})
	if err != nil {
		return fmt.Errorf("FinishWrite: %w", err)
	}
	return nil
}

// Read reads a file from the DFS and returns its data
func (c *DFSClient) Read(ctx context.Context, path string) ([]byte, error) {
	resp, err := c.metaConn.GetFile(ctx, &proto.GetFileRequest{Filename: path})
	if err != nil {
		return nil, fmt.Errorf("GetFile: %w", err)
	}

	// Read all chunks and assemble
	chunks := make([][]byte, len(resp.Chunks))
	for chunkID, loc := range resp.Chunks {
		if len(loc.ServerAddresses) == 0 {
			return nil, fmt.Errorf("no data server for chunk %s", chunkID)
		}
		addr := loc.ServerAddresses[0]
		data, err := readChunk(ctx, addr, chunkID)
		if err != nil {
			return nil, fmt.Errorf("readChunk: %w", err)
		}
		var idx int
		fmt.Sscanf(chunkID, path+"_chunk_%d", &idx)
		if idx < 0 || idx >= len(chunks) {
			return nil, fmt.Errorf("invalid chunk index %d", idx)
		}
		chunks[idx] = data
	}
	// Concatenate all chunks
	return joinChunks(chunks), nil
}

// Helper to write a chunk to a data server
func writeChunk(ctx context.Context, addr, chunkID string, data []byte) error {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := proto.NewDataServiceClient(conn)
	// Use a child context with timeout if not already set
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

// Helper to read a chunk from a data server
func readChunk(ctx context.Context, addr, chunkID string) ([]byte, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	client := proto.NewDataServiceClient(conn)
	// Use a child context with timeout if not already set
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
