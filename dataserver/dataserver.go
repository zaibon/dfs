package dataserver

import (
	"context"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zaibon/dfs/metadata/types"
	"github.com/zaibon/dfs/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type DataServer struct {
	proto.UnimplementedDataServiceServer
	storageDir string
	mu         sync.Mutex
	serverID   string
	address    string
	metaAddr   string
	metaConn   *grpc.ClientConn
	stopCh     chan struct{}
}

func NewDataServer(storageDir, serverID, address, metaAddr string, heartbeat time.Duration) *DataServer {
	metaConn, err := grpc.NewClient(metaAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to connect to metadata server: %v", err)
	}

	metaClient := proto.NewMetadataServiceClient(metaConn)

	ds := &DataServer{
		mu:         sync.Mutex{},
		storageDir: storageDir,
		serverID:   serverID,
		address:    address,
		metaAddr:   metaAddr,
		stopCh:     make(chan struct{}),
		metaConn:   metaConn,
	}

	ds.sendHeartbeat(metaClient)
	ds.StartHeartbeat(metaClient, heartbeat)

	_ = os.MkdirAll(storageDir, 0755)

	return ds
}

func (ds *DataServer) WriteChunk(ctx context.Context, req *proto.WriteChunkRequest) (*proto.WriteChunkResponse, error) {
	ds.mu.Lock()
	defer ds.mu.Unlock()

	path := filepath.Join(ds.storageDir, req.ChunkId)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}

	return &proto.WriteChunkResponse{}, os.WriteFile(path, req.Data, 0644)
}

func (ds *DataServer) ReadChunk(ctx context.Context, req *proto.ReadChunkRequest) (*proto.ReadChunkResponse, error) {
	ds.mu.Lock()
	defer ds.mu.Unlock()

	path := filepath.Join(ds.storageDir, req.ChunkId)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return &proto.ReadChunkResponse{Data: data}, nil
}

func (ds *DataServer) StartHeartbeat(metaClient proto.MetadataServiceClient, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ds.stopCh:
				return
			case <-ticker.C:
				ds.sendHeartbeat(metaClient)
			}
		}
	}()
}

func (ds *DataServer) sendHeartbeat(metaClient proto.MetadataServiceClient) {
	ds.mu.Lock()

	files, err := os.ReadDir(ds.storageDir)
	if err != nil {
		ds.mu.Unlock()
		log.Printf("failed to list chunks: %v", err)
		return
	}

	chunkIDs := make([]string, 0, len(files))
	for _, f := range files {
		if !f.IsDir() {
			chunkID, err := types.ParseChunkID(f.Name())
			if err != nil {
				panic(err) //TODO
			}
			chunkIDs = append(chunkIDs, chunkID.String())
		}
	}
	ds.mu.Unlock()

	req := &proto.HeartbeatRequest{
		ServerId: ds.serverID,
		Address:  ds.address,
		ChunkIds: chunkIDs,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err = metaClient.Heartbeat(ctx, req)
	if err != nil {
		log.Printf("heartbeat error: %v", err)
	}

	slog.Debug("Heartbeat sent", "meta-address", ds.metaAddr)
}

func (ds *DataServer) Close() error {
	close(ds.stopCh)
	if ds.metaConn != nil {
		if err := ds.metaConn.Close(); err != nil {
			log.Printf("failed to close metadata connection: %v", err)
		}
	}
	return nil
}
