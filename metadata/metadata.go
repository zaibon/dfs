package metadata

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/zaibon/dfs/proto"
)

const (
	defaultChunkSize         = 2 * 1024 * 1024  // 2MB
	defaultHeartbeatInterval = 10 * time.Second // 10 seconds
)

// MetadataServer implements proto.MetadataServiceServer
type MetadataServer struct {
	proto.UnimplementedMetadataServiceServer
	mu                sync.Mutex
	files             map[string][]string        // filename -> ordered chunk IDs (committed)
	filesInProgress   map[string][]string        // filename -> ordered chunk IDs (in-progress)
	chunks            map[string][]string        // chunkID -> data server addresses
	dataServers       map[string]*dataServerInfo // serverID -> info
	chunkSize         int64
	heartbeatInterval time.Duration
	stopCh            chan struct{}
}

type dataServerInfo struct {
	addr             string
	chunkIDs         []string
	missedHeartbeats int
}

// Option is a function that configures MetadataServer
type Option func(*MetadataServer)

// WithChunkSize sets the chunk size for the MetadataServer
func WithChunkSize(size int64) Option {
	return func(ms *MetadataServer) {
		if size > 0 {
			ms.chunkSize = size
		}
	}
}

// WithHeartbeatInterval sets the heartbeat interval for the MetadataServer
func WithHeartbeatInterval(interval time.Duration) Option {
	return func(ms *MetadataServer) {
		if interval > 0 {
			ms.heartbeatInterval = interval
		}
	}
}

// NewMetadataServer creates a MetadataServer with options
func NewMetadataServer(opts ...Option) *MetadataServer {
	ms := &MetadataServer{
		mu:                sync.Mutex{},
		files:             make(map[string][]string),
		filesInProgress:   make(map[string][]string),
		chunks:            make(map[string][]string),
		dataServers:       make(map[string]*dataServerInfo),
		chunkSize:         defaultChunkSize,
		heartbeatInterval: defaultHeartbeatInterval,
		stopCh:            make(chan struct{}),
	}

	for _, opt := range opts {
		opt(ms)
	}

	go ms.monitorHeartbeats()

	return ms
}

// Close stops the monitorHeartbeats goroutine
func (ms *MetadataServer) Close() error {
	close(ms.stopCh)
	return nil
}

func (ms *MetadataServer) CreateFile(ctx context.Context, req *proto.CreateFileRequest) (*proto.CreateFileResponse, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	// a client is already writing to this file
	if _, inProgress := ms.filesInProgress[req.Filename]; inProgress {
		return nil, status.Errorf(codes.AlreadyExists, "file creation in progress")
	}

	chunkSize := ms.chunkSize
	nChunks := int((req.Size + chunkSize - 1) / chunkSize)
	chunkIDs := make([]string, nChunks)

	resp := &proto.CreateFileResponse{Chunks: make(map[string]*proto.ChunkLocations), ChunkSize: chunkSize}

	for i := 0; i < nChunks; i++ {
		chunkID := fmt.Sprintf("%s_chunk_%d", req.Filename, i)
		chunkIDs[i] = chunkID
		servers := ms.pickDataServers(3)
		ms.chunks[chunkID] = servers
		resp.Chunks[chunkID] = &proto.ChunkLocations{ServerAddresses: servers}
	}
	ms.filesInProgress[req.Filename] = chunkIDs

	return resp, nil
}

func (ms *MetadataServer) GetFile(ctx context.Context, req *proto.GetFileRequest) (*proto.GetFileResponse, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	chunkIDs, ok := ms.files[req.Filename]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "file not found")
	}

	resp := &proto.GetFileResponse{Chunks: make(map[string]*proto.ChunkLocations)}
	for _, chunkID := range chunkIDs {
		servers := ms.chunks[chunkID]
		resp.Chunks[chunkID] = &proto.ChunkLocations{ServerAddresses: servers}
	}

	return resp, nil
}

func (ms *MetadataServer) FinishWrite(ctx context.Context, req *proto.FinishWriteRequest) (*proto.FinishWriteResponse, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	chunkIDs, ok := ms.filesInProgress[req.Filename]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "file not in progress")
	}

	ms.files[req.Filename] = chunkIDs
	delete(ms.filesInProgress, req.Filename)

	return &proto.FinishWriteResponse{}, nil
}

// Heartbeat updates the list of chunks stored on a data server and resets missed count
func (ms *MetadataServer) Heartbeat(ctx context.Context, req *proto.HeartbeatRequest) (*proto.HeartbeatResponse, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	info, exists := ms.dataServers[req.ServerId]
	if !exists {
		info = &dataServerInfo{
			addr:             req.Address,
			chunkIDs:         req.ChunkIds,
			missedHeartbeats: 0,
		}
		ms.dataServers[req.ServerId] = info
		slog.Info("New data server registered",
			"server_id", req.ServerId, "address", req.Address)

	}
	info.chunkIDs = req.ChunkIds
	info.missedHeartbeats = 0

	return &proto.HeartbeatResponse{}, nil
}

// monitorHeartbeats runs in the background and removes data servers after 3 missed heartbeats
func (ms *MetadataServer) monitorHeartbeats() {
	ticker := time.NewTicker(ms.heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ms.stopCh:
			return
		case <-ticker.C:
			ms.mu.Lock()
			for id, info := range ms.dataServers {
				info.missedHeartbeats++
				if info.missedHeartbeats > 3 {
					slog.Warn("Data server removed due to missed heartbeats",
						"server_id", id)
					delete(ms.dataServers, id)
				}
			}
			ms.mu.Unlock()
		}
	}
}

func (ms *MetadataServer) pickDataServers(n int) []string {
	// Collect healthy data server addresses
	addrs := make([]string, 0, len(ms.dataServers))
	for _, info := range ms.dataServers {
		addrs = append(addrs, info.addr)
	}
	if len(addrs) == 0 {
		return nil
	}
	// Shuffle for random selection
	rand.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
	if n > len(addrs) {
		n = len(addrs)
	}
	return addrs[:n]
}
