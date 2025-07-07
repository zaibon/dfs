package metadata

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/zaibon/dfs/metadata/chunkmanager"
	"github.com/zaibon/dfs/metadata/namespace"
	"github.com/zaibon/dfs/metadata/types"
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
	ns                *namespace.Tree
	chunkMgr          *chunkmanager.Manager
	dataServers       map[chunkmanager.ServerID]*dataServerInfo // serverID -> info
	chunkSize         uint64
	heartbeatInterval time.Duration
	stopCh            chan struct{}
}

type dataServerInfo struct {
	serverID chunkmanager.ServerID
	addr     string
	// chunkIDs         []string
	missedHeartbeats int
}

// Option is a function that configures MetadataServer
type Option func(*MetadataServer)

// WithChunkSize sets the chunk size for the MetadataServer
func WithChunkSize(size uint64) Option {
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
		ns:                namespace.NewTree(),
		chunkMgr:          chunkmanager.NewManager(),
		dataServers:       make(map[chunkmanager.ServerID]*dataServerInfo),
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

	// Check if file already exists
	inode, err := ms.ns.CreateFile(req.Filename)
	if err != nil {
		// FIXME: check what error can be returned here
		return nil, status.Errorf(codes.AlreadyExists, "file already exists or parent not a directory: %v", err)
	}

	chunkSize := ms.chunkSize
	nChunks := int((req.Size + chunkSize - 1) / chunkSize)
	chunkIDs := make([]types.ChunkID, 0, nChunks)

	resp := &proto.CreateFileResponse{
		ChunkSize: chunkSize,
		Chunks:    []*proto.Chunk{},
	}

	for range nChunks {
		chunkID := types.NewChunkID()
		chunkIDs = append(chunkIDs, chunkID)

		dataServers := ms.pickDataServers(3)

		addrs := make([]string, 0, len(dataServers))
		for _, s := range dataServers {
			ms.chunkMgr.RegisterChunks(s.serverID, []types.ChunkID{chunkID})
			addrs = append(addrs, s.addr)
		}

		resp.Chunks = append(resp.Chunks, &proto.Chunk{
			Id: chunkID.String(),
			Loc: &proto.ChunkLocations{
				ServerAddresses: addrs,
			},
		})
	}

	// Store chunkIDs in the namespace tree
	if inode != nil {
		// TODO: having access to the inode here is a bit awkward, but we need to store chunk IDs
		// we might want to abstract that with a method instead of a pointer, let's see
		inode.Chunks = append(inode.Chunks, chunkIDs...)
	}

	return resp, nil
}

func (ms *MetadataServer) GetFile(ctx context.Context, req *proto.GetFileRequest) (*proto.GetFileResponse, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	chunks, err := ms.ns.GetFileChunks(req.Filename)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "file not found: %v", err)
	}
	if len(chunks) == 0 {
		return nil, status.Errorf(codes.NotFound, "file not found or no chunks available")
	}

	resp := &proto.GetFileResponse{
		Chunks: []*proto.Chunk{},
	}
	for _, chunkID := range chunks {
		serverIDs, err := ms.chunkMgr.GetLocations(chunkID)
		if err != nil {
			continue
		}

		addrs := make([]string, 0, len(serverIDs))
		for _, id := range serverIDs {
			info, exists := ms.dataServers[id]
			if !exists {
				continue // Skip if server not found
			}
			addrs = append(addrs, info.addr)
		}
		resp.Chunks = append(resp.Chunks, &proto.Chunk{
			Id: chunkID.String(),
			Loc: &proto.ChunkLocations{
				ServerAddresses: addrs,
			},
		})
	}

	return resp, nil
}

func (ms *MetadataServer) FinishWrite(ctx context.Context, req *proto.FinishWriteRequest) (*proto.FinishWriteResponse, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	if err := ms.ns.FinalizeWrite(req.Filename); err != nil {
		return nil, status.Errorf(codes.NotFound, "file not in progress: %v", err)
	}

	return &proto.FinishWriteResponse{}, nil
}

// Heartbeat updates the list of chunks stored on a data server and resets missed count
func (ms *MetadataServer) Heartbeat(ctx context.Context, req *proto.HeartbeatRequest) (*proto.HeartbeatResponse, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	serverID := chunkmanager.ServerID(req.ServerId)

	info, exists := ms.dataServers[serverID]
	if !exists {
		info = &dataServerInfo{
			serverID:         chunkmanager.ServerID(req.ServerId),
			addr:             req.Address,
			missedHeartbeats: 0,
		}
		ms.dataServers[serverID] = info

		// // Register all chunks for this server
		// ms.chunkMgr.RegisterChunks(serverID, req.ChunkIds)

		slog.Info("New data server registered",
			"server_id", serverID, "address", req.Address)
	}

	// reset missed heartbeats
	info.missedHeartbeats = 0

	return &proto.HeartbeatResponse{}, nil
}

func (ms *MetadataServer) DeleteFile(ctx context.Context, req *proto.DeleteFileRequest) (*proto.DeleteFileResponse, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	if err := ms.ns.DeleteFile(req.Filename); err != nil {
		return nil, status.Errorf(codes.NotFound, "file not found: %v", err)
	}

	// Remove all chunks from chunk manager
	chunks, err := ms.ns.GetFileChunks(req.Filename)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "file not found: %v", err)
	}

	ms.chunkMgr.UnregisterChunks(chunks)

	return &proto.DeleteFileResponse{}, nil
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

func (ms *MetadataServer) pickDataServers(n int) []dataServerInfo {
	// Collect healthy data server addresses
	infos := make([]dataServerInfo, 0, len(ms.dataServers))
	for _, info := range ms.dataServers {
		infos = append(infos, *info)
	}
	if len(infos) == 0 {
		return nil
	}

	// Shuffle for random selection
	rand.Shuffle(len(infos), func(i, j int) { infos[i], infos[j] = infos[j], infos[i] })
	if n > len(infos) {
		n = len(infos)
	}

	return infos[:n]
}
