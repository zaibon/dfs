package testutil

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/zaibon/dfs/client"
	"github.com/zaibon/dfs/dataserver"
	"github.com/zaibon/dfs/metadata"
	"github.com/zaibon/dfs/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// SystemTestEnv holds the running servers and cleanup logic
type SystemTestEnv struct {
	MetaSrv   *metadata.MetadataServer
	MetaGRPC  *grpc.Server
	MetaLis   string
	DataSrvs  []*dataserver.DataServer
	DataGRPCs []*grpc.Server
	DataDirs  []string
}

// StartSystem starts 1 metadata server and 3 data servers, returns a client and cleanup func
func StartSystem(tb testing.TB) (*client.DFSClient, func()) {
	tb.Helper()

	// Start metadata server
	metaSrv := metadata.NewMetadataServer()
	metaGRPC := grpc.NewServer()
	proto.RegisterMetadataServiceServer(metaGRPC, metaSrv)

	metaLis, err := startListener()
	if err != nil {
		tb.Fatalf("failed to listen for metadata: %v", err)
	}
	go func() {
		if err := metaGRPC.Serve(metaLis.Listener); err != nil {
			tb.Fatalf("failed to serve metadata server: %v", err)
		}
	}()

	// Wait for metadata server to be ready
	waitForPort(metaLis.Addr)

	// Start 3 data servers
	var dataSrvs []*dataserver.DataServer
	var dataGRPCs []*grpc.Server
	var dataDirs []string
	for i := 0; i < 3; i++ {
		dir, err := os.MkdirTemp("", fmt.Sprintf("dfs-ds-%d-", i))
		if err != nil {
			cleanupDirs(dataDirs)
			metaGRPC.Stop()
			metaSrv.Close()
			tb.Fatalf("failed to create temp dir: %v", err)
		}

		addr := "127.0.0.1:0"
		lis, err := startListenerOn(addr)
		if err != nil {
			cleanupDirs(dataDirs)
			metaGRPC.Stop()
			metaSrv.Close()
			tb.Fatalf("failed to listen for dataserver: %v", err)
		}

		// dataserver.NewDataServer expects (dataDir, listenAddr, serverID, metaAddr, heartbeatInterval)
		serverID := fmt.Sprintf("ds%d", i)
		heartbeat := 5 * time.Second
		dataSrv := dataserver.NewDataServer(dir, serverID, lis.Addr, metaLis.Addr, heartbeat)
		dataGRPC := grpc.NewServer()
		proto.RegisterDataServiceServer(dataGRPC, dataSrv)
		go func() {
			if err := dataGRPC.Serve(lis.Listener); err != nil {
				tb.Fatalf("failed to serve data server: %v", err)
			}
		}()
		waitForPort(lis.Addr)

		dataSrvs = append(dataSrvs, dataSrv)
		dataGRPCs = append(dataGRPCs, dataGRPC)
		dataDirs = append(dataDirs, dir)
	}

	// Create client to the system
	c, err := client.NewDFSClient(metaLis.Addr)
	if err != nil {
		cleanupDirs(dataDirs)
		metaGRPC.Stop()
		metaSrv.Close()
		tb.Fatalf("failed to create DFS client: %v", err)
	}

	cleanup := func() {
		for _, ds := range dataGRPCs {
			ds.Stop()
		}
		for _, ds := range dataSrvs {
			ds.Close()
		}
		metaGRPC.Stop()
		metaSrv.Close()
		cleanupDirs(dataDirs)
	}

	return c, cleanup
}

// Helper types and functions

type listenerWrap struct {
	Listener net.Listener
	Addr     string
}

func startListener() (*listenerWrap, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return &listenerWrap{Listener: lis, Addr: lis.Addr().String()}, nil
}

func startListenerOn(addr string) (*listenerWrap, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &listenerWrap{Listener: lis, Addr: lis.Addr().String()}, nil
}

func waitForPort(addr string) {
	// Try to connect until the port is open or timeout
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			conn.Close()
			return
		}
		select {
		case <-ctx.Done():
			return
		default:
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func cleanupDirs(dirs []string) {
	for _, d := range dirs {
		os.RemoveAll(d)
	}
}
