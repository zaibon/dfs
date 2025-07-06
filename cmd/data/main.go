package main

import (
	"flag"
	"log"
	"net"
	"time"

	"google.golang.org/grpc"

	"github.com/zaibon/dfs/dataserver"
	"github.com/zaibon/dfs/proto"
)

type Config struct {
	StorageDir string
	ServerID   string
	Address    string
	MetaAddr   string
	Heartbeat  time.Duration
}

func parseConfig() *Config {
	storageDir := flag.String("storage", "chunks", "Directory to store chunks")
	serverID := flag.String("id", "dataserver1", "Unique ID for this data server")
	address := flag.String("address", ":50052", "Address to listen on")
	metaAddr := flag.String("meta", "localhost:50051", "Metadata server address")
	heartbeat := flag.Duration("heartbeat", 5*time.Second, "Heartbeat interval")
	flag.Parse()

	return &Config{
		StorageDir: *storageDir,
		ServerID:   *serverID,
		Address:    *address,
		MetaAddr:   *metaAddr,
		Heartbeat:  *heartbeat,
	}
}

func main() {
	cfg := parseConfig()

	lis, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	grpcServer := grpc.NewServer()

	ds := dataserver.NewDataServer(cfg.StorageDir, cfg.ServerID, cfg.Address, cfg.MetaAddr, cfg.Heartbeat)
	proto.RegisterDataServiceServer(grpcServer, ds)

	log.Printf("Data server %s listening on %s", cfg.ServerID, cfg.Address)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
