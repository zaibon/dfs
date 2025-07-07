package main

import (
	"flag"
	"log"
	"net"
	"time"

	"github.com/zaibon/dfs/metadata"
	"github.com/zaibon/dfs/proto"
	"google.golang.org/grpc"
)

type Config struct {
	Address   string
	ChunkSize uint64
	Heartbeat int
}

func parseConfig() *Config {
	address := flag.String("address", ":50051", "Address to listen on")
	chunkSize := flag.Uint64("chunk-size", 64*1024*1024, "Chunk size in bytes")
	heartbeat := flag.Int("heartbeat", 10, "Heartbeat interval in seconds")
	flag.Parse()

	return &Config{
		Address:   *address,
		ChunkSize: *chunkSize,
		Heartbeat: *heartbeat,
	}
}

func main() {
	cfg := parseConfig()

	lis, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	s := grpc.NewServer()
	srv := metadata.NewMetadataServer(
		metadata.WithChunkSize(cfg.ChunkSize),
		metadata.WithHeartbeatInterval(time.Duration(cfg.Heartbeat)*time.Second),
	)

	proto.RegisterMetadataServiceServer(s, srv)

	log.Printf("Metadata server listening on %s", cfg.Address)
	if err := s.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
