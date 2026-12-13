package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Yakshith15/GFS/internal/chunkserver/server"
	"github.com/Yakshith15/GFS/internal/chunkserver/storage"
	"github.com/Yakshith15/GFS/internal/common"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	hb := server.DefaultHeartbeatConfig()
	addr := flag.String("addr", ":7001", "address to listen on")
	dataDir := flag.String("data-dir", "/gfs", "directory holding chunk files")
	chunkSize := flag.Uint64("chunk-size", common.DefaultChunkSize, "chunk size in bytes; must match the client's")
	flag.StringVar(&hb.MasterAddr, "master", "", "master address, e.g. master:7000 (required)")
	flag.StringVar(&hb.AdvertiseAddr, "advertise-addr", "", "address the master gives clients for this chunkserver, e.g. chunkserver1:7001 (required)")
	flag.DurationVar(&hb.Interval, "heartbeat-interval", hb.Interval, "time between heartbeats to the master")
	flag.DurationVar(&hb.Timeout, "heartbeat-timeout", hb.Timeout, "timeout for each heartbeat call")
	flag.Parse()

	if err := hb.Validate(); err != nil {
		log.Fatalf("chunkserver: %v", err)
	}

	store, err := storage.New(*dataDir, *chunkSize)
	if err != nil {
		log.Fatalf("chunkserver: %v", err)
	}
	log.Printf("chunkserver: found %d chunks in %s", len(store.Handles()), *dataDir)
	srv := server.New(store)

	masterConn, err := grpc.NewClient(hb.MasterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("chunkserver: master client for %s: %v", hb.MasterAddr, err)
	}
	defer masterConn.Close()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("chunkserver: listen on %s: %v", *addr, err)
	}
	grpcServer := grpc.NewServer()
	proto.RegisterChunkServerServiceServer(grpcServer, srv)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() { serveErr <- grpcServer.Serve(lis) }()
	log.Printf("chunkserver: listening on %s, advertising %s", lis.Addr(), hb.AdvertiseAddr)

	go srv.RunHeartbeat(ctx, proto.NewMasterServiceClient(masterConn), hb)

	select {
	case <-ctx.Done():
		log.Printf("chunkserver: shutting down")
		grpcServer.GracefulStop()
	case err := <-serveErr:
		log.Printf("chunkserver: serve: %v", err)
	}
}
