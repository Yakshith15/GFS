package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Yakshith15/GFS/internal/master/chunkclient"
	"github.com/Yakshith15/GFS/internal/master/metadata"
	"github.com/Yakshith15/GFS/internal/master/server"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc"
)

func main() {
	cfg := metadata.DefaultConfig()
	addr := flag.String("addr", ":7000", "address to listen on")
	flag.IntVar(&cfg.ReplicationFactor, "replication", cfg.ReplicationFactor, "replicas per chunk")
	flag.Uint64Var(&cfg.MaxChunksPerFile, "max-chunks", cfg.MaxChunksPerFile, "maximum chunks per file")
	flag.DurationVar(&cfg.HeartbeatInterval, "heartbeat-interval", cfg.HeartbeatInterval, "expected time between chunkserver heartbeats")
	flag.IntVar(&cfg.MissedHeartbeatLimit, "missed-heartbeats", cfg.MissedHeartbeatLimit, "missed heartbeats before a chunkserver is marked dead")
	flag.DurationVar(&cfg.CreateChunkTimeout, "create-timeout", cfg.CreateChunkTimeout, "timeout for each create-chunk call to a chunkserver")
	flag.DurationVar(&cfg.StartupGracePeriod, "startup-grace", cfg.StartupGracePeriod, "time after startup before new chunks are created, so chunkservers can report existing handles")
	flag.Parse()

	chunkClient := chunkclient.New()
	defer chunkClient.Close()

	store, err := metadata.NewMetadataStore(cfg, chunkClient)
	if err != nil {
		log.Fatalf("master: %v", err)
	}
	srv := server.New(store)

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("master: listen on %s: %v", *addr, err)
	}
	grpcServer := grpc.NewServer()
	proto.RegisterMasterServiceServer(grpcServer, srv)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go srv.RunDeadServerChecker(ctx)

	serveErr := make(chan error, 1)
	go func() { serveErr <- grpcServer.Serve(lis) }()
	log.Printf("master: listening on %s", lis.Addr())

	select {
	case <-ctx.Done():
		log.Printf("master: shutting down")
		grpcServer.GracefulStop()
	case err := <-serveErr:
		log.Printf("master: serve: %v", err)
	}
}
