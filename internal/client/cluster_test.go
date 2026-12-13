package client

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	csserver "github.com/Yakshith15/GFS/internal/chunkserver/server"
	"github.com/Yakshith15/GFS/internal/chunkserver/storage"
	"github.com/Yakshith15/GFS/internal/common"
	"github.com/Yakshith15/GFS/internal/master/metadata"
	masterserver "github.com/Yakshith15/GFS/internal/master/server"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

const testChunkSize = common.MaxPieceSize + common.MaxPieceSize/2

var chunkServerAddrs = []string{"cs1", "cs2", "cs3"}

type directChunkServers map[string]*storage.Store

func (d directChunkServers) CreateChunk(ctx context.Context, addr string, handle uint64) error {
	s, ok := d[addr]
	if !ok {
		return fmt.Errorf("unknown chunkserver %s", addr)
	}
	return s.CreateChunk(handle)
}

type testCluster struct {
	listeners    map[string]*bufconn.Listener
	chunkServers map[string]*grpc.Server
	stores       directChunkServers
	lookups      atomic.Int64
}

func newTestCluster(t *testing.T, mutate func(*metadata.Config)) *testCluster {
	t.Helper()
	tc := &testCluster{
		listeners:    make(map[string]*bufconn.Listener),
		chunkServers: make(map[string]*grpc.Server),
		stores:       make(directChunkServers),
	}

	for _, addr := range chunkServerAddrs {
		store, err := storage.New(t.TempDir(), testChunkSize)
		if err != nil {
			t.Fatalf("storage.New: %v", err)
		}
		tc.stores[addr] = store
		srv := grpc.NewServer()
		proto.RegisterChunkServerServiceServer(srv, csserver.New(store))
		tc.serve(t, addr, srv)
		tc.chunkServers[addr] = srv
	}

	cfg := metadata.DefaultConfig()
	cfg.StartupGracePeriod = 0
	if mutate != nil {
		mutate(&cfg)
	}
	meta, err := metadata.NewMetadataStore(cfg, tc.stores)
	if err != nil {
		t.Fatalf("NewMetadataStore: %v", err)
	}
	for _, addr := range chunkServerAddrs {
		if err := meta.Heartbeat(t.Context(), addr, nil); err != nil {
			t.Fatalf("Heartbeat(%s): %v", addr, err)
		}
	}
	master := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod == proto.MasterService_GetChunkAddresses_FullMethodName {
			tc.lookups.Add(1)
		}
		return handler(ctx, req)
	}))
	proto.RegisterMasterServiceServer(master, masterserver.New(meta))
	tc.serve(t, "master", master)
	return tc
}

func (tc *testCluster) serve(t *testing.T, addr string, srv *grpc.Server) {
	lis := bufconn.Listen(4 << 20)
	tc.listeners[addr] = lis
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
}

func (tc *testCluster) dial(ctx context.Context, addr string) (net.Conn, error) {
	lis, ok := tc.listeners[addr]
	if !ok {
		return nil, fmt.Errorf("no server at %s", addr)
	}
	return lis.DialContext(ctx)
}

func (tc *testCluster) newClient(t *testing.T, mutate func(*Config)) *Client {
	t.Helper()
	cfg := DefaultConfig("master")
	cfg.ChunkSize = testChunkSize
	cfg.InitialBackoff = time.Millisecond
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := newClient(cfg, grpc.WithContextDialer(tc.dial))
	if err != nil {
		t.Fatalf("newClient: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}
