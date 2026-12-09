package server

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"

	"github.com/Yakshith15/GFS/internal/master/metadata"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type okChunkServers struct{}

func (okChunkServers) CreateChunk(ctx context.Context, addr string, handle uint64) error {
	return nil
}

func newTestClient(t *testing.T) proto.MasterServiceClient {
	t.Helper()
	cfg := metadata.DefaultConfig()
	cfg.StartupGracePeriod = 0
	store, err := metadata.NewMetadataStore(cfg, okChunkServers{})
	if err != nil {
		t.Fatalf("NewMetadataStore: %v", err)
	}

	lis := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	proto.RegisterMasterServiceServer(grpcServer, New(store))
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return proto.NewMasterServiceClient(conn)
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %v (err %v), want %v", got, err, want)
	}
}

func heartbeat(t *testing.T, c proto.MasterServiceClient, addrs ...string) {
	t.Helper()
	for _, addr := range addrs {
		if _, err := c.HeartBeat(context.Background(), &proto.HeartBeatRequest{ChunkServerAddress: addr}); err != nil {
			t.Fatalf("HeartBeat(%q): %v", addr, err)
		}
	}
}

func TestCreateFileCodes(t *testing.T) {
	c := newTestClient(t)
	ctx := context.Background()

	if _, err := c.CreateFile(ctx, &proto.CreateFileRequest{FilePath: "/a"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	_, err := c.CreateFile(ctx, &proto.CreateFileRequest{FilePath: "/a"})
	wantCode(t, err, codes.AlreadyExists)
	_, err = c.CreateFile(ctx, &proto.CreateFileRequest{FilePath: "a"})
	wantCode(t, err, codes.InvalidArgument)
}

func TestGetFiles(t *testing.T) {
	c := newTestClient(t)
	ctx := context.Background()
	for _, p := range []string{"/b", "/a"} {
		if _, err := c.CreateFile(ctx, &proto.CreateFileRequest{FilePath: p}); err != nil {
			t.Fatalf("create %s: %v", p, err)
		}
	}

	resp, err := c.GetFiles(ctx, &proto.GetFilesRequest{})
	if err != nil {
		t.Fatalf("GetFiles: %v", err)
	}
	if want := []string{"/a", "/b"}; !slices.Equal(resp.GetFilePaths(), want) {
		t.Fatalf("files = %v, want %v", resp.GetFilePaths(), want)
	}
}

func TestWriteThenRead(t *testing.T) {
	c := newTestClient(t)
	ctx := context.Background()
	heartbeat(t, c, "cs1", "cs2", "cs3")
	if _, err := c.CreateFile(ctx, &proto.CreateFileRequest{FilePath: "/a"}); err != nil {
		t.Fatalf("create: %v", err)
	}

	w, err := c.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{
		FilePath: "/a", Type: proto.OperationType_WRITE, Indexes: []uint64{1},
	})
	if err != nil {
		t.Fatalf("write lookup: %v", err)
	}
	if w.GetChunkCount() != 2 || len(w.GetChunkDetails()) != 1 || w.GetChunkDetails()[0].GetIndex() != 1 {
		t.Fatalf("write reply = %v", w)
	}
	if want := []string{"cs1", "cs2", "cs3"}; !slices.Equal(w.GetChunkDetails()[0].GetChunkAddresses(), want) {
		t.Fatalf("addresses = %v, want %v", w.GetChunkDetails()[0].GetChunkAddresses(), want)
	}

	r, err := c.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{
		FilePath: "/a", Type: proto.OperationType_READ, Indexes: []uint64{5, 0, 1},
	})
	if err != nil {
		t.Fatalf("read lookup: %v", err)
	}
	if r.GetChunkCount() != 2 || len(r.GetChunkDetails()) != 2 {
		t.Fatalf("read reply = %v, want 2 chunks", r)
	}
	if r.GetChunkDetails()[0].GetChunkHandle() == 0 {
		t.Fatal("read returned handle 0")
	}
	if r.GetChunkDetails()[1].GetChunkHandle() != w.GetChunkDetails()[0].GetChunkHandle() {
		t.Fatal("read and write disagree on chunk 1's handle")
	}

	count, err := c.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{FilePath: "/a"})
	if err != nil || count.GetChunkCount() != 2 || len(count.GetChunkDetails()) != 0 {
		t.Fatalf("count-only reply = (%v, %v)", count, err)
	}
}

func TestGetChunkAddressesCodes(t *testing.T) {
	c := newTestClient(t)
	ctx := context.Background()
	heartbeat(t, c, "cs1", "cs2")
	if _, err := c.CreateFile(ctx, &proto.CreateFileRequest{FilePath: "/a"}); err != nil {
		t.Fatalf("create: %v", err)
	}

	_, err := c.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{FilePath: "/missing"})
	wantCode(t, err, codes.NotFound)

	_, err = c.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{FilePath: "/a", Indexes: []uint64{0}})
	wantCode(t, err, codes.OutOfRange)

	_, err = c.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{FilePath: "/a", Indexes: []uint64{1 << 40}})
	wantCode(t, err, codes.InvalidArgument)

	_, err = c.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{
		FilePath: "/a", Type: proto.OperationType_WRITE, Indexes: []uint64{0},
	})
	wantCode(t, err, codes.Unavailable)

	_, err = c.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{FilePath: "/a", Type: proto.OperationType(7)})
	wantCode(t, err, codes.InvalidArgument)
}

func TestHeartBeatEmptyAddress(t *testing.T) {
	c := newTestClient(t)
	_, err := c.HeartBeat(context.Background(), &proto.HeartBeatRequest{})
	wantCode(t, err, codes.InvalidArgument)
}

func TestToStatusUnknownErrorIsInternal(t *testing.T) {
	wantCode(t, toStatus(errors.New("boom")), codes.Internal)
}

func TestToStatusContextAndWarmup(t *testing.T) {
	wantCode(t, toStatus(context.Canceled), codes.Canceled)
	wantCode(t, toStatus(context.DeadlineExceeded), codes.DeadlineExceeded)
	wantCode(t, toStatus(metadata.ErrWarmingUp), codes.Unavailable)
}
