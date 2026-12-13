package server

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"

	"github.com/Yakshith15/GFS/internal/chunkserver/storage"
	"github.com/Yakshith15/GFS/internal/common"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const testChunkSize = 4 * common.MaxPieceSize

func newTestClient(t *testing.T) proto.ChunkServerServiceClient {
	t.Helper()
	store, err := storage.New(t.TempDir(), testChunkSize)
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}

	lis := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	proto.RegisterChunkServerServiceServer(grpcServer, New(store))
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
	return proto.NewChunkServerServiceClient(conn)
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %v (err %v), want %v", got, err, want)
	}
}

func create(t *testing.T, c proto.ChunkServerServiceClient, handle uint64) {
	t.Helper()
	if _, err := c.CreateChunk(t.Context(), &proto.CreateChunkRequest{ChunkHandle: handle}); err != nil {
		t.Fatalf("CreateChunk(%d): %v", handle, err)
	}
}

func TestCreateChunkCodes(t *testing.T) {
	c := newTestClient(t)
	create(t, c, 1)
	_, err := c.CreateChunk(t.Context(), &proto.CreateChunkRequest{ChunkHandle: 1})
	wantCode(t, err, codes.AlreadyExists)
}

func TestWriteThenRead(t *testing.T) {
	c := newTestClient(t)
	create(t, c, 1)
	if _, err := c.WriteChunk(t.Context(), &proto.WriteChunkRequest{ChunkHandle: 1, Data: []byte("hello world")}); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	resp, err := c.ReadChunk(t.Context(), &proto.ReadChunkRequest{ChunkHandle: 1, Offset: 6, Length: 100})
	if err != nil {
		t.Fatalf("ReadChunk: %v", err)
	}
	if string(resp.GetData()) != "world" {
		t.Fatalf("data = %q, want world", resp.GetData())
	}
}

func TestReadEmptyChunk(t *testing.T) {
	c := newTestClient(t)
	create(t, c, 1)
	resp, err := c.ReadChunk(t.Context(), &proto.ReadChunkRequest{ChunkHandle: 1, Offset: 0, Length: 10})
	if err != nil || len(resp.GetData()) != 0 {
		t.Fatalf("read empty = %q, %v; want empty, nil", resp.GetData(), err)
	}
}

func TestReadWriteCodes(t *testing.T) {
	c := newTestClient(t)
	create(t, c, 1)
	if _, err := c.WriteChunk(t.Context(), &proto.WriteChunkRequest{ChunkHandle: 1, Data: []byte("abc")}); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}

	_, err := c.ReadChunk(t.Context(), &proto.ReadChunkRequest{ChunkHandle: 9, Length: 1})
	wantCode(t, err, codes.NotFound)
	_, err = c.WriteChunk(t.Context(), &proto.WriteChunkRequest{ChunkHandle: 9, Data: []byte("x")})
	wantCode(t, err, codes.NotFound)
	_, err = c.ReadChunk(t.Context(), &proto.ReadChunkRequest{ChunkHandle: 1, Offset: 3, Length: 1})
	wantCode(t, err, codes.OutOfRange)
	_, err = c.WriteChunk(t.Context(), &proto.WriteChunkRequest{ChunkHandle: 1, Offset: 10, Data: []byte("x")})
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.WriteChunk(t.Context(), &proto.WriteChunkRequest{ChunkHandle: 1, Offset: testChunkSize, Data: []byte("x")})
	wantCode(t, err, codes.InvalidArgument)
}

func TestPieceSizeLimit(t *testing.T) {
	c := newTestClient(t)
	create(t, c, 1)

	_, err := c.ReadChunk(t.Context(), &proto.ReadChunkRequest{ChunkHandle: 1, Length: common.MaxPieceSize + 1})
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.WriteChunk(t.Context(), &proto.WriteChunkRequest{ChunkHandle: 1, Data: make([]byte, common.MaxPieceSize+1)})
	wantCode(t, err, codes.InvalidArgument)

	full := bytes.Repeat([]byte("x"), int(common.MaxPieceSize))
	if _, err := c.WriteChunk(t.Context(), &proto.WriteChunkRequest{ChunkHandle: 1, Data: full}); err != nil {
		t.Fatalf("write of exactly max piece size: %v", err)
	}
	resp, err := c.ReadChunk(t.Context(), &proto.ReadChunkRequest{ChunkHandle: 1, Length: common.MaxPieceSize})
	if err != nil {
		t.Fatalf("read of exactly max piece size: %v", err)
	}
	if !bytes.Equal(resp.GetData(), full) {
		t.Fatalf("read back %d bytes, want %d matching", len(resp.GetData()), len(full))
	}
}

func TestToStatusUnknownErrorIsInternal(t *testing.T) {
	wantCode(t, toStatus(errors.New("disk on fire")), codes.Internal)
}
