package client

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/Yakshith15/GFS/internal/master/metadata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %v (err %v), want %v", got, err, want)
	}
}

func mustCreate(t *testing.T, c *Client, path string) {
	t.Helper()
	if err := c.Create(t.Context(), path); err != nil {
		t.Fatalf("Create(%s): %v", path, err)
	}
}

func mustWrite(t *testing.T, c *Client, path string, offset uint64, data []byte) {
	t.Helper()
	n, err := c.Write(t.Context(), path, offset, data)
	if err != nil || n != len(data) {
		t.Fatalf("Write(%s, %d) = %d, %v; want %d, nil", path, offset, n, err, len(data))
	}
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(rand.IntN(256))
	}
	return b
}

func TestCreateAndList(t *testing.T) {
	c := newTestCluster(t, nil).newClient(t, nil)
	mustCreate(t, c, "/b")
	mustCreate(t, c, "/a")

	files, err := c.List(t.Context())
	if err != nil || !slices.Equal(files, []string{"/a", "/b"}) {
		t.Fatalf("List = %v, %v; want [/a /b]", files, err)
	}
	wantCode(t, c.Create(t.Context(), "/a"), codes.AlreadyExists)
}

func TestWriteReadSmall(t *testing.T) {
	c := newTestCluster(t, nil).newClient(t, nil)
	mustCreate(t, c, "/f")
	mustWrite(t, c, "/f", 0, []byte("hello"))

	if got, err := c.Read(t.Context(), "/f", 0, 5); err != nil || string(got) != "hello" {
		t.Fatalf("Read(0,5) = %q, %v; want hello, nil", got, err)
	}
	if got, err := c.Read(t.Context(), "/f", 1, 3); err != nil || string(got) != "ell" {
		t.Fatalf("Read(1,3) = %q, %v; want ell, nil", got, err)
	}
	if got, err := c.Read(t.Context(), "/f", 0, 100); !errors.Is(err, io.EOF) || string(got) != "hello" {
		t.Fatalf("Read(0,100) = %q, %v; want hello, EOF", got, err)
	}
}

func TestWriteReadAcrossChunks(t *testing.T) {
	tc := newTestCluster(t, nil)
	c := tc.newClient(t, nil)
	mustCreate(t, c, "/big")
	data := randomBytes(int(2*testChunkSize + 1000))
	mustWrite(t, c, "/big", 0, data)

	got, err := c.Read(t.Context(), "/big", 0, uint64(len(data)))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("full read: %d bytes, %v; want %d matching, nil", len(got), err, len(data))
	}
	got, err = c.Read(t.Context(), "/big", testChunkSize-10, 20)
	if err != nil || !bytes.Equal(got, data[testChunkSize-10:testChunkSize+10]) {
		t.Fatalf("boundary read: %v, %v", got, err)
	}
	got, err = c.Read(t.Context(), "/big", 0, uint64(len(data))+50)
	if !errors.Is(err, io.EOF) || !bytes.Equal(got, data) {
		t.Fatalf("over-long read: %d bytes, %v; want %d, EOF", len(got), err, len(data))
	}
	for addr, store := range tc.stores {
		if n := len(store.Handles()); n != 3 {
			t.Fatalf("%s holds %d chunks, want 3", addr, n)
		}
	}
}

func TestReadZeroFillsGapInMiddleChunk(t *testing.T) {
	c := newTestCluster(t, nil).newClient(t, nil)
	mustCreate(t, c, "/gap")
	mustWrite(t, c, "/gap", 0, []byte("0123456789"))
	mustWrite(t, c, "/gap", testChunkSize, []byte("abcde"))

	got, err := c.Read(t.Context(), "/gap", 0, 2*testChunkSize)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("err = %v, want EOF", err)
	}
	want := append([]byte("0123456789"), make([]byte, testChunkSize-10)...)
	want = append(want, "abcde"...)
	if !bytes.Equal(got, want) {
		t.Fatalf("got %d bytes, want %d (10 bytes, zeros, abcde)", len(got), len(want))
	}
}

func TestReadPastEnd(t *testing.T) {
	c := newTestCluster(t, nil).newClient(t, nil)
	mustCreate(t, c, "/f")
	mustCreate(t, c, "/empty")
	mustWrite(t, c, "/f", 0, []byte("abc"))

	if got, err := c.Read(t.Context(), "/f", 10, 5); !errors.Is(err, io.EOF) || len(got) != 0 {
		t.Fatalf("read past data = %q, %v; want empty, EOF", got, err)
	}
	if got, err := c.Read(t.Context(), "/f", 2*testChunkSize, 5); !errors.Is(err, io.EOF) || len(got) != 0 {
		t.Fatalf("read past last chunk = %q, %v; want empty, EOF", got, err)
	}
	if got, err := c.Read(t.Context(), "/empty", 0, 5); !errors.Is(err, io.EOF) || len(got) != 0 {
		t.Fatalf("read empty file = %q, %v; want empty, EOF", got, err)
	}
	_, err := c.Read(t.Context(), "/missing", 0, 5)
	wantCode(t, err, codes.NotFound)
}

func TestReadFailsOverToNextReplica(t *testing.T) {
	tc := newTestCluster(t, nil)
	c := tc.newClient(t, nil)
	mustCreate(t, c, "/f")
	mustWrite(t, c, "/f", 0, []byte("hello"))

	tc.chunkServers["cs1"].Stop()
	if got, err := c.Read(t.Context(), "/f", 0, 5); err != nil || string(got) != "hello" {
		t.Fatalf("read with cs1 down = %q, %v; want hello, nil", got, err)
	}
}

func TestReadRefreshesStaleCacheOnce(t *testing.T) {
	tc := newTestCluster(t, nil)
	c := tc.newClient(t, nil)
	mustCreate(t, c, "/f")
	mustWrite(t, c, "/f", 0, []byte("hello"))

	loc, _ := c.cached("/f", 0)
	c.storeCache("/f", 0, location{handle: loc.handle, addrs: []string{"nowhere"}})
	before := tc.lookups.Load()

	if got, err := c.Read(t.Context(), "/f", 0, 5); err != nil || string(got) != "hello" {
		t.Fatalf("read with stale cache = %q, %v; want hello, nil", got, err)
	}
	if n := tc.lookups.Load() - before; n != 1 {
		t.Fatalf("master lookups = %d, want 1 (one refresh)", n)
	}
}

func TestReadAllReplicasFailReturnsError(t *testing.T) {
	tc := newTestCluster(t, nil)
	c := tc.newClient(t, nil)
	mustCreate(t, c, "/f")
	mustWrite(t, c, "/f", 0, []byte("hello"))

	for _, srv := range tc.chunkServers {
		srv.Stop()
	}
	if _, err := c.Read(t.Context(), "/f", 0, 5); err == nil {
		t.Fatal("read with every chunkserver down succeeded")
	}
}

func TestNotFoundOnChunkServerDropsCacheEntry(t *testing.T) {
	c := newTestCluster(t, nil).newClient(t, nil)
	mustCreate(t, c, "/f")
	mustWrite(t, c, "/f", 0, []byte("hello"))

	c.storeCache("/f", 0, location{handle: 999, addrs: []string{"cs1", "cs2", "cs3"}})
	_, err := c.Write(t.Context(), "/f", 0, []byte("x"))
	wantCode(t, err, codes.NotFound)
	if _, ok := c.cached("/f", 0); ok {
		t.Fatal("cache entry still present after NotFound")
	}
}

func TestWriteReturnsBytesWrittenBeforeFailure(t *testing.T) {
	c := newTestCluster(t, nil).newClient(t, nil)
	mustCreate(t, c, "/f")
	mustWrite(t, c, "/f", testChunkSize, []byte("x"))

	loc, _ := c.cached("/f", 1)
	c.storeCache("/f", 1, location{handle: loc.handle, addrs: []string{"nowhere"}})

	n, err := c.Write(t.Context(), "/f", 0, randomBytes(int(testChunkSize+10)))
	if err == nil {
		t.Fatal("write succeeded, want error from chunk 1")
	}
	if n != int(testChunkSize) {
		t.Fatalf("written = %d, want %d (all of chunk 0)", n, testChunkSize)
	}
}

func TestMasterUnavailableRetriesWithBackoff(t *testing.T) {
	tc := newTestCluster(t, func(cfg *metadata.Config) { cfg.StartupGracePeriod = time.Hour })
	c := tc.newClient(t, func(cfg *Config) { cfg.MaxAttempts = 3 })
	mustCreate(t, c, "/f")

	_, err := c.Write(t.Context(), "/f", 0, []byte("x"))
	wantCode(t, err, codes.Unavailable)
	if n := tc.lookups.Load(); n != 3 {
		t.Fatalf("master lookups = %d, want 3 attempts", n)
	}
}

func TestCacheAvoidsMasterUntilTTL(t *testing.T) {
	tc := newTestCluster(t, nil)
	c := tc.newClient(t, nil)
	mustCreate(t, c, "/f")
	mustWrite(t, c, "/f", 0, []byte("hello"))

	before := tc.lookups.Load()
	for range 3 {
		if _, err := c.Read(t.Context(), "/f", 0, 5); err != nil {
			t.Fatalf("read: %v", err)
		}
	}
	if n := tc.lookups.Load() - before; n != 0 {
		t.Fatalf("master lookups with warm cache = %d, want 0", n)
	}

	short := tc.newClient(t, func(cfg *Config) { cfg.CacheTTL = time.Millisecond })
	before = tc.lookups.Load()
	for range 2 {
		if _, err := short.Read(t.Context(), "/f", 0, 5); err != nil {
			t.Fatalf("read: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if n := tc.lookups.Load() - before; n != 2 {
		t.Fatalf("master lookups with expired cache = %d, want 2", n)
	}
}

func TestConfigValidate(t *testing.T) {
	if err := DefaultConfig("master:7000").Validate(); err != nil {
		t.Fatalf("default config: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{name: "no master", mutate: func(c *Config) { c.MasterAddr = "" }},
		{name: "zero chunk size", mutate: func(c *Config) { c.ChunkSize = 0 }},
		{name: "zero ttl", mutate: func(c *Config) { c.CacheTTL = 0 }},
		{name: "zero timeout", mutate: func(c *Config) { c.RPCTimeout = 0 }},
		{name: "zero attempts", mutate: func(c *Config) { c.MaxAttempts = 0 }},
		{name: "zero backoff", mutate: func(c *Config) { c.InitialBackoff = 0 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig("master:7000")
			tc.mutate(&cfg)
			if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Validate() = %v, want ErrInvalidConfig", err)
			}
		})
	}
}
