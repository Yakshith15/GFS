package server

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/Yakshith15/GFS/internal/chunkserver/storage"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc"
)

type heartbeatCall struct {
	req         *proto.HeartBeatRequest
	hasDeadline bool
}

type fakeMaster struct {
	proto.MasterServiceClient
	calls chan heartbeatCall
	err   error
}

func (f *fakeMaster) HeartBeat(ctx context.Context, req *proto.HeartBeatRequest, _ ...grpc.CallOption) (*proto.HeartBeatResponse, error) {
	_, hasDeadline := ctx.Deadline()
	f.calls <- heartbeatCall{req: req, hasDeadline: hasDeadline}
	return &proto.HeartBeatResponse{}, f.err
}

func newHeartbeatServer(t *testing.T, handles ...uint64) *Server {
	t.Helper()
	store, err := storage.New(t.TempDir(), testChunkSize)
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}
	for _, h := range handles {
		if err := store.CreateChunk(h); err != nil {
			t.Fatalf("CreateChunk(%d): %v", h, err)
		}
	}
	return New(store)
}

func testHeartbeatConfig(interval time.Duration) HeartbeatConfig {
	cfg := DefaultHeartbeatConfig()
	cfg.MasterAddr = "master:7000"
	cfg.AdvertiseAddr = "chunkserver1:7001"
	cfg.Interval = interval
	return cfg
}

func nextCall(t *testing.T, calls chan heartbeatCall, within time.Duration) heartbeatCall {
	t.Helper()
	select {
	case c := <-calls:
		return c
	case <-time.After(within):
		t.Fatalf("no heartbeat within %v", within)
		return heartbeatCall{}
	}
}

func TestHeartbeatSentAtStartWithHandles(t *testing.T) {
	s := newHeartbeatServer(t, 3, 1, 2)
	master := &fakeMaster{calls: make(chan heartbeatCall, 10)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go s.RunHeartbeat(ctx, master, testHeartbeatConfig(time.Hour))

	c := nextCall(t, master.calls, time.Second)
	if c.req.GetChunkServerAddress() != "chunkserver1:7001" {
		t.Fatalf("address = %q, want chunkserver1:7001", c.req.GetChunkServerAddress())
	}
	if got := c.req.GetChunkHandles(); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("handles = %v, want [1 2 3]", got)
	}
	if !c.hasDeadline {
		t.Fatal("heartbeat call has no timeout")
	}
}

func TestHeartbeatRepeatsAndReportsNewChunks(t *testing.T) {
	s := newHeartbeatServer(t)
	master := &fakeMaster{calls: make(chan heartbeatCall, 100)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go s.RunHeartbeat(ctx, master, testHeartbeatConfig(10*time.Millisecond))

	if c := nextCall(t, master.calls, time.Second); len(c.req.GetChunkHandles()) != 0 {
		t.Fatalf("first handles = %v, want none", c.req.GetChunkHandles())
	}
	if err := s.store.CreateChunk(7); err != nil {
		t.Fatalf("CreateChunk: %v", err)
	}
	deadline := time.After(time.Second)
	for {
		select {
		case c := <-master.calls:
			if slices.Equal(c.req.GetChunkHandles(), []uint64{7}) {
				return
			}
		case <-deadline:
			t.Fatal("new chunk 7 never reported")
		}
	}
}

func TestHeartbeatFailureKeepsGoing(t *testing.T) {
	s := newHeartbeatServer(t)
	master := &fakeMaster{calls: make(chan heartbeatCall, 100), err: errors.New("master down")}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go s.RunHeartbeat(ctx, master, testHeartbeatConfig(10*time.Millisecond))

	for range 3 {
		nextCall(t, master.calls, time.Second)
	}
}

func TestHeartbeatStopsOnCancel(t *testing.T) {
	s := newHeartbeatServer(t)
	master := &fakeMaster{calls: make(chan heartbeatCall, 100)}
	ctx, cancel := context.WithCancel(t.Context())

	done := make(chan struct{})
	go func() {
		s.RunHeartbeat(ctx, master, testHeartbeatConfig(10*time.Millisecond))
		close(done)
	}()
	nextCall(t, master.calls, time.Second)
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RunHeartbeat did not return after cancel")
	}
}

func TestHeartbeatConfigValidate(t *testing.T) {
	if err := testHeartbeatConfig(time.Second).Validate(); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*HeartbeatConfig)
	}{
		{name: "no master", mutate: func(c *HeartbeatConfig) { c.MasterAddr = "" }},
		{name: "no advertise", mutate: func(c *HeartbeatConfig) { c.AdvertiseAddr = "" }},
		{name: "zero interval", mutate: func(c *HeartbeatConfig) { c.Interval = 0 }},
		{name: "zero timeout", mutate: func(c *HeartbeatConfig) { c.Timeout = 0 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testHeartbeatConfig(time.Second)
			tc.mutate(&cfg)
			if err := cfg.Validate(); !errors.Is(err, ErrInvalidHeartbeatConfig) {
				t.Fatalf("Validate() = %v, want ErrInvalidHeartbeatConfig", err)
			}
		})
	}
}
