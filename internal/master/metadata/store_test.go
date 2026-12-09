package metadata

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

type fakeChunkServers struct {
	mu          sync.Mutex
	failAddrs   map[string]bool
	failAfter   int
	calls       []fakeCall
	afterCreate func(calls int)
}

type fakeCall struct {
	addr   string
	handle uint64
}

var errFakeCreate = errors.New("fake create failure")

func newFakeChunkServers() *fakeChunkServers {
	return &fakeChunkServers{failAddrs: make(map[string]bool), failAfter: -1}
}

func (f *fakeChunkServers) CreateChunk(ctx context.Context, addr string, handle uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failAddrs[addr] {
		return errFakeCreate
	}
	if f.failAfter >= 0 && len(f.calls) >= f.failAfter {
		return errFakeCreate
	}
	f.calls = append(f.calls, fakeCall{addr: addr, handle: handle})
	if f.afterCreate != nil {
		f.afterCreate(len(f.calls))
	}
	return nil
}

func (f *fakeChunkServers) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func newTestStore(t *testing.T, servers ...string) (*MetadataStore, *fakeChunkServers) {
	t.Helper()
	fake := newFakeChunkServers()
	cfg := DefaultConfig()
	cfg.StartupGracePeriod = 0
	s, err := NewMetadataStore(cfg, fake)
	if err != nil {
		t.Fatalf("NewMetadataStore: %v", err)
	}
	for _, addr := range servers {
		if err := s.Heartbeat(t.Context(), addr, nil); err != nil {
			t.Fatalf("Heartbeat(%q): %v", addr, err)
		}
	}
	return s, fake
}

func mustCreateFile(t *testing.T, s *MetadataStore, path string) {
	t.Helper()
	if err := s.CreateFile(t.Context(), path); err != nil {
		t.Fatalf("CreateFile(%q) = %v", path, err)
	}
}

func TestCreateFile(t *testing.T) {
	s, _ := newTestStore(t)

	if err := s.CreateFile(t.Context(), "/a.txt"); err != nil {
		t.Fatalf("first create: %v", err)
	}
	if err := s.CreateFile(t.Context(), "/a.txt"); !errors.Is(err, ErrFileExists) {
		t.Fatalf("duplicate create = %v, want ErrFileExists", err)
	}
	if err := s.CreateFile(t.Context(), "a.txt"); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("invalid path = %v, want ErrInvalidPath", err)
	}
}

func TestGetFilesSorted(t *testing.T) {
	s, _ := newTestStore(t)
	for _, p := range []string{"/c", "/a", "/b/x"} {
		mustCreateFile(t, s, p)
	}

	got := s.GetFiles(t.Context())
	want := []string{"/a", "/b/x", "/c"}
	if !slices.Equal(got, want) {
		t.Fatalf("GetFiles() = %v, want %v", got, want)
	}
}

func TestGetFilesEmpty(t *testing.T) {
	s, _ := newTestStore(t)
	if got := s.GetFiles(t.Context()); len(got) != 0 {
		t.Fatalf("GetFiles() = %v, want empty", got)
	}
}

func TestGetChunksForReadErrors(t *testing.T) {
	s, _ := newTestStore(t)
	mustCreateFile(t, s, "/a")

	if _, _, err := s.GetChunksForRead(t.Context(), "/missing", nil); !errors.Is(err, ErrFileNotFound) {
		t.Errorf("missing file = %v, want ErrFileNotFound", err)
	}
	if _, _, err := s.GetChunksForRead(t.Context(), "bad", nil); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("bad path = %v, want ErrInvalidPath", err)
	}
	if _, _, err := s.GetChunksForRead(t.Context(), "/a", []uint64{50}); !errors.Is(err, ErrInvalidIndex) {
		t.Errorf("index over limit = %v, want ErrInvalidIndex", err)
	}
	if _, count, err := s.GetChunksForRead(t.Context(), "/a", []uint64{0}); !errors.Is(err, ErrChunkNotFound) || count != 0 {
		t.Errorf("read past end = (count %d, %v), want (0, ErrChunkNotFound)", count, err)
	}
}

func TestGetChunksForReadEmptyIndexesReturnsCount(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")
	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{2}); err != nil {
		t.Fatalf("write: %v", err)
	}

	infos, count, err := s.GetChunksForRead(t.Context(), "/a", nil)
	if err != nil || count != 3 || len(infos) != 0 {
		t.Fatalf("got (%v, %d, %v), want (empty, 3, nil)", infos, count, err)
	}
}

func TestGetChunksForReadNeverCreates(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")

	s.GetChunksForRead(t.Context(), "/a", []uint64{0, 1})

	if fake.callCount() != 0 {
		t.Fatalf("read made %d create calls, want 0", fake.callCount())
	}
	if _, count, _ := s.GetChunksForRead(t.Context(), "/a", nil); count != 0 {
		t.Fatalf("count after read = %d, want 0", count)
	}
}

func TestGetChunksForReadPartial(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")
	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{1}); err != nil {
		t.Fatalf("write: %v", err)
	}

	infos, count, err := s.GetChunksForRead(t.Context(), "/a", []uint64{3, 1, 5, 1})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if count != 2 {
		t.Fatalf("count = %d, want 2", count)
	}
	if len(infos) != 1 || infos[0].Index != 1 {
		t.Fatalf("infos = %+v, want only index 1", infos)
	}
}

func TestGetChunksForWriteCreatesUpToIndex(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")

	infos, count, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{2})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if count != 3 {
		t.Fatalf("count = %d, want 3 (gap filled)", count)
	}
	if len(infos) != 1 || infos[0].Index != 2 {
		t.Fatalf("infos = %+v, want only index 2", infos)
	}
	if want := []string{"cs1", "cs2", "cs3"}; !slices.Equal(infos[0].Addresses, want) {
		t.Fatalf("addresses = %v, want %v", infos[0].Addresses, want)
	}
	if fake.callCount() != 9 {
		t.Fatalf("create calls = %d, want 9 (3 chunks x 3 replicas)", fake.callCount())
	}

	all, _, err := s.GetChunksForRead(t.Context(), "/a", []uint64{0, 1, 2})
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	seen := map[uint64]bool{}
	for _, info := range all {
		if info.Handle == 0 {
			t.Fatalf("index %d has handle 0", info.Index)
		}
		if seen[info.Handle] {
			t.Fatalf("handle %d used twice", info.Handle)
		}
		seen[info.Handle] = true
	}
}

func TestGetChunksForWriteExistingChunkNoCreate(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")
	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0}); err != nil {
		t.Fatalf("first write: %v", err)
	}
	before := fake.callCount()

	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0}); err != nil {
		t.Fatalf("second write: %v", err)
	}
	if fake.callCount() != before {
		t.Fatalf("second write made %d new create calls, want 0", fake.callCount()-before)
	}
}

func TestGetChunksForWriteEmptyIndexes(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")

	infos, count, err := s.GetChunksForWrite(t.Context(), "/a", nil)
	if err != nil || count != 0 || len(infos) != 0 || fake.callCount() != 0 {
		t.Fatalf("got (%v, %d, %v, %d calls), want count only and no creates", infos, count, err, fake.callCount())
	}
}

func TestGetChunksForWriteErrors(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3")

	if _, _, err := s.GetChunksForWrite(t.Context(), "/missing", []uint64{0}); !errors.Is(err, ErrFileNotFound) {
		t.Errorf("missing file = %v, want ErrFileNotFound", err)
	}
	if _, _, err := s.GetChunksForWrite(t.Context(), "/a/", []uint64{0}); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("bad path = %v, want ErrInvalidPath", err)
	}
	mustCreateFile(t, s, "/a")
	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{1 << 40}); !errors.Is(err, ErrInvalidIndex) {
		t.Errorf("huge index = %v, want ErrInvalidIndex", err)
	}
	if fake.callCount() != 0 {
		t.Fatalf("rejected writes made %d create calls, want 0", fake.callCount())
	}
}

func TestPlacementPicksLeastLoaded(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2", "cs3", "cs4")
	s.Heartbeat(t.Context(), "cs1", []uint64{100, 101})
	mustCreateFile(t, s, "/a")

	infos, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if want := []string{"cs2", "cs3", "cs4"}; !slices.Equal(infos[0].Addresses, want) {
		t.Fatalf("addresses = %v, want %v (cs1 holds the most chunks)", infos[0].Addresses, want)
	}
}

func TestPlacementRetriesOtherServers(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3", "cs4")
	fake.failAddrs["cs2"] = true
	mustCreateFile(t, s, "/a")

	infos, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if want := []string{"cs1", "cs3", "cs4"}; !slices.Equal(infos[0].Addresses, want) {
		t.Fatalf("addresses = %v, want %v", infos[0].Addresses, want)
	}
}

func TestPlacementNotEnoughServers(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2")
	mustCreateFile(t, s, "/a")

	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0}); !errors.Is(err, ErrNotEnoughServers) {
		t.Fatalf("write = %v, want ErrNotEnoughServers", err)
	}
	if _, count, _ := s.GetChunksForRead(t.Context(), "/a", nil); count != 0 {
		t.Fatalf("count = %d, want 0 (nothing recorded)", count)
	}
}

func TestPlacementTooManyFailures(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3", "cs4")
	fake.failAddrs["cs1"] = true
	fake.failAddrs["cs2"] = true
	mustCreateFile(t, s, "/a")

	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0}); !errors.Is(err, ErrNotEnoughServers) {
		t.Fatalf("write = %v, want ErrNotEnoughServers", err)
	}
	if _, count, _ := s.GetChunksForRead(t.Context(), "/a", nil); count != 0 {
		t.Fatalf("count = %d, want 0", count)
	}
}

func TestWriteKeepsSuccessfulPrefix(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3")
	fake.failAfter = 6
	mustCreateFile(t, s, "/a")

	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{3}); !errors.Is(err, ErrNotEnoughServers) {
		t.Fatalf("write = %v, want ErrNotEnoughServers", err)
	}
	if _, count, _ := s.GetChunksForRead(t.Context(), "/a", nil); count != 2 {
		t.Fatalf("count = %d, want 2 (prefix kept)", count)
	}
}

func TestPlacementSkipsDeadServers(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2", "cs3", "cs4")
	s.servers["cs1"].lastSeen = time.Now().Add(-time.Hour)
	s.MarkDeadServers(t.Context(), time.Now())
	mustCreateFile(t, s, "/a")

	infos, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if want := []string{"cs2", "cs3", "cs4"}; !slices.Equal(infos[0].Addresses, want) {
		t.Fatalf("addresses = %v, want %v", infos[0].Addresses, want)
	}
}

func TestHeartbeatRegistersNewServer(t *testing.T) {
	s, _ := newTestStore(t)
	before := time.Now()

	s.Heartbeat(t.Context(), "cs1", nil)

	info, ok := s.servers["cs1"]
	if !ok {
		t.Fatal("server not registered")
	}
	if !info.alive {
		t.Fatal("new server not alive")
	}
	if info.lastSeen.Before(before) {
		t.Fatalf("lastSeen %v is before heartbeat time %v", info.lastSeen, before)
	}
}

func TestHeartbeatUpdatesLastSeen(t *testing.T) {
	s, _ := newTestStore(t, "cs1")
	old := time.Now().Add(-time.Minute)
	s.servers["cs1"].lastSeen = old

	s.Heartbeat(t.Context(), "cs1", nil)

	if !s.servers["cs1"].lastSeen.After(old) {
		t.Fatal("lastSeen not updated")
	}
	if len(s.servers) != 1 {
		t.Fatalf("servers = %d, want 1", len(s.servers))
	}
}

func TestHeartbeatRecordsLocationsBothWays(t *testing.T) {
	s, _ := newTestStore(t)

	s.Heartbeat(t.Context(), "cs1", []uint64{7, 8})
	s.Heartbeat(t.Context(), "cs2", []uint64{7})

	if _, ok := s.chunkServers[7]["cs1"]; !ok {
		t.Error("chunk 7 missing cs1")
	}
	if _, ok := s.chunkServers[7]["cs2"]; !ok {
		t.Error("chunk 7 missing cs2")
	}
	if _, ok := s.serverChunks["cs1"][8]; !ok {
		t.Error("cs1 missing chunk 8")
	}
	if len(s.serverChunks["cs1"]) != 2 || len(s.serverChunks["cs2"]) != 1 {
		t.Fatalf("serverChunks = %v", s.serverChunks)
	}
}

func TestHeartbeatRepeatedNoDuplicates(t *testing.T) {
	s, _ := newTestStore(t)
	for range 5 {
		s.Heartbeat(t.Context(), "cs1", []uint64{7})
	}
	if len(s.chunkServers[7]) != 1 || len(s.serverChunks["cs1"]) != 1 {
		t.Fatalf("duplicates after repeated heartbeats: %v / %v", s.chunkServers, s.serverChunks)
	}
}

func TestHeartbeatOnlyAdds(t *testing.T) {
	s, _ := newTestStore(t)
	s.Heartbeat(t.Context(), "cs1", []uint64{7, 8})

	s.Heartbeat(t.Context(), "cs1", []uint64{8})

	if _, ok := s.chunkServers[7]["cs1"]; !ok {
		t.Fatal("chunk 7 location removed by a heartbeat that didn't list it")
	}
}

func TestMarkDeadServers(t *testing.T) {
	s, _ := newTestStore(t, "fresh", "edge", "stale")
	now := time.Now()
	limit := s.cfg.HeartbeatInterval * time.Duration(s.cfg.MissedHeartbeatLimit)
	s.servers["fresh"].lastSeen = now.Add(-time.Second)
	s.servers["edge"].lastSeen = now.Add(-limit)
	s.servers["stale"].lastSeen = now.Add(-limit - time.Second)

	s.MarkDeadServers(t.Context(), now)

	if !s.servers["fresh"].alive {
		t.Error("fresh server marked dead")
	}
	if !s.servers["edge"].alive {
		t.Error("server exactly at the limit marked dead, want alive (strictly greater than)")
	}
	if s.servers["stale"].alive {
		t.Error("stale server still alive")
	}
}

func TestConcurrentWritesSameIndex(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			s.GetChunksForWrite(t.Context(), "/a", []uint64{0})
		})
	}
	wg.Wait()

	if _, count, _ := s.GetChunksForRead(t.Context(), "/a", nil); count != 1 {
		t.Fatalf("count = %d, want 1", count)
	}
}

func TestHeartbeatRevivesDeadServer(t *testing.T) {
	s, _ := newTestStore(t, "cs1")
	s.servers["cs1"].lastSeen = time.Now().Add(-time.Hour)
	s.MarkDeadServers(t.Context(), time.Now())
	if s.servers["cs1"].alive {
		t.Fatal("setup: cs1 should be dead")
	}

	s.Heartbeat(t.Context(), "cs1", nil)

	if !s.servers["cs1"].alive {
		t.Fatal("heartbeat did not revive dead server")
	}
}

func TestReadSkipsDeadServers(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")
	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0}); err != nil {
		t.Fatalf("write: %v", err)
	}
	s.servers["cs2"].lastSeen = time.Now().Add(-time.Hour)
	s.MarkDeadServers(t.Context(), time.Now())

	infos, _, err := s.GetChunksForRead(t.Context(), "/a", []uint64{0})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if want := []string{"cs1", "cs3"}; !slices.Equal(infos[0].Addresses, want) {
		t.Fatalf("addresses = %v, want %v (dead cs2 left out)", infos[0].Addresses, want)
	}

	s.Heartbeat(t.Context(), "cs2", nil)
	infos, _, _ = s.GetChunksForRead(t.Context(), "/a", []uint64{0})
	if want := []string{"cs1", "cs2", "cs3"}; !slices.Equal(infos[0].Addresses, want) {
		t.Fatalf("after revive addresses = %v, want %v", infos[0].Addresses, want)
	}
}

func TestHeartbeatRejectsEmptyAddress(t *testing.T) {
	s, _ := newTestStore(t)

	if err := s.Heartbeat(t.Context(), "", []uint64{7}); !errors.Is(err, ErrInvalidAddress) {
		t.Fatalf("Heartbeat(\"\") = %v, want ErrInvalidAddress", err)
	}
	if len(s.servers) != 0 || len(s.chunkServers) != 0 {
		t.Fatal("empty-address heartbeat changed state")
	}
}

func TestHeartbeatRaisesNextHandle(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2", "cs3")
	s.Heartbeat(t.Context(), "cs1", []uint64{7, 3})
	mustCreateFile(t, s, "/a")

	infos, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if infos[0].Handle != 8 {
		t.Fatalf("new handle = %d, want 8 (past reported handle 7)", infos[0].Handle)
	}
}

func TestHeartbeatLowerHandleKeepsCounter(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2", "cs3")
	s.Heartbeat(t.Context(), "cs1", []uint64{10})
	s.Heartbeat(t.Context(), "cs2", []uint64{4})

	if s.nextHandle != 11 {
		t.Fatalf("nextHandle = %d, want 11", s.nextHandle)
	}
}

func TestStartupGraceRefusesOnlyNewChunks(t *testing.T) {
	fake := newFakeChunkServers()
	cfg := DefaultConfig()
	cfg.StartupGracePeriod = time.Hour
	s, err := NewMetadataStore(cfg, fake)
	if err != nil {
		t.Fatalf("NewMetadataStore: %v", err)
	}
	for _, addr := range []string{"cs1", "cs2", "cs3"} {
		s.Heartbeat(t.Context(), addr, nil)
	}
	mustCreateFile(t, s, "/a")

	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0}); !errors.Is(err, ErrWarmingUp) {
		t.Fatalf("write during grace = %v, want ErrWarmingUp", err)
	}
	if fake.callCount() != 0 {
		t.Fatalf("create calls during grace = %d, want 0", fake.callCount())
	}

	s.startedAt = time.Now().Add(-2 * time.Hour)
	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0}); err != nil {
		t.Fatalf("write after grace: %v", err)
	}
	s.startedAt = time.Now()

	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{0}); err != nil {
		t.Fatalf("write to existing chunk during grace: %v", err)
	}
	if _, _, err := s.GetChunksForRead(t.Context(), "/a", []uint64{0}); err != nil {
		t.Fatalf("read during grace: %v", err)
	}
	if err := s.CreateFile(t.Context(), "/b"); err != nil {
		t.Fatalf("CreateFile during grace: %v", err)
	}
	if _, _, err := s.GetChunksForWrite(t.Context(), "/a", []uint64{1}); !errors.Is(err, ErrWarmingUp) {
		t.Fatalf("new chunk during grace = %v, want ErrWarmingUp", err)
	}
}

func TestWriteCancelledBeforeStart(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, _, err := s.GetChunksForWrite(ctx, "/a", []uint64{0}); !errors.Is(err, context.Canceled) {
		t.Fatalf("write = %v, want context.Canceled", err)
	}
	if fake.callCount() != 0 {
		t.Fatalf("create calls = %d, want 0", fake.callCount())
	}
}

func TestWriteCancelledMidwayKeepsPrefix(t *testing.T) {
	s, fake := newTestStore(t, "cs1", "cs2", "cs3")
	mustCreateFile(t, s, "/a")
	ctx, cancel := context.WithCancel(t.Context())
	fake.afterCreate = func(calls int) {
		if calls == 3 {
			cancel()
		}
	}

	if _, _, err := s.GetChunksForWrite(ctx, "/a", []uint64{2}); !errors.Is(err, context.Canceled) {
		t.Fatalf("write = %v, want context.Canceled", err)
	}
	if _, count, _ := s.GetChunksForRead(t.Context(), "/a", nil); count != 1 {
		t.Fatalf("count = %d, want 1 (first chunk kept)", count)
	}
	if fake.callCount() != 3 {
		t.Fatalf("create calls = %d, want 3 (stopped after cancel)", fake.callCount())
	}
}

func TestCreateChunkAttemptsUseRequestDeadline(t *testing.T) {
	s, _ := newTestStore(t, "cs1", "cs2", "cs3")
	var latest time.Time
	var mu sync.Mutex
	s.csClient = deadlineRecorder{record: func(d time.Time) {
		mu.Lock()
		defer mu.Unlock()
		latest = d
	}}
	mustCreateFile(t, s, "/a")
	deadline := time.Now().Add(time.Second)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()

	if _, _, err := s.GetChunksForWrite(ctx, "/a", []uint64{0}); err != nil {
		t.Fatalf("write: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if latest.After(deadline) {
		t.Fatalf("attempt deadline %v is after the request deadline %v", latest, deadline)
	}
}

type deadlineRecorder struct {
	record func(time.Time)
}

func (d deadlineRecorder) CreateChunk(ctx context.Context, addr string, handle uint64) error {
	dl, _ := ctx.Deadline()
	d.record(dl)
	return nil
}
