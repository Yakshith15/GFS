package metadata

import (
	"context"
	"errors"
	"math"
	"sort"
	"sync"
	"time"
)

var ErrFileExists = errors.New("file already exists")
var ErrFileNotFound = errors.New("file not found")
var ErrChunkNotFound = errors.New("chunk not found")
var ErrNotEnoughServers = errors.New("not enough live chunkservers")
var ErrWarmingUp = errors.New("master is starting up, not creating chunks yet")

type serverInfo struct {
	lastSeen time.Time
	alive    bool
}

type ChunkInfo struct {
	Index     uint64
	Handle    uint64
	Addresses []string
}

type ChunkServerClient interface {
	CreateChunk(ctx context.Context, addr string, handle uint64) error
}

type MetadataStore struct {
	cfg          Config
	csClient     ChunkServerClient
	rw           sync.RWMutex
	nextHandle   uint64
	fileChunks   map[string][]uint64
	chunkServers map[uint64]map[string]struct{}
	serverChunks map[string]map[uint64]struct{}
	servers      map[string]*serverInfo
	startedAt    time.Time
}

func NewMetadataStore(cfg Config, csClient ChunkServerClient) (*MetadataStore, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &MetadataStore{
		cfg:          cfg,
		csClient:     csClient,
		nextHandle:   1,
		fileChunks:   make(map[string][]uint64),
		chunkServers: make(map[uint64]map[string]struct{}),
		serverChunks: make(map[string]map[uint64]struct{}),
		servers:      make(map[string]*serverInfo),
		startedAt:    time.Now(),
	}, nil
}

func (s *MetadataStore) Config() Config {
	return s.cfg
}

func (s *MetadataStore) CreateFile(ctx context.Context, filePath string) error {
	if err := validatePath(filePath); err != nil {
		return err
	}

	s.rw.Lock()
	defer s.rw.Unlock()

	if _, exists := s.fileChunks[filePath]; exists {
		return ErrFileExists
	}

	s.fileChunks[filePath] = []uint64{}
	return nil
}

func (s *MetadataStore) GetFiles(ctx context.Context) []string {
	s.rw.RLock()
	defer s.rw.RUnlock()

	files := make([]string, 0, len(s.fileChunks))
	for path := range s.fileChunks {
		files = append(files, path)
	}
	sort.Strings(files)
	return files
}

func (s *MetadataStore) GetChunksForRead(ctx context.Context, filePath string, indexes []uint64) ([]ChunkInfo, uint64, error) {
	if err := validatePath(filePath); err != nil {
		return nil, 0, err
	}
	indexes, err := normalizeIndexes(indexes, s.cfg.MaxChunksPerFile)
	if err != nil {
		return nil, 0, err
	}
	return s.lookupChunks(filePath, indexes)
}

func (s *MetadataStore) GetChunksForWrite(ctx context.Context, filePath string, indexes []uint64) ([]ChunkInfo, uint64, error) {
	if err := validatePath(filePath); err != nil {
		return nil, 0, err
	}
	indexes, err := normalizeIndexes(indexes, s.cfg.MaxChunksPerFile)
	if err != nil {
		return nil, 0, err
	}
	if err := s.createMissingChunks(ctx, filePath, indexes); err != nil {
		return nil, 0, err
	}
	return s.lookupChunks(filePath, indexes)
}

func (s *MetadataStore) lookupChunks(filePath string, indexes []uint64) ([]ChunkInfo, uint64, error) {
	s.rw.RLock()
	defer s.rw.RUnlock()

	chunks, exists := s.fileChunks[filePath]
	if !exists {
		return nil, 0, ErrFileNotFound
	}
	count := uint64(len(chunks))
	if len(indexes) == 0 {
		return nil, count, nil
	}
	valid := make([]uint64, 0, len(indexes))
	for _, idx := range indexes {
		if idx < count {
			valid = append(valid, idx)
		}
	}
	if len(valid) == 0 {
		return nil, count, ErrChunkNotFound
	}
	return s.chunkInfosLocked(chunks, valid), count, nil
}

func (s *MetadataStore) chunkInfosLocked(chunks []uint64, indexes []uint64) []ChunkInfo {
	out := make([]ChunkInfo, 0, len(indexes))
	for _, idx := range indexes {
		handle := chunks[idx]
		addresses := make([]string, 0, len(s.chunkServers[handle]))
		for addr := range s.chunkServers[handle] {
			if info, ok := s.servers[addr]; !ok || !info.alive {
				continue
			}
			addresses = append(addresses, addr)
		}
		sort.Strings(addresses)
		out = append(out, ChunkInfo{
			Index:     idx,
			Handle:    handle,
			Addresses: addresses,
		})
	}
	return out
}

func (s *MetadataStore) createMissingChunks(ctx context.Context, filePath string, indexes []uint64) error {
	if len(indexes) == 0 {
		return nil
	}
	var maxIdx uint64
	for _, idx := range indexes {
		if idx > maxIdx {
			maxIdx = idx
		}
	}

	s.rw.RLock()
	chunks, exists := s.fileChunks[filePath]
	start := uint64(len(chunks))
	s.rw.RUnlock()
	if !exists {
		return ErrFileNotFound
	}
	if start > maxIdx {
		return nil
	}
	if time.Since(s.startedAt) < s.cfg.StartupGracePeriod {
		return ErrWarmingUp
	}

	for idx := start; idx <= maxIdx; idx++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.rw.Lock()
		handle := s.nextHandle
		s.nextHandle++
		s.rw.Unlock()

		placed, err := s.CreateChunk(ctx, handle)
		if err != nil {
			return err
		}

		s.rw.Lock()
		chunks, exists := s.fileChunks[filePath]
		if !exists {
			s.rw.Unlock()
			return ErrFileNotFound
		}
		if uint64(len(chunks)) == idx {
			s.fileChunks[filePath] = append(chunks, handle)
			s.recordLocationsLocked(handle, placed)
		}
		s.rw.Unlock()
	}
	return nil
}

func (s *MetadataStore) CreateChunk(ctx context.Context, chunkHandle uint64) ([]string, error) {
	s.rw.Lock()
	type candidate struct {
		addr  string
		count int
	}
	live := make([]candidate, 0, len(s.servers))
	for addr, info := range s.servers {
		if info == nil || !info.alive {
			continue
		}
		live = append(live, candidate{addr: addr, count: len(s.serverChunks[addr])})
	}
	if len(live) < s.cfg.ReplicationFactor {
		s.rw.Unlock()
		return nil, ErrNotEnoughServers
	}
	sort.Slice(live, func(i, j int) bool {
		if live[i].count != live[j].count {
			return live[i].count < live[j].count
		}
		return live[i].addr < live[j].addr
	})
	s.rw.Unlock()

	placed := make([]string, 0, s.cfg.ReplicationFactor)
	for _, c := range live {
		if len(placed) == s.cfg.ReplicationFactor {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		attemptCtx, cancel := context.WithTimeout(ctx, s.cfg.CreateChunkTimeout)
		err := s.csClient.CreateChunk(attemptCtx, c.addr, chunkHandle)
		cancel()
		if err != nil {
			continue
		}
		placed = append(placed, c.addr)
	}
	if len(placed) < s.cfg.ReplicationFactor {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, ErrNotEnoughServers
	}
	return placed, nil
}

func (s *MetadataStore) recordLocationsLocked(handle uint64, addresses []string) {
	if s.chunkServers[handle] == nil {
		s.chunkServers[handle] = make(map[string]struct{})
	}
	for _, addr := range addresses {
		s.chunkServers[handle][addr] = struct{}{}
		if s.serverChunks[addr] == nil {
			s.serverChunks[addr] = make(map[uint64]struct{})
		}
		s.serverChunks[addr][handle] = struct{}{}
	}
}

func (s *MetadataStore) Heartbeat(ctx context.Context, addr string, handles []uint64) error {
	if err := validateAddress(addr); err != nil {
		return err
	}

	s.rw.Lock()
	defer s.rw.Unlock()

	now := time.Now()
	if info, exists := s.servers[addr]; exists {
		info.lastSeen = now
		info.alive = true
	} else {
		s.servers[addr] = &serverInfo{lastSeen: now, alive: true}
	}

	for _, handle := range handles {
		s.recordLocationsLocked(handle, []string{addr})
		if handle >= s.nextHandle && handle != math.MaxUint64 {
			s.nextHandle = handle + 1
		}
	}
	return nil
}

func (s *MetadataStore) MarkDeadServers(ctx context.Context, now time.Time) {
	s.rw.Lock()
	defer s.rw.Unlock()

	limit := s.cfg.HeartbeatInterval * time.Duration(s.cfg.MissedHeartbeatLimit)
	for _, info := range s.servers {
		if now.Sub(info.lastSeen) > limit {
			info.alive = false
		}
	}
}
