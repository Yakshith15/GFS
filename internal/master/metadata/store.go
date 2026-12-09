package metadata

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var ErrFileExists = errors.New("file already exists")
var ErrFileNotFound = errors.New("file not found")
var ErrChunkNotFound = errors.New("chunk not found")
var ErrNotEnoughServers = errors.New("not enough live chunkservers")

type serverInfo struct {
	lastSeen time.Time
	alive    bool
}

type ChunkInfo struct {
	Index     uint64
	Handle    uint64
	Addresses []string
}

type MetadataStore struct {
	cfg          Config
	rw           sync.RWMutex
	nextHandle   uint64
	fileChunks   map[string][]uint64
	chunkServers map[uint64]map[string]struct{}
	serverChunks map[string]map[uint64]struct{}
	servers      map[string]*serverInfo
}

func NewMetadataStore(cfg Config) *MetadataStore {
	return &MetadataStore{
		cfg:          cfg,
		nextHandle:   1,
		fileChunks:   make(map[string][]uint64),
		chunkServers: make(map[uint64]map[string]struct{}),
		serverChunks: make(map[string]map[uint64]struct{}),
		servers:      make(map[string]*serverInfo),
	}
}

func (s *MetadataStore) CreateFile(filePath string) error {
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

func (s *MetadataStore) GetFiles() []string {
	s.rw.RLock()
	defer s.rw.RUnlock()

	files := make([]string, 0, len(s.fileChunks))
	for path := range s.fileChunks {
		files = append(files, path)
	}
	sort.Strings(files)
	return files
}

func (s *MetadataStore) GetChunksForRead(filePath string, indexes []uint64) ([]ChunkInfo, uint64, error) {
	if err := validatePath(filePath); err != nil {
		return nil, 0, err
	}
	indexes, err := normalizeIndexes(indexes, s.cfg.MaxChunksPerFile)
	if err != nil {
		return nil, 0, err
	}
	return s.lookupChunks(filePath, indexes)
}

func (s *MetadataStore) GetChunksForWrite(filePath string, indexes []uint64) ([]ChunkInfo, uint64, error) {
	if err := validatePath(filePath); err != nil {
		return nil, 0, err
	}
	indexes, err := normalizeIndexes(indexes, s.cfg.MaxChunksPerFile)
	if err != nil {
		return nil, 0, err
	}
	if err := s.createMissingChunks(filePath, indexes); err != nil {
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

func (s *MetadataStore) createMissingChunks(filePath string, indexes []uint64) error {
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

	for idx := start; idx <= maxIdx; idx++ {
		s.rw.Lock()
		handle := s.nextHandle
		s.nextHandle++
		s.rw.Unlock()

		placed, err := s.CreateChunk(handle)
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

func (s *MetadataStore) CreateChunk(chunkHandle uint64) ([]string, error) {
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

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	placed := make([]string, 0, s.cfg.ReplicationFactor)
	for _, c := range live {
		if len(placed) == s.cfg.ReplicationFactor {
			break
		}
		conn, err := grpc.NewClient(c.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		resp, err := proto.NewChunkServerServiceClient(conn).CreateChunk(ctx, &proto.CreateChunkRequest{ChunkHandle: chunkHandle})
		conn.Close()
		if err != nil || resp.GetStatus() != proto.Status_OK {
			continue
		}
		placed = append(placed, c.addr)
	}
	if len(placed) < s.cfg.ReplicationFactor {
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
