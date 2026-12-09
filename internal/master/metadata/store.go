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

const replicationFactor = 3
const maxChunksPerFile = 50

var ErrFileExists = errors.New("file already exists")
var ErrFileNotFound = errors.New("file not found")
var ErrChunkNotFound = errors.New("chunk not found")
var ErrInvalidIndex = errors.New("invalid chunk index")

func normalizeIndexes(indexes []uint64) ([]uint64, error) {
	seen := make(map[uint64]struct{}, len(indexes))
	out := make([]uint64, 0, len(indexes))
	for _, idx := range indexes {
		if idx >= maxChunksPerFile {
			return nil, ErrInvalidIndex
		}
		if _, dup := seen[idx]; dup {
			continue
		}
		seen[idx] = struct{}{}
		out = append(out, idx)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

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
	rw           sync.RWMutex
	nextHandle   uint64
	fileChunks   map[string][]uint64
	chunkServers map[uint64]map[string]struct{}
	serverChunks map[string]map[uint64]struct{}
	servers      map[string]*serverInfo
}

func NewMetadataStore() *MetadataStore {
	return &MetadataStore{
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
	indexes, err := normalizeIndexes(indexes)
	if err != nil {
		return nil, 0, err
	}
	return s.lookupChunks(filePath, indexes)
}

func (s *MetadataStore) GetChunksForWrite(filePath string, indexes []uint64) ([]ChunkInfo, uint64, error) {
	if err := validatePath(filePath); err != nil {
		return nil, 0, err
	}
	indexes, err := normalizeIndexes(indexes)
	if err != nil {
		return nil, 0, err
	}
	if err := s.ensureChunks(filePath, indexes); err != nil {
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

func (s *MetadataStore) ensureChunks(filePath string, indexes []uint64) error {
	if len(indexes) == 0 {
		return nil
	}
	var maxIdx uint64
	for _, idx := range indexes {
		if idx > maxIdx {
			maxIdx = idx
		}
	}

	s.rw.Lock()
	chunks, exists := s.fileChunks[filePath]
	if !exists {
		s.rw.Unlock()
		return ErrFileNotFound
	}
	created := make([]uint64, 0)
	for uint64(len(chunks)) <= maxIdx {
		handle := s.nextHandle
		s.nextHandle++
		chunks = append(chunks, handle)
		created = append(created, handle)
	}
	s.fileChunks[filePath] = chunks
	s.rw.Unlock()

	for _, handle := range created {
		if err := s.CreateChunk(handle); err != nil {
			return err
		}
	}
	return nil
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

func (s *MetadataStore) CreateChunk(chunkHandle uint64) error {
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
	if len(live) < replicationFactor {
		s.rw.Unlock()
		return errors.New("not enough live chunkservers")
	}
	sort.Slice(live, func(i, j int) bool {
		if live[i].count != live[j].count {
			return live[i].count < live[j].count
		}
		return live[i].addr < live[j].addr
	})
	chosen := append([]candidate(nil), live[:replicationFactor]...)
	s.rw.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	placed := make([]string, 0, replicationFactor)
	for _, c := range chosen {
		conn, err := grpc.NewClient(c.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		resp, err := proto.NewChunkServerServiceClient(conn).CreateChunk(ctx, &proto.CreateChunkRequest{ChunkHandle: chunkHandle})
		conn.Close()
		if err != nil {
			return err
		}
		if resp.GetStatus() != proto.Status_OK {
			return errors.New("chunkserver rejected create")
		}
		placed = append(placed, c.addr)
	}

	s.rw.Lock()
	defer s.rw.Unlock()
	if s.chunkServers[chunkHandle] == nil {
		s.chunkServers[chunkHandle] = make(map[string]struct{})
	}
	for _, addr := range placed {
		s.chunkServers[chunkHandle][addr] = struct{}{}
		if s.serverChunks[addr] == nil {
			s.serverChunks[addr] = make(map[uint64]struct{})
		}
		s.serverChunks[addr][chunkHandle] = struct{}{}
	}
	return nil
}
