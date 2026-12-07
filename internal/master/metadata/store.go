package metadata

import (
	"errors"
	"sort"
	"sync"
	"time"
)

var ErrFileExists = errors.New("file already exists")

type serverInfo struct {
	lastSeen time.Time
	alive    bool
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
