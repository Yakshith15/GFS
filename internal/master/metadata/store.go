package metadata

import (
	"errors"
	"sort"
	"sync"
	"time"
)

// ErrFileExists is returned by CreateFile when the path is already taken.
var ErrFileExists = errors.New("file already exists")

// serverInfo is what the master tracks about one chunkserver.
type serverInfo struct {
	lastSeen time.Time
	alive    bool
}

// MetadataStore is the master's in-memory state. It is plain Go: proto types
// are converted to and from it at the gRPC layer, not stored here.
//
// Chunkservers are identified by their listening address.
// All fields are guarded by rw. The two location maps (chunkServers and
// serverChunks) must always be updated together, under the same lock.
type MetadataStore struct {
	rw sync.RWMutex

	// nextHandle is the next chunk handle to hand out. It starts at 1, so the
	// proto3 zero value (0) never names a real chunk.
	nextHandle uint64

	// fileChunks maps a file path to its chunk handles, in file order:
	// index i is the file's i-th chunk.
	fileChunks map[string][]uint64

	// chunkServers maps a chunk handle to the set of server addresses holding it.
	chunkServers map[uint64]map[string]struct{}

	// serverChunks maps a server address to the set of chunk handles it holds.
	serverChunks map[string]map[uint64]struct{}

	// servers maps a server address to its heartbeat state.
	servers map[string]*serverInfo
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

// CreateFile adds an empty file with no chunks. It returns ErrFileExists if
// the path is already taken.
func (s *MetadataStore) CreateFile(filePath string) error {
	s.rw.Lock()
	defer s.rw.Unlock()

	if _, exists := s.fileChunks[filePath]; exists {
		return ErrFileExists
	}

	s.fileChunks[filePath] = []uint64{}
	return nil
}

// GetFiles returns every file path, sorted.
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
