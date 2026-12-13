package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
)

var ErrChunkExists = errors.New("chunk already exists")
var ErrChunkNotFound = errors.New("chunk not found")
var ErrOutOfRange = errors.New("offset out of range")
var ErrInvalidArgument = errors.New("invalid argument")

type chunk struct {
	mu sync.RWMutex
}

type Store struct {
	dir       string
	chunkSize uint64
	mu        sync.RWMutex
	chunks    map[uint64]*chunk
}

func New(dir string, chunkSize uint64) (*Store, error) {
	if chunkSize == 0 {
		return nil, fmt.Errorf("%w: chunk size must be > 0", ErrInvalidArgument)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("scan data dir: %w", err)
	}
	chunks := make(map[uint64]*chunk, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		handle, err := strconv.ParseUint(e.Name(), 10, 64)
		if err != nil {
			continue
		}
		chunks[handle] = &chunk{}
	}
	return &Store{dir: dir, chunkSize: chunkSize, chunks: chunks}, nil
}

func (s *Store) ChunkSize() uint64 {
	return s.chunkSize
}

func (s *Store) Handles() []uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	handles := make([]uint64, 0, len(s.chunks))
	for h := range s.chunks {
		handles = append(handles, h)
	}
	slices.Sort(handles)
	return handles
}

func (s *Store) CreateChunk(handle uint64) error {
	s.mu.RLock()
	_, exists := s.chunks[handle]
	s.mu.RUnlock()
	if exists {
		return ErrChunkExists
	}

	f, err := os.Create(s.path(handle))
	if err != nil {
		return fmt.Errorf("create chunk %d: %w", handle, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("sync chunk %d: %w", handle, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close chunk %d: %w", handle, err)
	}
	if err := syncDir(s.dir); err != nil {
		return fmt.Errorf("sync data dir: %w", err)
	}

	s.mu.Lock()
	s.chunks[handle] = &chunk{}
	s.mu.Unlock()
	return nil
}

func (s *Store) ReadChunk(handle, offset, length uint64) ([]byte, error) {
	if length > s.chunkSize {
		return nil, fmt.Errorf("%w: length %d exceeds chunk size %d", ErrInvalidArgument, length, s.chunkSize)
	}
	c, err := s.lookup(handle)
	if err != nil {
		return nil, err
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	f, err := os.Open(s.path(handle))
	if err != nil {
		return nil, fmt.Errorf("open chunk %d: %w", handle, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat chunk %d: %w", handle, err)
	}
	size := uint64(info.Size())
	if size == 0 && offset == 0 {
		return []byte{}, nil
	}
	if offset >= size {
		return nil, fmt.Errorf("%w: offset %d, chunk size on disk %d", ErrOutOfRange, offset, size)
	}

	buf := make([]byte, min(length, size-offset))
	n, err := f.ReadAt(buf, int64(offset))
	if err != nil && !(errors.Is(err, io.EOF) && n == len(buf)) {
		return nil, fmt.Errorf("read chunk %d: %w", handle, err)
	}
	return buf[:n], nil
}

func (s *Store) WriteChunk(handle, offset uint64, data []byte) error {
	c, err := s.lookup(handle)
	if err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if offset+uint64(len(data)) > s.chunkSize {
		return fmt.Errorf("%w: write of %d bytes at offset %d exceeds chunk size %d", ErrInvalidArgument, len(data), offset, s.chunkSize)
	}

	f, err := os.OpenFile(s.path(handle), os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open chunk %d: %w", handle, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat chunk %d: %w", handle, err)
	}
	if size := uint64(info.Size()); offset > size {
		return fmt.Errorf("%w: offset %d is past end of chunk %d", ErrInvalidArgument, offset, size)
	}

	if _, err := f.WriteAt(data, int64(offset)); err != nil {
		return fmt.Errorf("write chunk %d: %w", handle, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync chunk %d: %w", handle, err)
	}
	return f.Close()
}

func (s *Store) lookup(handle uint64) (*chunk, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	c, ok := s.chunks[handle]
	if !ok {
		return nil, ErrChunkNotFound
	}
	return c, nil
}

func (s *Store) path(handle uint64) string {
	return filepath.Join(s.dir, strconv.FormatUint(handle, 10))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		d.Close()
		return err
	}
	return d.Close()
}
