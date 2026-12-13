package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

const testChunkSize = 16

func newTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := New(dir, testChunkSize)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, dir
}

func mustCreate(t *testing.T, s *Store, handle uint64) {
	t.Helper()
	if err := s.CreateChunk(handle); err != nil {
		t.Fatalf("CreateChunk(%d): %v", handle, err)
	}
}

func mustWrite(t *testing.T, s *Store, handle, offset uint64, data string) {
	t.Helper()
	if err := s.WriteChunk(handle, offset, []byte(data)); err != nil {
		t.Fatalf("WriteChunk(%d, %d): %v", handle, offset, err)
	}
}

func TestNewRejectsZeroChunkSize(t *testing.T) {
	if _, err := New(t.TempDir(), 0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("New(0) = %v, want ErrInvalidArgument", err)
	}
}

func TestNewCreatesMissingDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "gfs")
	if _, err := New(dir, testChunkSize); err != nil {
		t.Fatalf("New: %v", err)
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		t.Fatalf("data dir not created: %v", err)
	}
}

func TestNewScansExistingChunks(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"7", "34", "foo", "34.tmp", ".DS_Store"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "99"), 0o755); err != nil {
		t.Fatal(err)
	}

	s, err := New(dir, testChunkSize)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got, want := s.Handles(), []uint64{7, 34}; !slices.Equal(got, want) {
		t.Fatalf("Handles() = %v, want %v", got, want)
	}
}

func TestCreateChunkMakesEmptyFile(t *testing.T) {
	s, dir := newTestStore(t)
	mustCreate(t, s, 34)

	info, err := os.Stat(filepath.Join(dir, "34"))
	if err != nil {
		t.Fatalf("chunk file: %v", err)
	}
	if info.Size() != 0 {
		t.Fatalf("size = %d, want 0", info.Size())
	}
	if got := s.Handles(); !slices.Equal(got, []uint64{34}) {
		t.Fatalf("Handles() = %v, want [34]", got)
	}
}

func TestCreateChunkTwiceFails(t *testing.T) {
	s, _ := newTestStore(t)
	mustCreate(t, s, 1)
	if err := s.CreateChunk(1); !errors.Is(err, ErrChunkExists) {
		t.Fatalf("second CreateChunk = %v, want ErrChunkExists", err)
	}
}

func TestChunksSurviveRestart(t *testing.T) {
	s, dir := newTestStore(t)
	mustCreate(t, s, 5)
	mustWrite(t, s, 5, 0, "hello")

	s2, err := New(dir, testChunkSize)
	if err != nil {
		t.Fatalf("New after restart: %v", err)
	}
	got, err := s2.ReadChunk(5, 0, 5)
	if err != nil || string(got) != "hello" {
		t.Fatalf("read after restart = %q, %v; want hello", got, err)
	}
}

func TestReadEmptyChunk(t *testing.T) {
	s, _ := newTestStore(t)
	mustCreate(t, s, 1)

	got, err := s.ReadChunk(1, 0, 10)
	if err != nil || len(got) != 0 {
		t.Fatalf("read empty at 0 = %q, %v; want empty, nil", got, err)
	}
	if _, err := s.ReadChunk(1, 1, 10); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("read empty at 1 = %v, want ErrOutOfRange", err)
	}
}

func TestReadShortAtEOF(t *testing.T) {
	s, _ := newTestStore(t)
	mustCreate(t, s, 1)
	mustWrite(t, s, 1, 0, "abcdef")

	got, err := s.ReadChunk(1, 2, 10)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != "cdef" {
		t.Fatalf("read = %q, want cdef", got)
	}
}

func TestReadAtOrPastEndOfNonEmptyChunk(t *testing.T) {
	s, _ := newTestStore(t)
	mustCreate(t, s, 1)
	mustWrite(t, s, 1, 0, "abc")

	for _, offset := range []uint64{3, 4, 15} {
		if _, err := s.ReadChunk(1, offset, 1); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("read at %d = %v, want ErrOutOfRange", offset, err)
		}
	}
}

func TestReadLengthOverChunkSize(t *testing.T) {
	s, _ := newTestStore(t)
	mustCreate(t, s, 1)
	if _, err := s.ReadChunk(1, 0, testChunkSize+1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("read = %v, want ErrInvalidArgument", err)
	}
	if _, err := s.ReadChunk(1, 0, testChunkSize); err != nil {
		t.Fatalf("read of exactly chunk size: %v", err)
	}
}

func TestReadWriteUnknownChunk(t *testing.T) {
	s, _ := newTestStore(t)
	if _, err := s.ReadChunk(9, 0, 1); !errors.Is(err, ErrChunkNotFound) {
		t.Fatalf("read = %v, want ErrChunkNotFound", err)
	}
	if err := s.WriteChunk(9, 0, []byte("x")); !errors.Is(err, ErrChunkNotFound) {
		t.Fatalf("write = %v, want ErrChunkNotFound", err)
	}
}

func TestWriteAppendsAndOverwrites(t *testing.T) {
	s, _ := newTestStore(t)
	mustCreate(t, s, 1)
	mustWrite(t, s, 1, 0, "hello")
	mustWrite(t, s, 1, 5, "world")
	mustWrite(t, s, 1, 0, "J")

	got, err := s.ReadChunk(1, 0, testChunkSize)
	if err != nil || string(got) != "Jelloworld" {
		t.Fatalf("read = %q, %v; want Jelloworld", got, err)
	}
}

func TestWritePastEOFFails(t *testing.T) {
	s, _ := newTestStore(t)
	mustCreate(t, s, 1)
	mustWrite(t, s, 1, 0, "abc")

	if err := s.WriteChunk(1, 4, []byte("x")); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("write past EOF = %v, want ErrInvalidArgument", err)
	}
}

func TestWritePastChunkSizeFails(t *testing.T) {
	s, _ := newTestStore(t)
	mustCreate(t, s, 1)

	full := bytes.Repeat([]byte("x"), testChunkSize)
	if err := s.WriteChunk(1, 0, append(full, 'y')); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("oversized write = %v, want ErrInvalidArgument", err)
	}
	if err := s.WriteChunk(1, 0, full); err != nil {
		t.Fatalf("write of exactly chunk size: %v", err)
	}
	if err := s.WriteChunk(1, testChunkSize, []byte("y")); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("write at chunk size = %v, want ErrInvalidArgument", err)
	}
}

func TestConcurrentWritesToDifferentChunks(t *testing.T) {
	s, _ := newTestStore(t)
	var wg sync.WaitGroup
	for h := uint64(1); h <= 8; h++ {
		mustCreate(t, s, h)
		wg.Go(func() {
			for i := range uint64(testChunkSize) {
				if err := s.WriteChunk(h, i, []byte{byte(h)}); err != nil {
					t.Errorf("write %d at %d: %v", h, i, err)
					return
				}
			}
		})
	}
	wg.Wait()

	for h := uint64(1); h <= 8; h++ {
		got, err := s.ReadChunk(h, 0, testChunkSize)
		if err != nil {
			t.Fatalf("read %d: %v", h, err)
		}
		if !bytes.Equal(got, bytes.Repeat([]byte{byte(h)}, testChunkSize)) {
			t.Fatalf("chunk %d = %v", h, got)
		}
	}
}
