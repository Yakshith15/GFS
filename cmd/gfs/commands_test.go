package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type write struct {
	offset uint64
	size   int
}

type fakeFS struct {
	files   map[string][]byte
	writes  []write
	readErr error
}

func newFakeFS() *fakeFS {
	return &fakeFS{files: make(map[string][]byte)}
}

func (f *fakeFS) Create(ctx context.Context, path string) error {
	if _, ok := f.files[path]; ok {
		return errors.New("file already exists")
	}
	f.files[path] = nil
	return nil
}

func (f *fakeFS) Write(ctx context.Context, path string, offset uint64, data []byte) (int, error) {
	cur := f.files[path]
	if need := int(offset) + len(data); need > len(cur) {
		cur = append(cur, make([]byte, need-len(cur))...)
	}
	copy(cur[offset:], data)
	f.files[path] = cur
	f.writes = append(f.writes, write{offset, len(data)})
	return len(data), nil
}

func (f *fakeFS) Read(ctx context.Context, path string, offset, length uint64) ([]byte, error) {
	if f.readErr != nil {
		return nil, f.readErr
	}
	data, ok := f.files[path]
	if !ok {
		return nil, errors.New("file not found")
	}
	if offset >= uint64(len(data)) {
		return []byte{}, io.EOF
	}
	end := offset + length
	if end > uint64(len(data)) {
		return slices.Clone(data[offset:]), io.EOF
	}
	return slices.Clone(data[offset:end]), nil
}

func (f *fakeFS) List(ctx context.Context) ([]string, error) {
	names := make([]string, 0, len(f.files))
	for name := range f.files {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}

func writeLocal(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "local")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func dirEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestPutStreamsOneChunkAtATime(t *testing.T) {
	fs := newFakeFS()
	data := make([]byte, 25)
	for i := range data {
		data[i] = byte(rand.IntN(256))
	}
	local := writeLocal(t, data)

	var out bytes.Buffer
	if err := put(t.Context(), fs, 10, local, "/f", &out); err != nil {
		t.Fatalf("put: %v", err)
	}
	if !bytes.Equal(fs.files["/f"], data) {
		t.Fatal("stored data differs from local file")
	}
	if want := []write{{0, 10}, {10, 10}, {20, 5}}; !slices.Equal(fs.writes, want) {
		t.Fatalf("writes = %v, want %v", fs.writes, want)
	}
	if !strings.Contains(out.String(), "25 bytes") {
		t.Fatalf("output = %q", out.String())
	}
}

func TestPutEmptyFileCreatesOnly(t *testing.T) {
	fs := newFakeFS()
	if err := put(t.Context(), fs, 10, writeLocal(t, nil), "/empty", io.Discard); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, ok := fs.files["/empty"]; !ok || len(fs.writes) != 0 {
		t.Fatalf("exists=%v writes=%v; want created, no writes", ok, fs.writes)
	}
}

func TestPutExistingRemoteFails(t *testing.T) {
	fs := newFakeFS()
	fs.files["/f"] = []byte("old")
	if err := put(t.Context(), fs, 10, writeLocal(t, []byte("new")), "/f", io.Discard); err == nil {
		t.Fatal("put over existing file succeeded")
	}
	if len(fs.writes) != 0 || string(fs.files["/f"]) != "old" {
		t.Fatal("existing remote file was written")
	}
}

func TestPutMissingLocalFails(t *testing.T) {
	fs := newFakeFS()
	if err := put(t.Context(), fs, 10, filepath.Join(t.TempDir(), "nope"), "/f", io.Discard); err == nil {
		t.Fatal("put of missing local file succeeded")
	}
	if _, ok := fs.files["/f"]; ok {
		t.Fatal("remote file created for missing local file")
	}
}

func TestGetOverwritesLocalAndLeavesNoTemp(t *testing.T) {
	fs := newFakeFS()
	fs.files["/f"] = []byte("hello from gfs, longer than one read")
	local := writeLocal(t, []byte("old contents"))

	if err := get(t.Context(), fs, 8, "/f", local, io.Discard); err != nil {
		t.Fatalf("get: %v", err)
	}
	got, _ := os.ReadFile(local)
	if string(got) != string(fs.files["/f"]) {
		t.Fatalf("local = %q", got)
	}
	if names := dirEntries(t, filepath.Dir(local)); !slices.Equal(names, []string{"local"}) {
		t.Fatalf("dir = %v, want only local", names)
	}
}

func TestGetFailureKeepsOldLocalFile(t *testing.T) {
	fs := newFakeFS()
	fs.files["/f"] = []byte("data")
	fs.readErr = errors.New("chunkserver down")
	local := writeLocal(t, []byte("old contents"))

	if err := get(t.Context(), fs, 8, "/f", local, io.Discard); err == nil {
		t.Fatal("get succeeded with failing reads")
	}
	if got, _ := os.ReadFile(local); string(got) != "old contents" {
		t.Fatalf("local = %q, want old contents untouched", got)
	}
	if names := dirEntries(t, filepath.Dir(local)); !slices.Equal(names, []string{"local"}) {
		t.Fatalf("dir = %v, want no temp file left", names)
	}
}

func TestGetEmptyFile(t *testing.T) {
	fs := newFakeFS()
	fs.files["/empty"] = nil
	local := filepath.Join(t.TempDir(), "out")

	if err := get(t.Context(), fs, 8, "/empty", local, io.Discard); err != nil {
		t.Fatalf("get: %v", err)
	}
	if info, err := os.Stat(local); err != nil || info.Size() != 0 {
		t.Fatalf("local file: %v, %v; want empty file", info, err)
	}
}

func TestLs(t *testing.T) {
	fs := newFakeFS()
	fs.files["/b"] = nil
	fs.files["/a"] = nil
	var out bytes.Buffer
	if err := ls(t.Context(), fs, &out); err != nil {
		t.Fatalf("ls: %v", err)
	}
	if out.String() != "/a\n/b\n" {
		t.Fatalf("output = %q", out.String())
	}
}

func TestRunUsageErrors(t *testing.T) {
	tests := [][]string{
		{},
		{"rm", "/f"},
		{"put", "only-one"},
		{"ls", "extra"},
		{"-bogus-flag", "ls"},
	}
	for _, args := range tests {
		var stderr bytes.Buffer
		if code := run(t.Context(), args, io.Discard, &stderr); code != 2 {
			t.Fatalf("run(%v) = %d, want 2", args, code)
		}
		if !strings.Contains(stderr.String(), "usage:") {
			t.Fatalf("run(%v) stderr has no usage: %q", args, stderr.String())
		}
	}
}

func TestRunInvalidChunkSize(t *testing.T) {
	var stderr bytes.Buffer
	if code := run(t.Context(), []string{"-chunk-size", "0", "ls"}, io.Discard, &stderr); code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "ChunkSize") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}
