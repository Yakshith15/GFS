package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type fileSystem interface {
	Create(ctx context.Context, path string) error
	Write(ctx context.Context, path string, offset uint64, data []byte) (int, error)
	Read(ctx context.Context, path string, offset, length uint64) ([]byte, error)
	List(ctx context.Context) ([]string, error)
}

func put(ctx context.Context, fs fileSystem, chunkSize uint64, local, remote string, out io.Writer) error {
	f, err := os.Open(local)
	if err != nil {
		return err
	}
	defer f.Close()

	if err := fs.Create(ctx, remote); err != nil {
		return fmt.Errorf("create %s: %w", remote, err)
	}

	buf := make([]byte, chunkSize)
	var offset uint64
	for {
		n, readErr := io.ReadFull(f, buf)
		if n > 0 {
			written, err := fs.Write(ctx, remote, offset, buf[:n])
			if err != nil {
				return fmt.Errorf("write %s at offset %d: %w (%d bytes of the file stored)", remote, offset, err, offset+uint64(written))
			}
			offset += uint64(n)
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			break
		}
		if readErr != nil {
			return fmt.Errorf("read %s: %w", local, readErr)
		}
	}
	fmt.Fprintf(out, "put %s -> %s (%d bytes)\n", local, remote, offset)
	return nil
}

func get(ctx context.Context, fs fileSystem, readSize uint64, remote, local string, out io.Writer) (err error) {
	tmp, err := os.CreateTemp(filepath.Dir(local), "."+filepath.Base(local)+".gfs-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()

	var offset uint64
	for {
		data, readErr := fs.Read(ctx, remote, offset, readSize)
		if len(data) > 0 {
			if _, err := tmp.Write(data); err != nil {
				return fmt.Errorf("write %s: %w", local, err)
			}
			offset += uint64(len(data))
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return fmt.Errorf("read %s at offset %d: %w", remote, offset, readErr)
		}
	}

	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync %s: %w", local, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close %s: %w", local, err)
	}
	if err := os.Rename(tmp.Name(), local); err != nil {
		return err
	}
	fmt.Fprintf(out, "get %s -> %s (%d bytes)\n", remote, local, offset)
	return nil
}

func ls(ctx context.Context, fs fileSystem, out io.Writer) error {
	files, err := fs.List(ctx)
	if err != nil {
		return err
	}
	for _, f := range files {
		fmt.Fprintln(out, f)
	}
	return nil
}
