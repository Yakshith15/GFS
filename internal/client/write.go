package client

import (
	"context"
	"fmt"
	"sync"

	"github.com/Yakshith15/GFS/internal/common"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (c *Client) Write(ctx context.Context, path string, offset uint64, data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}
	cs := c.cfg.ChunkSize
	end := offset + uint64(len(data))
	first, last := chunkSpan(offset, uint64(len(data)), cs)

	locs, err := c.lookup(ctx, path, proto.OperationType_WRITE, indexRange(first, last))
	if err != nil {
		return 0, err
	}

	written := 0
	for idx := first; idx <= last; idx++ {
		loc, ok := locs[idx]
		if !ok {
			return written, fmt.Errorf("master returned no location for chunk %d of %s", idx, path)
		}
		base := idx * cs
		start := max(offset, base) - base
		stop := min(end, base+cs) - base

		for off := start; off < stop; {
			n := min(common.MaxPieceSize, stop-off)
			from := base + off - offset
			if err := c.writePiece(ctx, path, idx, loc, off, data[from:from+n]); err != nil {
				return written, err
			}
			written += int(n)
			off += n
		}
	}
	return written, nil
}

func (c *Client) writePiece(ctx context.Context, path string, idx uint64, loc location, off uint64, piece []byte) error {
	errs := make([]error, len(loc.addrs))
	var wg sync.WaitGroup
	for i, addr := range loc.addrs {
		wg.Go(func() {
			errs[i] = c.writeTo(ctx, addr, loc.handle, off, piece)
		})
	}
	wg.Wait()

	var firstErr error
	for i, err := range errs {
		if err == nil {
			continue
		}
		if status.Code(err) == codes.NotFound {
			c.invalidate(path, idx)
		}
		if firstErr == nil {
			firstErr = fmt.Errorf("write chunk %d of %s to %s: %w", idx, path, loc.addrs[i], err)
		}
	}
	return firstErr
}

func (c *Client) writeTo(ctx context.Context, addr string, handle, off uint64, piece []byte) error {
	cs, err := c.chunkServer(addr)
	if err != nil {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()
	_, err = cs.WriteChunk(callCtx, &proto.WriteChunkRequest{ChunkHandle: handle, Offset: off, Data: piece})
	return err
}
