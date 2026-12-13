package client

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/Yakshith15/GFS/internal/common"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errNoReplicas = errors.New("no replicas")

func (c *Client) Read(ctx context.Context, path string, offset, length uint64) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	cs := c.cfg.ChunkSize
	end := offset + length
	first, last := chunkSpan(offset, length, cs)

	locs, err := c.lookup(ctx, path, proto.OperationType_READ, indexRange(first, last))
	if err != nil && status.Code(err) != codes.OutOfRange {
		return nil, err
	}

	out := make([]byte, 0, length)
	for idx := first; idx <= last; idx++ {
		loc, ok := locs[idx]
		if !ok {
			return out, io.EOF
		}
		base := idx * cs
		start := max(offset, base) - base
		stop := min(end, base+cs) - base

		data, short, err := c.readChunk(ctx, path, idx, loc, start, stop)
		out = append(out, data...)
		if err != nil {
			return out, err
		}
		if !short {
			continue
		}
		count, err := c.chunkCount(ctx, path)
		if err != nil {
			return out, err
		}
		if idx+1 >= count {
			return out, io.EOF
		}
		out = append(out, make([]byte, stop-start-uint64(len(data)))...)
	}
	return out, nil
}

func (c *Client) readChunk(ctx context.Context, path string, idx uint64, loc location, start, stop uint64) ([]byte, bool, error) {
	out := make([]byte, 0, stop-start)
	for off := start; off < stop; {
		n := min(common.MaxPieceSize, stop-off)
		var piece []byte
		var err error
		loc, piece, err = c.readPiece(ctx, path, idx, loc, off, n)
		if err != nil {
			return out, false, err
		}
		out = append(out, piece...)
		if uint64(len(piece)) < n {
			return out, true, nil
		}
		off += n
	}
	return out, false, nil
}

func (c *Client) readPiece(ctx context.Context, path string, idx uint64, loc location, off, n uint64) (location, []byte, error) {
	lastErr := errNoReplicas
	for round := 0; round < 2; round++ {
		if round == 1 {
			c.invalidate(path, idx)
			locs, err := c.lookup(ctx, path, proto.OperationType_READ, []uint64{idx})
			if err != nil {
				return loc, nil, err
			}
			fresh, ok := locs[idx]
			if !ok {
				break
			}
			loc = fresh
		}
		for _, addr := range loc.addrs {
			data, err := c.readFrom(ctx, addr, loc.handle, off, n)
			if err == nil {
				return loc, data, nil
			}
			switch status.Code(err) {
			case codes.OutOfRange:
				return loc, []byte{}, nil
			case codes.InvalidArgument:
				return loc, nil, err
			case codes.NotFound:
				c.invalidate(path, idx)
			}
			lastErr = err
		}
	}
	return loc, nil, fmt.Errorf("read chunk %d of %s: every replica failed: %w", idx, path, lastErr)
}

func (c *Client) readFrom(ctx context.Context, addr string, handle, off, n uint64) ([]byte, error) {
	cs, err := c.chunkServer(addr)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()
	resp, err := cs.ReadChunk(callCtx, &proto.ReadChunkRequest{ChunkHandle: handle, Offset: off, Length: n})
	if err != nil {
		return nil, err
	}
	return resp.GetData(), nil
}
