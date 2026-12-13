package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type location struct {
	handle uint64
	addrs  []string
}

type cacheKey struct {
	path  string
	index uint64
}

type cacheEntry struct {
	loc     location
	expires time.Time
}

type Client struct {
	cfg        Config
	dialOpts   []grpc.DialOption
	masterConn *grpc.ClientConn
	master     proto.MasterServiceClient

	connMu sync.Mutex
	conns  map[string]*grpc.ClientConn

	cacheMu sync.Mutex
	cache   map[cacheKey]cacheEntry
}

func New(cfg Config) (*Client, error) {
	return newClient(cfg)
}

func newClient(cfg Config, extra ...grpc.DialOption) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	dialOpts := append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, extra...)
	masterConn, err := grpc.NewClient(target(cfg.MasterAddr), dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("master client for %s: %w", cfg.MasterAddr, err)
	}
	return &Client{
		cfg:        cfg,
		dialOpts:   dialOpts,
		masterConn: masterConn,
		master:     proto.NewMasterServiceClient(masterConn),
		conns:      make(map[string]*grpc.ClientConn),
		cache:      make(map[cacheKey]cacheEntry),
	}, nil
}

func (c *Client) Close() error {
	c.connMu.Lock()
	defer c.connMu.Unlock()

	errs := []error{c.masterConn.Close()}
	for addr, conn := range c.conns {
		errs = append(errs, conn.Close())
		delete(c.conns, addr)
	}
	return errors.Join(errs...)
}

func (c *Client) Create(ctx context.Context, path string) error {
	return c.callMaster(ctx, func(ctx context.Context) error {
		_, err := c.master.CreateFile(ctx, &proto.CreateFileRequest{FilePath: path})
		return err
	})
}

func (c *Client) List(ctx context.Context) ([]string, error) {
	var files []string
	err := c.callMaster(ctx, func(ctx context.Context) error {
		resp, err := c.master.GetFiles(ctx, &proto.GetFilesRequest{})
		if err != nil {
			return err
		}
		files = resp.GetFilePaths()
		return nil
	})
	return files, err
}

func (c *Client) callMaster(ctx context.Context, call func(context.Context) error) error {
	backoff := c.cfg.InitialBackoff
	for attempt := 1; ; attempt++ {
		callCtx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
		err := call(callCtx)
		cancel()
		if err == nil || status.Code(err) != codes.Unavailable || attempt >= c.cfg.MaxAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
	}
}

func (c *Client) lookup(ctx context.Context, path string, op proto.OperationType, indexes []uint64) (map[uint64]location, error) {
	found := make(map[uint64]location, len(indexes))
	var missing []uint64
	for _, idx := range indexes {
		if loc, ok := c.cached(path, idx); ok {
			found[idx] = loc
		} else {
			missing = append(missing, idx)
		}
	}
	if len(missing) == 0 {
		return found, nil
	}

	var resp *proto.GetChunkAddressesResponse
	err := c.callMaster(ctx, func(ctx context.Context) error {
		r, err := c.master.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{FilePath: path, Type: op, Indexes: missing})
		resp = r
		return err
	})
	if err != nil {
		return found, err
	}
	for _, d := range resp.GetChunkDetails() {
		loc := location{handle: d.GetChunkHandle(), addrs: d.GetChunkAddresses()}
		found[d.GetIndex()] = loc
		c.storeCache(path, d.GetIndex(), loc)
	}
	return found, nil
}

func (c *Client) chunkCount(ctx context.Context, path string) (uint64, error) {
	var count uint64
	err := c.callMaster(ctx, func(ctx context.Context) error {
		resp, err := c.master.GetChunkAddresses(ctx, &proto.GetChunkAddressesRequest{FilePath: path, Type: proto.OperationType_READ})
		if err != nil {
			return err
		}
		count = resp.GetChunkCount()
		return nil
	})
	return count, err
}

func (c *Client) cached(path string, idx uint64) (location, bool) {
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()

	e, ok := c.cache[cacheKey{path, idx}]
	if !ok || time.Now().After(e.expires) {
		return location{}, false
	}
	return e.loc, true
}

func (c *Client) storeCache(path string, idx uint64, loc location) {
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	c.cache[cacheKey{path, idx}] = cacheEntry{loc: loc, expires: time.Now().Add(c.cfg.CacheTTL)}
}

func (c *Client) invalidate(path string, idx uint64) {
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	delete(c.cache, cacheKey{path, idx})
}

func (c *Client) chunkServer(addr string) (proto.ChunkServerServiceClient, error) {
	c.connMu.Lock()
	defer c.connMu.Unlock()

	if conn, ok := c.conns[addr]; ok {
		return proto.NewChunkServerServiceClient(conn), nil
	}
	conn, err := grpc.NewClient(target(addr), c.dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("chunkserver client for %s: %w", addr, err)
	}
	c.conns[addr] = conn
	return proto.NewChunkServerServiceClient(conn), nil
}

func target(addr string) string {
	return "passthrough:///" + addr
}

func chunkSpan(offset, length, chunkSize uint64) (first, last uint64) {
	return offset / chunkSize, (offset + length - 1) / chunkSize
}

func indexRange(first, last uint64) []uint64 {
	out := make([]uint64, 0, last-first+1)
	for i := first; i <= last; i++ {
		out = append(out, i)
	}
	return out
}
