package chunkclient

import (
	"context"
	"errors"
	"sync"

	"github.com/Yakshith15/GFS/internal/master/metadata"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var ErrCreateRejected = errors.New("chunkserver rejected create")

var _ metadata.ChunkServerClient = (*Client)(nil)

type Client struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func New() *Client {
	return &Client{conns: make(map[string]*grpc.ClientConn)}
}

func (c *Client) CreateChunk(ctx context.Context, addr string, handle uint64) error {
	conn, err := c.conn(addr)
	if err != nil {
		return err
	}
	resp, err := proto.NewChunkServerServiceClient(conn).CreateChunk(ctx, &proto.CreateChunkRequest{ChunkHandle: handle})
	if err != nil {
		return err
	}
	if resp.GetStatus() != proto.Status_OK {
		return ErrCreateRejected
	}
	return nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	for addr, conn := range c.conns {
		errs = append(errs, conn.Close())
		delete(c.conns, addr)
	}
	return errors.Join(errs...)
}

func (c *Client) conn(addr string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.conns[addr]; ok {
		return conn, nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	c.conns[addr] = conn
	return conn, nil
}
