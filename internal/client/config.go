package client

import (
	"errors"
	"fmt"
	"time"

	"github.com/Yakshith15/GFS/internal/common"
)

var ErrInvalidConfig = errors.New("invalid client config")

type Config struct {
	MasterAddr     string
	ChunkSize      uint64
	CacheTTL       time.Duration
	RPCTimeout     time.Duration
	MaxAttempts    int
	InitialBackoff time.Duration
}

func DefaultConfig(masterAddr string) Config {
	return Config{
		MasterAddr:     masterAddr,
		ChunkSize:      common.DefaultChunkSize,
		CacheTTL:       time.Minute,
		RPCTimeout:     10 * time.Second,
		MaxAttempts:    5,
		InitialBackoff: 500 * time.Millisecond,
	}
}

func (c Config) Validate() error {
	if c.MasterAddr == "" {
		return fmt.Errorf("%w: master address is required", ErrInvalidConfig)
	}
	if c.ChunkSize == 0 {
		return fmt.Errorf("%w: ChunkSize must be > 0", ErrInvalidConfig)
	}
	if c.CacheTTL <= 0 {
		return fmt.Errorf("%w: CacheTTL must be > 0, got %v", ErrInvalidConfig, c.CacheTTL)
	}
	if c.RPCTimeout <= 0 {
		return fmt.Errorf("%w: RPCTimeout must be > 0, got %v", ErrInvalidConfig, c.RPCTimeout)
	}
	if c.MaxAttempts < 1 {
		return fmt.Errorf("%w: MaxAttempts must be >= 1, got %d", ErrInvalidConfig, c.MaxAttempts)
	}
	if c.InitialBackoff <= 0 {
		return fmt.Errorf("%w: InitialBackoff must be > 0, got %v", ErrInvalidConfig, c.InitialBackoff)
	}
	return nil
}
