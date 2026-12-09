package metadata

import (
	"errors"
	"fmt"
	"time"
)

var ErrInvalidConfig = errors.New("invalid config")

type Config struct {
	ReplicationFactor    int
	MaxChunksPerFile     uint64
	HeartbeatInterval    time.Duration
	MissedHeartbeatLimit int
	CreateChunkTimeout   time.Duration
	StartupGracePeriod   time.Duration
}

func DefaultConfig() Config {
	return Config{
		ReplicationFactor:    3,
		MaxChunksPerFile:     50,
		HeartbeatInterval:    30 * time.Second,
		MissedHeartbeatLimit: 3,
		CreateChunkTimeout:   5 * time.Second,
		StartupGracePeriod:   30 * time.Second,
	}
}

func (c Config) Validate() error {
	if c.ReplicationFactor < 1 {
		return fmt.Errorf("%w: ReplicationFactor must be >= 1, got %d", ErrInvalidConfig, c.ReplicationFactor)
	}
	if c.MaxChunksPerFile < 1 {
		return fmt.Errorf("%w: MaxChunksPerFile must be >= 1, got %d", ErrInvalidConfig, c.MaxChunksPerFile)
	}
	if c.HeartbeatInterval <= 0 {
		return fmt.Errorf("%w: HeartbeatInterval must be > 0, got %v", ErrInvalidConfig, c.HeartbeatInterval)
	}
	if c.MissedHeartbeatLimit < 1 {
		return fmt.Errorf("%w: MissedHeartbeatLimit must be >= 1, got %d", ErrInvalidConfig, c.MissedHeartbeatLimit)
	}
	if c.CreateChunkTimeout <= 0 {
		return fmt.Errorf("%w: CreateChunkTimeout must be > 0, got %v", ErrInvalidConfig, c.CreateChunkTimeout)
	}
	if c.StartupGracePeriod < 0 {
		return fmt.Errorf("%w: StartupGracePeriod must be >= 0, got %v", ErrInvalidConfig, c.StartupGracePeriod)
	}
	return nil
}
