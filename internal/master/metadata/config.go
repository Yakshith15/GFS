package metadata

import "time"

type Config struct {
	ReplicationFactor    int
	MaxChunksPerFile     uint64
	HeartbeatInterval    time.Duration
	MissedHeartbeatLimit int
	CreateChunkTimeout   time.Duration
}

func DefaultConfig() Config {
	return Config{
		ReplicationFactor:    3,
		MaxChunksPerFile:     50,
		HeartbeatInterval:    30 * time.Second,
		MissedHeartbeatLimit: 3,
		CreateChunkTimeout:   5 * time.Second,
	}
}
