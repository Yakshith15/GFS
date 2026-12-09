package metadata

import "time"

type Config struct {
	ReplicationFactor    int
	MaxChunksPerFile     uint64
	HeartbeatInterval    time.Duration
	MissedHeartbeatLimit int
}

func DefaultConfig() Config {
	return Config{
		ReplicationFactor:    3,
		MaxChunksPerFile:     50,
		HeartbeatInterval:    30 * time.Second,
		MissedHeartbeatLimit: 3,
	}
}
