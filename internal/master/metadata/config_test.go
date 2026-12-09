package metadata

import (
	"errors"
	"testing"
)

func TestDefaultConfigIsValid(t *testing.T) {
	if err := DefaultConfig().Validate(); err != nil {
		t.Fatalf("DefaultConfig().Validate() = %v", err)
	}
}

func TestConfigValidateRejects(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{name: "replication factor 0", mutate: func(c *Config) { c.ReplicationFactor = 0 }},
		{name: "replication factor negative", mutate: func(c *Config) { c.ReplicationFactor = -1 }},
		{name: "max chunks 0", mutate: func(c *Config) { c.MaxChunksPerFile = 0 }},
		{name: "heartbeat interval 0", mutate: func(c *Config) { c.HeartbeatInterval = 0 }},
		{name: "heartbeat interval negative", mutate: func(c *Config) { c.HeartbeatInterval = -1 }},
		{name: "missed limit 0", mutate: func(c *Config) { c.MissedHeartbeatLimit = 0 }},
		{name: "create timeout 0", mutate: func(c *Config) { c.CreateChunkTimeout = 0 }},
		{name: "create timeout negative", mutate: func(c *Config) { c.CreateChunkTimeout = -1 }},
		{name: "startup grace negative", mutate: func(c *Config) { c.StartupGracePeriod = -1 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.mutate(&cfg)
			if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Validate() = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestNewMetadataStoreRejectsBadConfig(t *testing.T) {
	cfg := DefaultConfig()
	cfg.HeartbeatInterval = 0

	s, err := NewMetadataStore(cfg, newFakeChunkServers())
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("err = %v, want ErrInvalidConfig", err)
	}
	if s != nil {
		t.Fatal("got a store for an invalid config")
	}
}

func TestConfigZeroStartupGraceIsValid(t *testing.T) {
	cfg := DefaultConfig()
	cfg.StartupGracePeriod = 0
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
}
