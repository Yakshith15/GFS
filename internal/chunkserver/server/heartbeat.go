package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/Yakshith15/GFS/proto"
)

var ErrInvalidHeartbeatConfig = errors.New("invalid heartbeat config")

type HeartbeatConfig struct {
	MasterAddr    string
	AdvertiseAddr string
	Interval      time.Duration
	Timeout       time.Duration
}

func DefaultHeartbeatConfig() HeartbeatConfig {
	return HeartbeatConfig{
		Interval: 30 * time.Second,
		Timeout:  5 * time.Second,
	}
}

func (c HeartbeatConfig) Validate() error {
	if c.MasterAddr == "" {
		return fmt.Errorf("%w: master address is required", ErrInvalidHeartbeatConfig)
	}
	if c.AdvertiseAddr == "" {
		return fmt.Errorf("%w: advertise address is required", ErrInvalidHeartbeatConfig)
	}
	if c.Interval <= 0 {
		return fmt.Errorf("%w: interval must be > 0, got %v", ErrInvalidHeartbeatConfig, c.Interval)
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("%w: timeout must be > 0, got %v", ErrInvalidHeartbeatConfig, c.Timeout)
	}
	return nil
}

func (s *Server) RunHeartbeat(ctx context.Context, master proto.MasterServiceClient, cfg HeartbeatConfig) {
	s.sendHeartbeat(ctx, master, cfg)

	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sendHeartbeat(ctx, master, cfg)
		}
	}
}

func (s *Server) sendHeartbeat(ctx context.Context, master proto.MasterServiceClient, cfg HeartbeatConfig) {
	callCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()

	_, err := master.HeartBeat(callCtx, &proto.HeartBeatRequest{
		ChunkServerAddress: cfg.AdvertiseAddr,
		ChunkHandles:       s.store.Handles(),
	})
	if err != nil {
		log.Printf("chunkserver: heartbeat to %s failed: %v", cfg.MasterAddr, err)
	}
}
