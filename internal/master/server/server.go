package server

import (
	"context"
	"time"

	"github.com/Yakshith15/GFS/internal/master/metadata"
)

type Server struct {
	cfg   metadata.Config
	store *metadata.MetadataStore
}

func New(cfg metadata.Config, store *metadata.MetadataStore) *Server {
	return &Server{cfg: cfg, store: store}
}

func (s *Server) RunDeadServerChecker(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.store.MarkDeadServers(now)
		}
	}
}
