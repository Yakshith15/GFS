package server

import (
	"context"
	"time"

	"github.com/Yakshith15/GFS/internal/master/metadata"
	"github.com/Yakshith15/GFS/proto"
)

type Server struct {
	proto.UnimplementedMasterServiceServer
	store *metadata.MetadataStore
}

func New(store *metadata.MetadataStore) *Server {
	return &Server{store: store}
}

func (s *Server) RunDeadServerChecker(ctx context.Context) {
	ticker := time.NewTicker(s.store.Config().HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.store.MarkDeadServers(ctx, now)
		}
	}
}
