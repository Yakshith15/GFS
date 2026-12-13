package server

import (
	"github.com/Yakshith15/GFS/internal/chunkserver/storage"
	"github.com/Yakshith15/GFS/proto"
)

type Server struct {
	proto.UnimplementedChunkServerServiceServer
	store *storage.Store
}

func New(store *storage.Store) *Server {
	return &Server{store: store}
}
