package server

import (
	"context"
	"errors"

	"github.com/Yakshith15/GFS/internal/chunkserver/storage"
	"github.com/Yakshith15/GFS/internal/common"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) CreateChunk(ctx context.Context, req *proto.CreateChunkRequest) (*proto.CreateChunkResponse, error) {
	if err := s.store.CreateChunk(req.GetChunkHandle()); err != nil {
		return nil, toStatus(err)
	}
	return &proto.CreateChunkResponse{}, nil
}

func (s *Server) WriteChunk(ctx context.Context, req *proto.WriteChunkRequest) (*proto.WriteChunkResponse, error) {
	if n := uint64(len(req.GetData())); n > common.MaxPieceSize {
		return nil, status.Errorf(codes.InvalidArgument, "write of %d bytes exceeds max piece size %d", n, common.MaxPieceSize)
	}
	if err := s.store.WriteChunk(req.GetChunkHandle(), req.GetOffset(), req.GetData()); err != nil {
		return nil, toStatus(err)
	}
	return &proto.WriteChunkResponse{}, nil
}

func (s *Server) ReadChunk(ctx context.Context, req *proto.ReadChunkRequest) (*proto.ReadChunkResponse, error) {
	if req.GetLength() > common.MaxPieceSize {
		return nil, status.Errorf(codes.InvalidArgument, "read of %d bytes exceeds max piece size %d", req.GetLength(), common.MaxPieceSize)
	}
	data, err := s.store.ReadChunk(req.GetChunkHandle(), req.GetOffset(), req.GetLength())
	if err != nil {
		return nil, toStatus(err)
	}
	return &proto.ReadChunkResponse{Data: data}, nil
}

func toStatus(err error) error {
	code := codes.Internal
	switch {
	case errors.Is(err, storage.ErrChunkExists):
		code = codes.AlreadyExists
	case errors.Is(err, storage.ErrChunkNotFound):
		code = codes.NotFound
	case errors.Is(err, storage.ErrOutOfRange):
		code = codes.OutOfRange
	case errors.Is(err, storage.ErrInvalidArgument):
		code = codes.InvalidArgument
	}
	return status.Error(code, err.Error())
}
