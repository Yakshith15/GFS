package server

import (
	"context"
	"errors"

	"github.com/Yakshith15/GFS/internal/master/metadata"
	"github.com/Yakshith15/GFS/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) CreateFile(ctx context.Context, req *proto.CreateFileRequest) (*proto.CreateFileResponse, error) {
	if err := s.store.CreateFile(ctx, req.GetFilePath()); err != nil {
		return nil, toStatus(err)
	}
	return &proto.CreateFileResponse{}, nil
}

func (s *Server) GetFiles(ctx context.Context, req *proto.GetFilesRequest) (*proto.GetFilesResponse, error) {
	return &proto.GetFilesResponse{FilePaths: s.store.GetFiles(ctx)}, nil
}

func (s *Server) GetChunkAddresses(ctx context.Context, req *proto.GetChunkAddressesRequest) (*proto.GetChunkAddressesResponse, error) {
	var (
		infos []metadata.ChunkInfo
		count uint64
		err   error
	)
	switch req.GetType() {
	case proto.OperationType_READ:
		infos, count, err = s.store.GetChunksForRead(ctx, req.GetFilePath(), req.GetIndexes())
	case proto.OperationType_WRITE:
		infos, count, err = s.store.GetChunksForWrite(ctx, req.GetFilePath(), req.GetIndexes())
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown operation type %v", req.GetType())
	}
	if err != nil {
		return nil, toStatus(err)
	}

	details := make([]*proto.ChunkDetails, 0, len(infos))
	for _, info := range infos {
		details = append(details, &proto.ChunkDetails{
			Index:          info.Index,
			ChunkHandle:    info.Handle,
			ChunkAddresses: info.Addresses,
		})
	}
	return &proto.GetChunkAddressesResponse{ChunkCount: count, ChunkDetails: details}, nil
}

func (s *Server) HeartBeat(ctx context.Context, req *proto.HeartBeatRequest) (*proto.HeartBeatResponse, error) {
	if err := s.store.Heartbeat(ctx, req.GetChunkServerAddress(), req.GetChunkHandles()); err != nil {
		return nil, toStatus(err)
	}
	return &proto.HeartBeatResponse{}, nil
}

func toStatus(err error) error {
	code := codes.Internal
	switch {
	case errors.Is(err, metadata.ErrFileExists):
		code = codes.AlreadyExists
	case errors.Is(err, metadata.ErrFileNotFound):
		code = codes.NotFound
	case errors.Is(err, metadata.ErrChunkNotFound):
		code = codes.OutOfRange
	case errors.Is(err, metadata.ErrInvalidPath),
		errors.Is(err, metadata.ErrInvalidIndex),
		errors.Is(err, metadata.ErrInvalidAddress):
		code = codes.InvalidArgument
	case errors.Is(err, metadata.ErrNotEnoughServers),
		errors.Is(err, metadata.ErrWarmingUp):
		code = codes.Unavailable
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	}
	return status.Error(code, err.Error())
}
