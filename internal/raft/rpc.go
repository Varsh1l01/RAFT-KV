package raft

import (
	"context"
	"net"

	pb "github.com/yourname/raft-kv/proto/raftpb"
	"google.golang.org/grpc"
)

// MaxRPCMessageSize bounds a single Raft RPC (an InstallSnapshot holds the
// entire snapshot).
const MaxRPCMessageSize = 512 << 20 // 512 MiB

// Server wraps a Raft node and exposes it as a gRPC service.
type Server struct {
	pb.UnimplementedRaftServiceServer
	rf *Raft
}

func NewServer(rf *Raft) *Server {
	return &Server{rf: rf}
}

func (s *Server) RequestVote(ctx context.Context, args *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	return s.rf.RequestVote(ctx, args)
}

func (s *Server) AppendEntries(ctx context.Context, args *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	return s.rf.AppendEntries(ctx, args)
}

func (s *Server) InstallSnapshot(ctx context.Context, args *pb.InstallSnapshotArgs) (*pb.InstallSnapshotReply, error) {
	return s.rf.InstallSnapshot(ctx, args)
}

// ListenAndServe starts a gRPC server on addr and blocks until the server stops.
func (s *Server) ListenAndServe(addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	// InstallSnapshot carries the whole snapshot in one message, so lift gRPC's
	// 4 MB default receive limit.
	grpcServer := grpc.NewServer(grpc.MaxRecvMsgSize(MaxRPCMessageSize))
	pb.RegisterRaftServiceServer(grpcServer, s)
	return grpcServer.Serve(lis)
}
