package transport

import (
	"sync"

	raftpb "github.com/yourname/raft-kv/proto/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// maxMessageSize matches raft.MaxRPCMessageSize.
const maxMessageSize = 512 << 20

// Pool manages gRPC connections to Raft peers.
type Pool struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewPool() *Pool {
	return &Pool{conns: make(map[string]*grpc.ClientConn)}
}

func (p *Pool) Dial(addr string) (raftpb.RaftServiceClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if conn, ok := p.conns[addr]; ok {
		return raftpb.NewRaftServiceClient(conn), nil
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// Snapshots travel in a single InstallSnapshot message.
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxMessageSize),
			grpc.MaxCallRecvMsgSize(maxMessageSize)))
	if err != nil {
		return nil, err
	}
	p.conns[addr] = conn
	return raftpb.NewRaftServiceClient(conn), nil
}

func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		conn.Close()
	}
}
