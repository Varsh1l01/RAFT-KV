package kvserver

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"

	pb "github.com/yourname/raft-kv/proto/kvpb"
)

const (
	clientAttemptTimeout = 3 * time.Second
	clientRetryBackoff   = 10 * time.Millisecond
)

// Client is a smart KV client that tracks the current leader and retries on redirect.
//
// A Client issues one request at a time (calls are serialized by a mutex), which
// the server's per-client sequence-number deduplication relies on. For parallel
// load, create one Client per goroutine.
type Client struct {
	mu       sync.Mutex
	servers  []pb.KVServiceClient
	leader   int
	clientID int32
	seq      int64
}

func NewClient(servers []pb.KVServiceClient) *Client {
	return &Client{
		servers: servers,
		leader:  rand.Intn(len(servers)),
		// Random, so IDs are unique across processes (every CLI invocation is a
		// new process), not just within one. Never 0.
		clientID: rand.Int31n(math.MaxInt32) + 1,
	}
}

func (c *Client) Get(key string) (string, bool, error) {
	var value string
	var found bool
	err := c.do(func(ctx context.Context, srv pb.KVServiceClient, reqID string) (string, error) {
		reply, err := srv.Get(ctx, &pb.GetRequest{Key: key, ClientId: c.clientID, RequestId: reqID})
		if err != nil {
			return "", err
		}
		value, found = reply.Value, reply.Found
		return reply.Error, nil
	})
	return value, found, err
}

func (c *Client) Put(key, value string) error {
	return c.do(func(ctx context.Context, srv pb.KVServiceClient, reqID string) (string, error) {
		reply, err := srv.Put(ctx, &pb.PutRequest{Key: key, Value: value, ClientId: c.clientID, RequestId: reqID})
		if err != nil {
			return "", err
		}
		return reply.Error, nil
	})
}

func (c *Client) Delete(key string) error {
	return c.do(func(ctx context.Context, srv pb.KVServiceClient, reqID string) (string, error) {
		reply, err := srv.Delete(ctx, &pb.DeleteRequest{Key: key, ClientId: c.clientID, RequestId: reqID})
		if err != nil {
			return "", err
		}
		return reply.Error, nil
	})
}

// do sends one logical request, retrying with the same request ID on other
// servers until a leader answers definitively. call returns the server's
// application-level error string and any transport error.
func (c *Client) do(call func(context.Context, pb.KVServiceClient, string) (string, error)) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.seq++
	reqID := fmt.Sprintf("%d-%d", c.clientID, c.seq)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), clientAttemptTimeout)
		appErr, err := call(ctx, c.servers[c.leader], reqID)
		cancel()
		if err != nil || appErr == errNotLeader || appErr == errTimeout {
			c.leader = (c.leader + 1) % len(c.servers)
			time.Sleep(clientRetryBackoff)
			continue
		}
		if appErr != "" {
			return fmt.Errorf("%s", appErr)
		}
		return nil
	}
}
