package kvserver

import (
	"bytes"
	"context"
	"encoding/gob"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yourname/raft-kv/internal/raft"
	pb "github.com/yourname/raft-kv/proto/kvpb"
)

const defaultSnapshotThreshold = 8 * 1024 * 1024 // 8 MB raft state

// leadershipCheckInterval is how often a waiting RPC re-checks that this node
// is still leader in the same term, so clients fail over quickly instead of
// waiting for their full deadline when leadership is lost.
const leadershipCheckInterval = 50 * time.Millisecond

const (
	errNotLeader = "not leader"
	errTimeout   = "timeout"
)

// Op is the command written into the Raft log.
type Op struct {
	Type      string // "GET" | "PUT" | "DELETE"
	Key       string
	Value     string
	ClientID  int32
	RequestID string
	Seq       int64 // per-client sequence number parsed from RequestID
}

type result struct {
	value string
	found bool
	err   string
}

// waiter is an RPC handler blocked until the entry at its log index is applied.
// It remembers which op it proposed: if leadership changed and a different op
// was committed at that index, the handler must not report success.
type waiter struct {
	clientID int32
	seq      int64
	ch       chan result
}

// KVServer is the KV state machine that sits on top of Raft.
type KVServer struct {
	pb.UnimplementedKVServiceServer
	mu      sync.Mutex
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg

	store   map[string]string // actual KV data
	dedup   map[int32]int64   // clientID -> highest applied sequence number (exactly-once)
	waiters map[int64]*waiter // logIndex -> waiting RPC handler

	persister         raft.IPersister
	snapshotThreshold int
	lastApplied       int64
}

// SetSnapshotThreshold overrides the default 8 MB threshold. Useful in tests.
func (kv *KVServer) SetSnapshotThreshold(n int) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.snapshotThreshold = n
}

func NewKVServer(rf *raft.Raft, persister raft.IPersister, applyCh chan raft.ApplyMsg) *KVServer {
	kv := &KVServer{
		rf:                rf,
		applyCh:           applyCh,
		persister:         persister,
		store:             make(map[string]string),
		dedup:             make(map[int32]int64),
		waiters:           make(map[int64]*waiter),
		snapshotThreshold: defaultSnapshotThreshold,
	}
	// Restore from snapshot on restart.
	if snap := persister.ReadSnapshot(); len(snap) > 0 {
		kv.restoreSnapshot(snap)
	}
	go kv.applier()
	return kv
}

func (kv *KVServer) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	res := kv.submit(ctx, Op{Type: "GET", Key: req.Key, ClientID: req.ClientId, RequestID: req.RequestId})
	if res.err != "" {
		return &pb.GetResponse{Error: res.err}, nil
	}
	return &pb.GetResponse{Value: res.value, Found: res.found}, nil
}

func (kv *KVServer) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	res := kv.submit(ctx, Op{Type: "PUT", Key: req.Key, Value: req.Value, ClientID: req.ClientId,
		RequestID: req.RequestId})
	return &pb.PutResponse{Error: res.err}, nil
}

func (kv *KVServer) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	res := kv.submit(ctx, Op{Type: "DELETE", Key: req.Key, ClientID: req.ClientId, RequestID: req.RequestId})
	return &pb.DeleteResponse{Error: res.err}, nil
}

// submit proposes op to Raft and waits until it is applied, leadership is lost,
// or the request context ends.
func (kv *KVServer) submit(ctx context.Context, op Op) result {
	op.Seq = parseSeq(op.RequestID)

	// Hold kv.mu across Start + registration so the applier cannot apply the
	// entry before the waiter exists.
	kv.mu.Lock()
	index, term, isLeader := kv.rf.Start(encode(op))
	if !isLeader {
		kv.mu.Unlock()
		return result{err: errNotLeader}
	}
	w := &waiter{clientID: op.ClientID, seq: op.Seq, ch: make(chan result, 1)}
	kv.waiters[index] = w
	kv.mu.Unlock()

	ticker := time.NewTicker(leadershipCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case res := <-w.ch:
			return res
		case <-ctx.Done():
			kv.removeWaiter(index, w)
			return result{err: errTimeout}
		case <-ticker.C:
			if t, leader := kv.rf.GetState(); !leader || t != term {
				kv.removeWaiter(index, w)
				return result{err: errNotLeader}
			}
		}
	}
}

func (kv *KVServer) removeWaiter(index int64, w *waiter) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.waiters[index] == w {
		delete(kv.waiters, index)
	}
}

func (kv *KVServer) applier() {
	for msg := range kv.applyCh {
		if msg.SnapshotValid {
			kv.mu.Lock()
			if msg.SnapshotIndex > kv.lastApplied {
				kv.restoreSnapshot(msg.Snapshot)
				kv.lastApplied = msg.SnapshotIndex
				kv.failWaitersUpTo(msg.SnapshotIndex)
			}
			kv.mu.Unlock()
			continue
		}
		if !msg.CommandValid {
			continue
		}

		kv.mu.Lock()
		// Skip commands already reflected in the state (e.g. delivered by the
		// Raft applier after a newer snapshot was installed).
		if msg.CommandIndex <= kv.lastApplied {
			kv.mu.Unlock()
			continue
		}
		op := decode(msg.Command)

		// Seq 0 means the caller sent no usable request ID: no dedup possible,
		// so always apply.
		fresh := op.Seq == 0 || op.Seq > kv.dedup[op.ClientID]
		var res result
		if op.Type == "GET" {
			res.value, res.found = kv.store[op.Key]
		} else if fresh {
			switch op.Type {
			case "PUT":
				kv.store[op.Key] = op.Value
			case "DELETE":
				delete(kv.store, op.Key)
			}
		}
		// Duplicate mutations are not re-applied but still answered with success.
		if fresh && op.Seq > 0 {
			kv.dedup[op.ClientID] = op.Seq
		}

		kv.lastApplied = msg.CommandIndex
		if w, ok := kv.waiters[msg.CommandIndex]; ok {
			if w.clientID != op.ClientID || w.seq != op.Seq {
				// A different op won this index after a leadership change.
				res = result{err: errNotLeader}
			}
			w.ch <- res
			delete(kv.waiters, msg.CommandIndex)
		}

		if kv.snapshotThreshold > 0 && kv.persister.RaftStateSize() >= kv.snapshotThreshold {
			kv.takeSnapshot(msg.CommandIndex)
		}
		kv.mu.Unlock()
	}
}

// failWaitersUpTo tells handlers whose entries were superseded by a snapshot to
// retry; the client's dedup state makes the retry safe.
func (kv *KVServer) failWaitersUpTo(index int64) {
	for i, w := range kv.waiters {
		if i <= index {
			w.ch <- result{err: errNotLeader}
			delete(kv.waiters, i)
		}
	}
}

func (kv *KVServer) takeSnapshot(index int64) {
	snap := encodeSnapshot(snapshotData{Store: kv.store, Dedup: kv.dedup, LastApplied: index})
	kv.rf.Snapshot(index, snap)
}

func (kv *KVServer) restoreSnapshot(data []byte) {
	sd := decodeSnapshot(data)
	kv.store = sd.Store
	kv.dedup = sd.Dedup
	if sd.LastApplied > kv.lastApplied {
		kv.lastApplied = sd.LastApplied
	}
}

type snapshotData struct {
	Store       map[string]string
	Dedup       map[int32]int64
	LastApplied int64
}

func encodeSnapshot(sd snapshotData) []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(sd); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decodeSnapshot(data []byte) snapshotData {
	var sd snapshotData
	if err := gob.NewDecoder(bytes.NewBuffer(data)).Decode(&sd); err != nil {
		return snapshotData{Store: make(map[string]string), Dedup: make(map[int32]int64)}
	}
	if sd.Store == nil {
		sd.Store = make(map[string]string)
	}
	if sd.Dedup == nil {
		sd.Dedup = make(map[int32]int64)
	}
	return sd
}

// parseSeq extracts the sequence number from a "clientID-seq" request ID.
func parseSeq(requestID string) int64 {
	i := strings.LastIndexByte(requestID, '-')
	seq, err := strconv.ParseInt(requestID[i+1:], 10, 64)
	if err != nil {
		return 0
	}
	return seq
}

func encode(op Op) []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(op); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decode(data []byte) Op {
	var op Op
	gob.NewDecoder(bytes.NewBuffer(data)).Decode(&op)
	return op
}
