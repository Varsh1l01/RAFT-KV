package raft

import (
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Persister provides durable storage for Raft state and snapshots.
// The default implementation is in-memory; swap for FilePersister in production.
type Persister struct {
	mu        sync.Mutex
	raftState []byte
	snapshot  []byte
}

func NewPersister() *Persister {
	return &Persister{}
}

func (ps *Persister) SaveRaftState(state []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftState = clone(state)
}

func (ps *Persister) ReadRaftState() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return clone(ps.raftState)
}

func (ps *Persister) RaftStateSize() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.raftState)
}

func (ps *Persister) SaveStateAndSnapshot(state, snapshot []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftState = clone(state)
	ps.snapshot = clone(snapshot)
}

func (ps *Persister) ReadSnapshot() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return clone(ps.snapshot)
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// FilePersister writes state atomically and durably to disk.
type FilePersister struct {
	mu        sync.Mutex
	path      string
	stateSize int // size of the last saved Raft state, so RaftStateSize needs no disk read
}

func NewFilePersister(path string) *FilePersister {
	fp := &FilePersister{path: path}
	if info, err := os.Stat(path + ".raft"); err == nil {
		fp.stateSize = int(info.Size())
	}
	return fp
}

func (fp *FilePersister) SaveRaftState(state []byte) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	mustWriteAtomic(fp.path+".raft", state)
	fp.stateSize = len(state)
}

func (fp *FilePersister) ReadRaftState() []byte {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	data, _ := os.ReadFile(fp.path + ".raft")
	return data
}

func (fp *FilePersister) RaftStateSize() int {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	return fp.stateSize
}

// SaveStateAndSnapshot writes the snapshot first, then the Raft state. If we
// crash in between, the old Raft state still describes a log that covers the
// new snapshot, so restart is safe either way.
func (fp *FilePersister) SaveStateAndSnapshot(state, snapshot []byte) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	mustWriteAtomic(fp.path+".snap", snapshot)
	mustWriteAtomic(fp.path+".raft", state)
	fp.stateSize = len(state)
}

func (fp *FilePersister) ReadSnapshot() []byte {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	data, _ := os.ReadFile(fp.path + ".snap")
	return data
}

// mustWriteAtomic durably replaces path with data. Raft's safety depends on
// persisted state, so a failed write is fatal rather than silently ignored.
func mustWriteAtomic(path string, data []byte) {
	if err := writeAtomic(path, data); err != nil {
		log.Fatalf("persister: write %s: %v", path, err)
	}
}

// writeAtomic writes to a .tmp file, fsyncs it, then renames it over the target
// (atomic on POSIX; near-atomic on Windows).
func writeAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := renameWithRetry(tmp, path); err != nil {
		return err
	}
	// Persist the rename itself (directory entry). Not supported on Windows.
	if dir, err := os.Open(filepath.Dir(path)); err == nil {
		dir.Sync()
		dir.Close()
	}
	return nil
}

// renameWithRetry retries os.Rename for a short while. On Windows, antivirus
// scanners, search indexers and sync clients (e.g. OneDrive) briefly open
// freshly written files, which makes replacing them fail with "Access is
// denied" / sharing violations. These clear within milliseconds.
func renameWithRetry(from, to string) error {
	const attempts = 50
	var err error
	for i := 0; i < attempts; i++ {
		if err = os.Rename(from, to); err == nil {
			return nil
		}
		time.Sleep(time.Duration(i+1) * time.Millisecond) // ~1.3 s total
	}
	return err
}

// IPersister is the interface both Persister and FilePersister satisfy.
type IPersister interface {
	SaveRaftState([]byte)
	ReadRaftState() []byte
	RaftStateSize() int
	SaveStateAndSnapshot([]byte, []byte)
	ReadSnapshot() []byte
}
