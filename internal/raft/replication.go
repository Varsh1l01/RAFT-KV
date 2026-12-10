package raft

import (
	"context"
	"time"

	pb "github.com/yourname/raft-kv/proto/raftpb"
)

const rpcTimeout = 150 * time.Millisecond

func (rf *Raft) sendHeartbeats() {
	ticker := time.NewTicker(HeartbeatInterval)
	defer ticker.Stop()
	for range ticker.C {
		rf.mu.Lock()
		if rf.state != Leader || rf.killed() {
			rf.mu.Unlock()
			return
		}
		if !rf.hasQuorum() {
			// CheckQuorum: we can no longer reach a majority, so we cannot
			// commit anything. Step down instead of holding clients hostage;
			// an election will run once a majority is reachable again.
			rf.state = Follower
			rf.resetElectionTimer()
			rf.mu.Unlock()
			return
		}
		rf.sendAppendEntriesToAll()
		rf.mu.Unlock()
	}
}

// quorumWindow is how long a leader may go without hearing from a majority.
const quorumWindow = ElectionTimeoutMin + ElectionTimeoutRange

// hasQuorum reports whether a majority (counting ourselves) has answered an
// RPC within quorumWindow. Caller holds rf.mu.
func (rf *Raft) hasQuorum() bool {
	now := time.Now()
	count := 1
	for i, t := range rf.lastAck {
		if i != rf.me && now.Sub(t) <= quorumWindow {
			count++
		}
	}
	return count > len(rf.peers)/2
}

// recordAck notes that peer answered us. Caller holds rf.mu.
func (rf *Raft) recordAck(peer int) {
	rf.lastAck[peer] = time.Now()
}

func (rf *Raft) sendAppendEntriesToAll() {
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go rf.sendAppendEntries(i)
	}
}

func (rf *Raft) sendAppendEntries(peer int) {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}

	prevIndex := rf.nextIndex[peer] - 1

	if prevIndex < rf.lastSnapshotIndex {
		go rf.sendInstallSnapshot(peer)
		rf.mu.Unlock()
		return
	}

	var prevTerm int64
	if prevIndex == rf.lastSnapshotIndex {
		prevTerm = rf.lastSnapshotTerm
	} else {
		prevTerm = rf.logAt(prevIndex).Term
	}

	entries := rf.logSlice(rf.nextIndex[peer], rf.lastLogIndex()+1)
	pbEntries := make([]*pb.LogEntry, len(entries))
	for i, e := range entries {
		pbEntries[i] = &pb.LogEntry{Term: e.Term, Index: e.Index, Data: e.Command}
	}

	args := &pb.AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     int32(rf.me),
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      pbEntries,
		LeaderCommit: rf.commitIndex,
	}
	term := rf.currentTerm
	rf.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	reply, err := rf.peers[peer].AppendEntries(ctx, args)
	cancel()
	if err != nil {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	if rf.state != Leader || rf.currentTerm != term {
		return
	}
	rf.recordAck(peer)

	if reply.Success {
		newMatch := args.PrevLogIndex + int64(len(args.Entries))
		if newMatch > rf.matchIndex[peer] {
			rf.matchIndex[peer] = newMatch
			rf.nextIndex[peer] = newMatch + 1
		}
		rf.advanceCommitIndex()
	} else {
		if reply.ConflictTerm == 0 {
			rf.nextIndex[peer] = reply.ConflictIndex
		} else {
			idx := args.PrevLogIndex
			for idx > rf.lastSnapshotIndex && rf.logAt(idx).Term > reply.ConflictTerm {
				idx--
			}
			if idx > rf.lastSnapshotIndex && rf.logAt(idx).Term == reply.ConflictTerm {
				rf.nextIndex[peer] = idx + 1
			} else {
				rf.nextIndex[peer] = reply.ConflictIndex
			}
		}
		if rf.nextIndex[peer] < 1 {
			rf.nextIndex[peer] = 1
		}
	}
}

// advanceCommitIndex advances commitIndex to the highest N where a majority
// have matchIndex >= N and log[N].term == currentTerm.
func (rf *Raft) advanceCommitIndex() {
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		if n <= rf.lastSnapshotIndex {
			break
		}
		if rf.logAt(n).Term != rf.currentTerm {
			continue
		}
		count := 1
		for i, m := range rf.matchIndex {
			if i != rf.me && m >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			rf.signalApplier()
			break
		}
	}
}

// AppendEntries is the RPC handler for log replication and heartbeats.
func (rf *Raft) AppendEntries(ctx context.Context, args *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply := &pb.AppendEntriesReply{Term: rf.currentTerm}

	if args.Term < rf.currentTerm {
		return reply, nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	rf.state = Follower
	rf.resetElectionTimer()

	// A delayed/duplicated RPC can reference entries we have already compacted
	// into a snapshot. Those are committed, so ask the leader to resume right
	// after our snapshot instead of indexing into the log with a negative offset.
	if args.PrevLogIndex < rf.lastSnapshotIndex {
		reply.ConflictIndex = rf.lastSnapshotIndex + 1
		return reply, nil
	}

	// Log consistency check.
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return reply, nil
	}
	if args.PrevLogIndex > rf.lastSnapshotIndex {
		localTerm := rf.logAt(args.PrevLogIndex).Term
		if localTerm != args.PrevLogTerm {
			reply.ConflictTerm = localTerm
			idx := args.PrevLogIndex
			for idx > rf.lastSnapshotIndex && rf.logAt(idx-1).Term == localTerm {
				idx--
			}
			reply.ConflictIndex = idx
			return reply, nil
		}
	}

	// Append / overwrite entries.
	for i, entry := range args.Entries {
		absIdx := args.PrevLogIndex + int64(i) + 1
		if absIdx <= rf.lastLogIndex() {
			if rf.logAt(absIdx).Term != entry.Term {
				// Truncate conflicting suffix.
				offset := absIdx - rf.lastSnapshotIndex
				rf.log = rf.log[:offset]
				rf.log = append(rf.log, LogEntry{Term: entry.Term, Index: absIdx, Command: entry.Data})
			}
		} else {
			rf.log = append(rf.log, LogEntry{Term: entry.Term, Index: absIdx, Command: entry.Data})
		}
	}
	rf.persist()

	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min64(args.LeaderCommit, rf.lastLogIndex())
		rf.signalApplier()
	}

	reply.Success = true
	reply.Term = rf.currentTerm
	return reply, nil
}
