package tests

import (
	"fmt"
	"testing"
	"time"
)

// TestRegressionSeparateClients mimics the CLI: every operation comes from a
// brand-new Client (a new process). Previously every client got clientID 1 and
// requestID "1-1", so all writes after the first were dropped as duplicates.
func TestRegressionSeparateClients(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	if err := c.client().Put("hello", "first"); err != nil {
		t.Fatalf("put first: %v", err)
	}
	if err := c.client().Put("hello", "second"); err != nil {
		t.Fatalf("put second: %v", err)
	}
	if v, found, err := c.client().Get("hello"); err != nil || !found || v != "second" {
		t.Fatalf("after second put: found=%v val=%q err=%v, want \"second\"", found, v, err)
	}
	if err := c.client().Delete("hello"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, found, err := c.client().Get("hello"); err != nil || found {
		t.Fatalf("after delete: found=%v err=%v, want not found", found, err)
	}
}

// TestRegressionSnapshotBoundsState checks that compaction really shrinks the
// Raft state. Previously Snapshot() never trimmed the log, so the state grew
// without bound while values still read back correctly.
func TestRegressionSnapshotBoundsState(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	const threshold = 4096
	for _, nd := range c.nodes {
		nd.kv.SetSnapshotThreshold(threshold)
	}
	cl := c.client()
	for i := 0; i < 300; i++ {
		if err := cl.Put(fmt.Sprintf("key%d", i), fmt.Sprintf("value%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	time.Sleep(300 * time.Millisecond) // let followers apply and compact

	for i, nd := range c.nodes {
		size := nd.persister.RaftStateSize()
		if size > 2*threshold {
			t.Errorf("node %d raft state is %d bytes; want <= %d (log not compacted)", i, size, 2*threshold)
		}
		if len(nd.persister.ReadSnapshot()) == 0 {
			t.Errorf("node %d never took a snapshot", i)
		}
	}
	for i := 0; i < 300; i += 37 {
		v, found, err := cl.Get(fmt.Sprintf("key%d", i))
		if err != nil || !found || v != fmt.Sprintf("value%d", i) {
			t.Fatalf("key%d: found=%v val=%q err=%v", i, found, v, err)
		}
	}
}

// TestRegressionSingleNode: a 1-node cluster must elect itself and commit.
// Previously progress only happened inside RPC reply handlers, so it never did.
func TestRegressionSingleNode(t *testing.T) {
	c := startCluster(t, 1)
	defer c.shutdown()

	cl := c.client()
	if err := cl.Put("a", "1"); err != nil {
		t.Fatalf("put: %v", err)
	}
	if v, found, err := cl.Get("a"); err != nil || !found || v != "1" {
		t.Fatalf("get: found=%v val=%q err=%v", found, v, err)
	}
}

// TestRegressionInstallSnapshot: a follower that misses enough writes for the
// leader to compact past it must be caught up with InstallSnapshot, and must
// then be able to serve as part of the majority with the correct data.
func TestRegressionInstallSnapshot(t *testing.T) {
	c := startCluster(t, 3)
	defer c.shutdown()

	for _, nd := range c.nodes {
		nd.kv.SetSnapshotThreshold(2048)
	}
	cl := c.client()
	cl.Put("before", "x")

	l := c.leader()
	victim := (l + 1) % 3
	victimNode := c.nodes[victim]
	c.kill(victim)

	for i := 0; i < 150; i++ {
		if err := cl.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}

	restarted := c.restart(victim, victimNode)
	restarted.kv.SetSnapshotThreshold(2048)

	// Wait until the restarted follower has received a snapshot.
	deadline := time.Now().Add(3 * time.Second)
	for len(restarted.persister.ReadSnapshot()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("restarted follower never received a snapshot")
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)

	// Kill the leader: the restarted node is now required for a majority.
	c.kill(c.leader())
	c.waitForLeader(3 * time.Second)

	cl2 := c.client()
	if v, found, err := cl2.Get("before"); err != nil || !found || v != "x" {
		t.Fatalf("before: found=%v val=%q err=%v", found, v, err)
	}
	for i := 0; i < 150; i += 13 {
		v, found, err := cl2.Get(fmt.Sprintf("k%d", i))
		if err != nil || !found || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("k%d: found=%v val=%q err=%v", i, found, v, err)
		}
	}
	if err := cl2.Put("after", "y"); err != nil {
		t.Fatalf("put after: %v", err)
	}
}
