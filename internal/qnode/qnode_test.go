package qnode

import (
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/queue"
	"github.com/saimuu1/uptime-monitor/internal/raft"
)

func tcpConfig() raft.Config {
	return raft.Config{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		TickInterval:       10 * time.Millisecond,
	}
}

func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// TestQueueClusterSurvivesLeaderCrashTCP is the full-stack proof: three real
// queue nodes talking over TCP run a durable work queue. Workers run on every
// node (only the leader's do work, so the pool fails over automatically). Partway
// through draining 20 jobs the leader is crashed; the surviving two elect a new
// leader and finish every remaining job — zero lost, over the real network.
func TestQueueClusterSurvivesLeaderCrashTCP(t *testing.T) {
	const jobs = 20
	ids := []raft.NodeID{1, 2, 3}

	// Bind listeners first so every node knows every peer address up front.
	lns := map[raft.NodeID]net.Listener{}
	addrs := map[raft.NodeID]string{}
	for _, id := range ids {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		lns[id] = ln
		addrs[id] = ln.Addr().String()
	}

	active := map[raft.NodeID]*Node{}
	for _, id := range ids {
		peers := map[raft.NodeID]string{}
		for _, other := range ids {
			if other != id {
				peers[other] = addrs[other]
			}
		}
		node, err := Start(Config{
			ID: id, Peers: peers, Listener: lns[id], DataDir: t.TempDir(),
			LeaseDur: 200 * time.Millisecond, TickInterval: 50 * time.Millisecond,
			Raft: tcpConfig(),
		})
		if err != nil {
			t.Fatalf("start node %d: %v", id, err)
		}
		active[id] = node
	}
	t.Cleanup(func() {
		for _, node := range active {
			node.Stop()
		}
	})

	// Shared, deduplicated completion set across all nodes' workers.
	var mu sync.Mutex
	done := map[string]bool{}
	doneCount := 0
	handler := func(j queue.Job) error {
		mu.Lock()
		if !done[j.ID] {
			done[j.ID] = true
			doneCount++
		}
		mu.Unlock()
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for id, node := range active {
		w, nd := "w"+strconv.Itoa(int(id)), node
		go nd.RunWorker(ctx, w, 10*time.Millisecond, handler)
	}

	leader := func() raft.NodeID {
		for id, node := range active {
			if node.IsLeader() {
				return id
			}
		}
		return 0
	}

	if !waitFor(5*time.Second, func() bool { return leader() != 0 }) {
		t.Fatal("no leader elected over TCP")
	}

	// Enqueue all jobs via whichever node is leader.
	for i := 0; i < jobs; i++ {
		id := "j" + strconv.Itoa(i)
		if !waitFor(10*time.Second, func() bool {
			lid := leader()
			return lid != 0 && active[lid].Enqueue(id, nil) == nil
		}) {
			t.Fatalf("enqueue %s never committed", id)
		}
	}

	// Let some drain, then crash the current leader.
	waitFor(5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return doneCount >= jobs/3
	})
	victim := leader()
	if victim == 0 {
		t.Fatal("no leader to crash")
	}
	mu.Lock()
	t.Logf("crashing leader node %d with %d/%d jobs done", victim, doneCount, jobs)
	mu.Unlock()
	active[victim].Stop()
	delete(active, victim)

	// The surviving majority must finish every remaining job.
	if !waitFor(20*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return doneCount == jobs
	}) {
		mu.Lock()
		d := doneCount
		mu.Unlock()
		t.Fatalf("only %d/%d jobs completed after the leader crash", d, jobs)
	}
	t.Logf("0 lost: all %d jobs completed across a leader crash, over real TCP", jobs)
}
