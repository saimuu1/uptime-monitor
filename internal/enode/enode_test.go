package enode

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/evalcore"
	"github.com/saimuu1/uptime-monitor/internal/evaluate"
	"github.com/saimuu1/uptime-monitor/internal/message"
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

func result(id int64, region string, up bool) message.CheckResult {
	r := message.CheckResult{MonitorID: id, Name: "m", URL: "http://x", Region: region, CheckedAt: time.Now(), Up: up}
	if up {
		r.StatusCode = 200
	} else {
		r.StatusCode = 500
	}
	return r
}

// recorder counts the effects a node's dispatcher performed.
type recorder struct {
	mu sync.Mutex
	es []evalcore.Effect
}

func (rc *recorder) perform(_ context.Context, e evalcore.Effect) {
	rc.mu.Lock()
	rc.es = append(rc.es, e)
	rc.mu.Unlock()
}

func countOpen(recs map[raft.NodeID]*recorder) int {
	n := 0
	for _, rc := range recs {
		rc.mu.Lock()
		for _, e := range rc.es {
			if _, ok := e.(evalcore.OpenIncident); ok {
				n++
			}
		}
		rc.mu.Unlock()
	}
	return n
}

func countResolve(recs map[raft.NodeID]*recorder) int {
	n := 0
	for _, rc := range recs {
		rc.mu.Lock()
		for _, e := range rc.es {
			if _, ok := e.(evalcore.ResolveIncident); ok {
				n++
			}
		}
		rc.mu.Unlock()
	}
	return n
}

// TestEvaluatorClusterSurvivesLeaderCrashTCP is the Goal-2 full-stack proof:
// three real evaluator nodes over TCP hold one replicated incident state. An
// outage is committed through the leader; the leader is then crashed; the
// surviving two elect a new leader that already holds the down state and carries
// the monitor to recovery — with the incident dispatched exactly once across the
// whole cluster despite the failover. No single point of failure, over the wire.
func TestEvaluatorClusterSurvivesLeaderCrashTCP(t *testing.T) {
	ids := []raft.NodeID{1, 2, 3}
	cfg := evaluate.Config{Freshness: 10 * time.Second, Stability: 80 * time.Millisecond}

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
	recs := map[raft.NodeID]*recorder{}
	for _, id := range ids {
		peers := map[raft.NodeID]string{}
		for _, other := range ids {
			if other != id {
				peers[other] = addrs[other]
			}
		}
		rc := &recorder{}
		recs[id] = rc
		node, err := Start(Config{
			ID: id, Peers: peers, Listener: lns[id], DataDir: t.TempDir(),
			TickInterval: 40 * time.Millisecond, Eval: cfg, CertWarnDays: 14,
			Dispatch: rc.perform, Raft: tcpConfig(),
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

	// Commit a Down through whichever node is leader.
	if !waitFor(10*time.Second, func() bool {
		lid := leader()
		return lid != 0 && active[lid].Submit(result(1, "r1", false)) == nil
	}) {
		t.Fatal("down result never committed")
	}
	// The tick loop commits the Down after the stability window; it must replicate
	// to every node and be dispatched exactly once.
	if !waitFor(5*time.Second, func() bool {
		for _, node := range active {
			if up, ok := node.Up(1); !ok || up {
				return false
			}
		}
		return true
	}) {
		t.Fatal("down state did not replicate to every node")
	}
	if !waitFor(5*time.Second, func() bool { return countOpen(recs) == 1 }) {
		t.Fatalf("incident dispatched %d times, want 1", countOpen(recs))
	}

	// Give the ack time to settle so a clean failover won't redispatch, then
	// crash the leader.
	time.Sleep(300 * time.Millisecond)
	victim := leader()
	if victim == 0 {
		t.Fatal("no leader to crash")
	}
	t.Logf("crashing leader node %d", victim)
	active[victim].Stop()
	delete(active, victim)
	// Keep recs[victim]: it already dispatched the incident once, and that must
	// still count toward the exactly-once total after the failover.

	// A survivor takes over AND already holds the down state.
	if !waitFor(10*time.Second, func() bool {
		lid := leader()
		if lid == 0 {
			return false
		}
		up, ok := active[lid].Up(1)
		return ok && !up
	}) {
		t.Fatal("new leader did not inherit the down incident over TCP")
	}

	// The new leader carries the monitor to recovery.
	if !waitFor(10*time.Second, func() bool {
		lid := leader()
		return lid != 0 && active[lid].Submit(result(1, "r1", true)) == nil
	}) {
		t.Fatal("recovery never committed on the new leader")
	}
	if !waitFor(5*time.Second, func() bool { return countResolve(recs) >= 1 }) {
		t.Fatal("recovery never dispatched")
	}

	// The original incident was still dispatched exactly once (no duplicate from
	// the clean failover).
	if got := countOpen(recs); got != 1 {
		t.Fatalf("incident dispatched %d times across the failover, want 1", got)
	}
	t.Log("replicated evaluator survived a leader crash over TCP: incident exactly once, carried to recovery")
}
