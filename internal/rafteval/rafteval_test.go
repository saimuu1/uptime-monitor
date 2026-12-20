package rafteval

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/evalcore"
	"github.com/saimuu1/uptime-monitor/internal/evaluate"
	"github.com/saimuu1/uptime-monitor/internal/message"
	"github.com/saimuu1/uptime-monitor/internal/raft"
)

var testCfg = evaluate.Config{Freshness: 10 * time.Second, Stability: 60 * time.Millisecond}

// --- effect recorder (thread-safe; perform runs on the dispatch goroutine) ---

type recorder struct {
	mu sync.Mutex
	es []evalcore.Effect
}

func (rc *recorder) perform(_ context.Context, e evalcore.Effect) {
	rc.mu.Lock()
	rc.es = append(rc.es, e)
	rc.mu.Unlock()
}

func countType[T evalcore.Effect](rc *recorder) int {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	n := 0
	for _, e := range rc.es {
		if _, ok := e.(T); ok {
			n++
		}
	}
	return n
}

// --- raft test plumbing (mirrors internal/raftqueue tests) ---

type errTest string

func (e errTest) Error() string { return string(e) }

var errUnreachable = errTest("unreachable")

type noopNet struct{}

func (noopNet) SendRequestVote(raft.NodeID, raft.NodeID, raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	return raft.RequestVoteReply{}, errUnreachable
}
func (noopNet) SendAppendEntries(raft.NodeID, raft.NodeID, raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	return raft.AppendEntriesReply{}, errUnreachable
}
func (noopNet) SendInstallSnapshot(raft.NodeID, raft.NodeID, raft.InstallSnapshotArgs) (raft.InstallSnapshotReply, error) {
	return raft.InstallSnapshotReply{}, errUnreachable
}

// fastConfig uses a wide-enough election window that a stable leader doesn't get
// spuriously deposed under -race load (which would trigger a legitimate
// at-least-once redispatch and break the "exactly once on a clean failover"
// assertion). Induced failovers still complete well inside the tests' waits.
func fastConfig() raft.Config {
	return raft.Config{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  30 * time.Millisecond,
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

func result(id int64, region string, up bool, at time.Time) message.CheckResult {
	r := message.CheckResult{MonitorID: id, Name: "m", URL: "http://x", Region: region, CheckedAt: at, Up: up}
	if up {
		r.StatusCode = 200
	} else {
		r.StatusCode = 500
	}
	return r
}

// newSingle builds a single-node cluster (self-elects leader) with an evaluator
// service and a recorder. Tick loop is off so the test drives Tick with a fake
// clock.
func newSingle(t *testing.T) (*Service, *recorder) {
	t.Helper()
	r, err := raft.New(1, nil, noopNet{}, fastConfig(), t.TempDir())
	if err != nil {
		t.Fatalf("raft.New: %v", err)
	}
	rc := &recorder{}
	s := New(r, testCfg, 14)
	s.SetDispatcher(rc.perform)
	r.Start()
	s.Start(0)
	t.Cleanup(func() { s.Stop(); r.Stop() })

	if !waitFor(2*time.Second, func() bool { st, _ := r.Report(); return st == raft.Leader }) {
		t.Fatal("single node never became leader")
	}
	return s, rc
}

// --- multi-node harness ---

type netHub struct {
	mu    sync.Mutex
	nodes map[raft.NodeID]*raft.Raft
	group map[raft.NodeID]int
	down  bool
}

func newHub() *netHub {
	return &netHub{nodes: map[raft.NodeID]*raft.Raft{}, group: map[raft.NodeID]int{}}
}
func (h *netHub) register(id raft.NodeID, r *raft.Raft) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.nodes[id] = r
	h.group[id] = 0
}
func (h *netHub) route(from, to raft.NodeID) (*raft.Raft, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.down || h.group[from] != h.group[to] {
		return nil, false
	}
	return h.nodes[to], true
}
func (h *netHub) SendRequestVote(from, to raft.NodeID, a raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	n, ok := h.route(from, to)
	if !ok {
		return raft.RequestVoteReply{}, errUnreachable
	}
	return n.HandleRequestVote(a), nil
}
func (h *netHub) SendAppendEntries(from, to raft.NodeID, a raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	n, ok := h.route(from, to)
	if !ok {
		return raft.AppendEntriesReply{}, errUnreachable
	}
	return n.HandleAppendEntries(a), nil
}
func (h *netHub) SendInstallSnapshot(from, to raft.NodeID, a raft.InstallSnapshotArgs) (raft.InstallSnapshotReply, error) {
	n, ok := h.route(from, to)
	if !ok {
		return raft.InstallSnapshotReply{}, errUnreachable
	}
	return n.HandleInstallSnapshot(a), nil
}
func (h *netHub) isolate(id raft.NodeID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k := range h.group {
		h.group[k] = 0
	}
	h.group[id] = -int(id) - 1
}
func (h *netHub) heal() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k := range h.group {
		h.group[k] = 0
	}
}
func (h *netHub) stop() { h.mu.Lock(); h.down = true; h.mu.Unlock() }

func makeCluster(t *testing.T, n int, tick time.Duration, ackEnabled bool) (*netHub, []*raft.Raft, []*Service, []*recorder) {
	t.Helper()
	hub := newHub()
	ids := make([]raft.NodeID, n)
	for i := range ids {
		ids[i] = raft.NodeID(i + 1)
	}
	var nodes []*raft.Raft
	var svcs []*Service
	var recs []*recorder
	for i := 0; i < n; i++ {
		var peers []raft.NodeID
		for _, id := range ids {
			if id != ids[i] {
				peers = append(peers, id)
			}
		}
		r, err := raft.New(ids[i], peers, hub, fastConfig(), t.TempDir())
		if err != nil {
			t.Fatalf("raft.New: %v", err)
		}
		rc := &recorder{}
		s := New(r, testCfg, 14)
		s.proposeTimeout = 500 * time.Millisecond
		s.ackEnabled = ackEnabled // set before Start: no concurrent reader yet
		s.SetDispatcher(rc.perform)
		hub.register(ids[i], r)
		nodes = append(nodes, r)
		svcs = append(svcs, s)
		recs = append(recs, rc)
	}
	for i := range nodes {
		nodes[i].Start()
		svcs[i].Start(tick)
	}
	t.Cleanup(func() {
		hub.stop()
		for _, s := range svcs {
			s.Stop()
		}
		for _, r := range nodes {
			r.Stop()
		}
	})
	return hub, nodes, svcs, recs
}

func leaderNode(nodes []*raft.Raft) raft.NodeID {
	var best raft.NodeID
	var bestTerm uint64
	for i, r := range nodes {
		if st, term := r.Report(); st == raft.Leader && (best == 0 || term > bestTerm) {
			best, bestTerm = raft.NodeID(i+1), term
		}
	}
	return best
}

func leaderSvc(nodes []*raft.Raft, svcs []*Service) *Service {
	id := leaderNode(nodes)
	if id == 0 {
		return nil
	}
	return svcs[int(id)-1]
}

// onLeader runs fn against whichever node is leader, retrying across elections.
func onLeader(nodes []*raft.Raft, svcs []*Service, within time.Duration, fn func(*Service) bool) bool {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if s := leaderSvc(nodes, svcs); s != nil && fn(s) {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// TestSingleNodeDownRecover drives a full outage lifecycle through Raft on a
// single node with a fake clock, and checks the leader dispatched the expected
// incident + alert effects.
func TestSingleNodeDownRecover(t *testing.T) {
	s, rc := newSingle(t)

	var clk sync.Mutex
	cur := time.Unix(1_700_000_000, 0)
	s.now = func() time.Time { clk.Lock(); defer clk.Unlock(); return cur }
	at := func() time.Time { clk.Lock(); defer clk.Unlock(); return cur }
	advance := func(d time.Duration) { clk.Lock(); cur = cur.Add(d); clk.Unlock() }

	// Down candidate — not yet committed.
	if err := s.ApplyResult(result(1, "r1", false, at())); err != nil {
		t.Fatal(err)
	}
	if countType[evalcore.OpenIncident](rc) != 0 {
		t.Fatal("incident opened before the stability window")
	}

	// Cross the stability window, then tick: Down commits and is dispatched.
	advance(100 * time.Millisecond)
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if !waitFor(time.Second, func() bool {
		return countType[evalcore.OpenIncident](rc) == 1 && countType[evalcore.SendAlert](rc) >= 1
	}) {
		t.Fatalf("expected 1 OpenIncident + a down alert, got %d / %d",
			countType[evalcore.OpenIncident](rc), countType[evalcore.SendAlert](rc))
	}
	if up, _ := s.Up(1); up {
		t.Fatal("monitor should be committed down")
	}

	// Recovery.
	advance(100 * time.Millisecond)
	if err := s.ApplyResult(result(1, "r1", true, at())); err != nil {
		t.Fatal(err)
	}
	advance(100 * time.Millisecond)
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if !waitFor(time.Second, func() bool { return countType[evalcore.ResolveIncident](rc) == 1 }) {
		t.Fatalf("expected 1 ResolveIncident, got %d", countType[evalcore.ResolveIncident](rc))
	}
	if up, _ := s.Up(1); !up {
		t.Fatal("monitor should be committed back up")
	}
}

// TestReplicatedStateIdentical proves the whole point of Goal 2: an outage
// committed through the leader shows up, identically, on every node's state
// machine — so any node can take over.
func TestReplicatedStateIdentical(t *testing.T) {
	_, nodes, svcs, _ := makeCluster(t, 3, 30*time.Millisecond, true)
	if !waitFor(3*time.Second, func() bool { return leaderSvc(nodes, svcs) != nil }) {
		t.Fatal("no leader")
	}

	if !onLeader(nodes, svcs, 10*time.Second, func(s *Service) bool {
		return s.ApplyResult(result(1, "r1", false, time.Now())) == nil
	}) {
		t.Fatal("down result never committed")
	}
	// The tick loop re-evaluates; after the stability window Down commits and
	// replicates to all three.
	allDown := func() bool {
		for _, s := range svcs {
			if up, ok := s.Up(1); !ok || up {
				return false
			}
		}
		return true
	}
	if !waitFor(5*time.Second, allDown) {
		t.Fatal("down state did not replicate to every node")
	}

	if !onLeader(nodes, svcs, 10*time.Second, func(s *Service) bool {
		return s.ApplyResult(result(1, "r1", true, time.Now())) == nil
	}) {
		t.Fatal("up result never committed")
	}
	allUp := func() bool {
		for _, s := range svcs {
			if up, ok := s.Up(1); !ok || !up {
				return false
			}
		}
		return true
	}
	if !waitFor(5*time.Second, allUp) {
		t.Fatal("recovery did not replicate to every node")
	}
}

// TestOnlyLeaderDispatches confirms followers compute effects but never perform
// them: a single committed outage must produce exactly one OpenIncident across
// the whole cluster, from the leader alone.
func TestOnlyLeaderDispatches(t *testing.T) {
	_, nodes, svcs, recs := makeCluster(t, 3, 30*time.Millisecond, true)
	if !waitFor(3*time.Second, func() bool { return leaderSvc(nodes, svcs) != nil }) {
		t.Fatal("no leader")
	}
	if !onLeader(nodes, svcs, 10*time.Second, func(s *Service) bool {
		return s.ApplyResult(result(1, "r1", false, time.Now())) == nil
	}) {
		t.Fatal("down never committed")
	}

	total := func() int {
		n := 0
		for _, rc := range recs {
			n += countType[evalcore.OpenIncident](rc)
		}
		return n
	}
	if !waitFor(5*time.Second, func() bool { return total() >= 1 }) {
		t.Fatal("no node dispatched the incident")
	}
	// Give any erroneous follower dispatch a chance to show up, then assert
	// exactly one across the cluster.
	time.Sleep(300 * time.Millisecond)
	if got := total(); got != 1 {
		t.Fatalf("OpenIncident dispatched %d times across the cluster, want exactly 1 (leader only)", got)
	}
}

// TestSurvivesLeaderKill is the Goal-2 payoff: an incident opened on the leader
// survives that leader being killed — the new leader already holds the down
// state (no SPOF) and can carry the monitor through to recovery.
func TestSurvivesLeaderKill(t *testing.T) {
	hub, nodes, svcs, recs := makeCluster(t, 3, 30*time.Millisecond, true)
	if !waitFor(3*time.Second, func() bool { return leaderSvc(nodes, svcs) != nil }) {
		t.Fatal("no leader")
	}

	// Commit a Down on the current leader.
	if !onLeader(nodes, svcs, 10*time.Second, func(s *Service) bool {
		return s.ApplyResult(result(1, "r1", false, time.Now())) == nil
	}) {
		t.Fatal("down never committed")
	}
	if !waitFor(5*time.Second, func() bool {
		s := leaderSvc(nodes, svcs)
		if s == nil {
			return false
		}
		up, ok := s.Up(1)
		return ok && !up
	}) {
		t.Fatal("leader never committed the monitor down")
	}

	// Kill the leader.
	old := leaderNode(nodes)
	hub.isolate(old)

	// A different node takes over AND already holds the down state.
	if !waitFor(5*time.Second, func() bool {
		id := leaderNode(nodes)
		if id == 0 || id == old {
			return false
		}
		up, ok := svcs[int(id)-1].Up(1)
		return ok && !up
	}) {
		t.Fatal("new leader did not inherit the down incident state")
	}
	newLeader := leaderNode(nodes)

	// The new leader can carry the monitor to recovery.
	if !onLeader(nodes, svcs, 10*time.Second, func(s *Service) bool {
		return s.ApplyResult(result(1, "r1", true, time.Now())) == nil
	}) {
		t.Fatal("recovery never committed on the new leader")
	}
	if !waitFor(5*time.Second, func() bool {
		return countType[evalcore.ResolveIncident](recs[int(newLeader)-1]) >= 1
	}) {
		t.Fatal("new leader never dispatched the recovery")
	}
}

// totalOpenIncidents sums OpenIncident dispatches across every node's recorder.
func totalOpenIncidents(recs []*recorder) int {
	n := 0
	for _, rc := range recs {
		n += countType[evalcore.OpenIncident](rc)
	}
	return n
}

// TestNoDuplicateDispatchOnCleanFailover is the Step-3 payoff: once an alert has
// been dispatched AND its ack has committed, killing the leader must NOT cause
// the new leader to re-send it. The incident is dispatched exactly once even
// across a failover.
func TestNoDuplicateDispatchOnCleanFailover(t *testing.T) {
	hub, nodes, svcs, recs := makeCluster(t, 3, 30*time.Millisecond, true)
	if !waitFor(3*time.Second, func() bool { return leaderSvc(nodes, svcs) != nil }) {
		t.Fatal("no leader")
	}

	// Commit a Down and let it be dispatched + acked everywhere.
	if !onLeader(nodes, svcs, 10*time.Second, func(s *Service) bool {
		return s.ApplyResult(result(1, "r1", false, time.Now())) == nil
	}) {
		t.Fatal("down never committed")
	}
	if !waitFor(5*time.Second, func() bool { return totalOpenIncidents(recs) == 1 }) {
		t.Fatalf("want exactly 1 incident dispatched, got %d", totalOpenIncidents(recs))
	}
	// Wait until every node has pruned all acked batches — i.e. the ack for the
	// incident has committed cluster-wide, so a new leader has nothing to redo.
	allAcked := func() bool {
		for _, s := range svcs {
			if s.pendingDispatch() != 0 {
				return false
			}
		}
		return true
	}
	if !waitFor(5*time.Second, allAcked) {
		t.Fatal("dispatch acks never settled")
	}

	// Kill the leader; a new one must take over.
	old := leaderNode(nodes)
	hub.isolate(old)
	if !waitFor(5*time.Second, func() bool { id := leaderNode(nodes); return id != 0 && id != old }) {
		t.Fatal("no new leader after failover")
	}

	// Give the new leader ample time to (wrongly) redispatch, then assert it
	// didn't: still exactly one incident across the whole cluster.
	time.Sleep(500 * time.Millisecond)
	if got := totalOpenIncidents(recs); got != 1 {
		t.Fatalf("incident re-dispatched after a clean failover: total=%d, want 1", got)
	}
}

// TestRedispatchWhenLeaderDiesBeforeAck exercises the other side of the
// guarantee: if a leader performs a side effect but dies before its ack commits,
// the effect is NOT silently lost — the new leader redelivers it. With acks
// disabled cluster-wide, lastAcked never advances, so each new leader redoes the
// unacked batch. This is the honest at-least-once floor that idempotent DB
// writes turn into effectively-once.
func TestRedispatchWhenLeaderDiesBeforeAck(t *testing.T) {
	hub, nodes, svcs, recs := makeCluster(t, 3, 30*time.Millisecond, false) // acks disabled
	if !waitFor(3*time.Second, func() bool { return leaderSvc(nodes, svcs) != nil }) {
		t.Fatal("no leader")
	}

	if !onLeader(nodes, svcs, 10*time.Second, func(s *Service) bool {
		return s.ApplyResult(result(1, "r1", false, time.Now())) == nil
	}) {
		t.Fatal("down never committed")
	}
	// The first leader performs it once.
	if !waitFor(5*time.Second, func() bool { return totalOpenIncidents(recs) == 1 }) {
		t.Fatalf("first dispatch never happened, got %d", totalOpenIncidents(recs))
	}

	// Kill that leader before any ack could have been recorded (there are none).
	old := leaderNode(nodes)
	hub.isolate(old)
	if !waitFor(5*time.Second, func() bool { id := leaderNode(nodes); return id != 0 && id != old }) {
		t.Fatal("no new leader")
	}

	// The new leader, finding the batch unacked, redelivers it.
	if !waitFor(5*time.Second, func() bool { return totalOpenIncidents(recs) >= 2 }) {
		t.Fatalf("unacked incident was not redelivered after failover, total=%d", totalOpenIncidents(recs))
	}
}
