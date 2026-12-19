package raftqueue

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/raft"
)

// noopNet is a transport with no peers to reach — a single-node cluster never
// sends an RPC, so every method is unreachable.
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

var errUnreachable = errTest("unreachable")

type errTest string

func (e errTest) Error() string { return string(e) }

func fastConfig() raft.Config {
	return raft.Config{
		ElectionTimeoutMin: 50 * time.Millisecond,
		ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval:  20 * time.Millisecond,
		TickInterval:       5 * time.Millisecond,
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

// newSingle builds a single-node Raft cluster (which elects itself leader) with
// a queue service on top. The tick loop is left off so tests drive expiry.
func newSingle(t *testing.T, leaseDur time.Duration) *Service {
	t.Helper()
	r, err := raft.New(1, nil, noopNet{}, fastConfig(), t.TempDir())
	if err != nil {
		t.Fatalf("raft.New: %v", err)
	}
	s := New(r, leaseDur)
	r.Start()
	s.Start(0) // manual ticks
	t.Cleanup(func() { s.Stop(); r.Stop() })

	// Wait for the node to elect itself leader.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if st, _ := r.Report(); st == raft.Leader {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("single node never became leader")
		}
		time.Sleep(3 * time.Millisecond)
	}
	return s
}

func TestServiceEnqueueLeaseAck(t *testing.T) {
	s := newSingle(t, time.Minute)

	if err := s.Enqueue("a", []byte("A")); err != nil {
		t.Fatal(err)
	}
	if err := s.Enqueue("b", []byte("B")); err != nil {
		t.Fatal(err)
	}
	if w, _, _ := s.Stats(); w != 2 {
		t.Fatalf("waiting = %d, want 2", w)
	}

	job, ok, err := s.Lease("w1")
	if err != nil || !ok || job.ID != "a" {
		t.Fatalf("lease = %+v,%v,%v; want job a", job, ok, err)
	}
	if string(job.Payload) != "A" {
		t.Fatalf("payload = %q, want A (survived the log round-trip)", job.Payload)
	}

	if err := s.Ack("a"); err != nil {
		t.Fatal(err)
	}
	if w, inf, done := s.Stats(); w != 1 || inf != 0 || done != 1 {
		t.Fatalf("after ack: waiting=%d inflight=%d done=%d", w, inf, done)
	}
	// b is still leasable.
	if job, ok, _ := s.Lease("w1"); !ok || job.ID != "b" {
		t.Fatalf("lease b = %+v,%v", job, ok)
	}
}

func TestServiceIdempotentEnqueue(t *testing.T) {
	s := newSingle(t, time.Minute)
	if err := s.Enqueue("a", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Enqueue("a", nil); err != nil { // duplicate: committed but a no-op
		t.Fatal(err)
	}
	if w, _, _ := s.Stats(); w != 1 {
		t.Fatalf("waiting = %d, want 1 (idempotent through the log)", w)
	}
}

// TestServiceTickExpiry drives lease expiry deterministically with a fake clock:
// a leased job whose deadline passes is requeued by a committed Tick, then can be
// leased again — the at-least-once guarantee, end to end through Raft.
func TestServiceTickExpiry(t *testing.T) {
	s := newSingle(t, 100*time.Millisecond)

	// Install a controllable clock.
	var clk sync.Mutex
	cur := time.Unix(1_700_000_000, 0)
	s.now = func() time.Time { clk.Lock(); defer clk.Unlock(); return cur }
	advance := func(d time.Duration) { clk.Lock(); cur = cur.Add(d); clk.Unlock() }

	if err := s.Enqueue("a", nil); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.Lease("w1"); !ok { // leased until cur+100ms
		t.Fatal("expected to lease a")
	}
	if w, inf, _ := s.Stats(); w != 0 || inf != 1 {
		t.Fatalf("after lease: waiting=%d inflight=%d", w, inf)
	}

	// Tick before the deadline: nothing changes.
	advance(50 * time.Millisecond)
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if w, inf, _ := s.Stats(); w != 0 || inf != 1 {
		t.Fatalf("early tick changed state: waiting=%d inflight=%d", w, inf)
	}

	// Tick after the deadline: the job is requeued (worker presumed dead).
	advance(100 * time.Millisecond)
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if w, inf, _ := s.Stats(); w != 1 || inf != 0 {
		t.Fatalf("after expiry tick: waiting=%d inflight=%d, want 1/0", w, inf)
	}
	// And it can be leased again — no job was lost.
	if job, ok, _ := s.Lease("w2"); !ok || job.ID != "a" {
		t.Fatalf("redelivered lease = %+v,%v", job, ok)
	}
}

// --- multi-node cluster harness (an in-memory network with injectable partitions) ---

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

func (h *netHub) stop() {
	h.mu.Lock()
	h.down = true
	h.mu.Unlock()
}

func makeCluster(t *testing.T, n int, leaseDur, tick time.Duration) (*netHub, []*raft.Raft, []*Service) {
	t.Helper()
	hub := newHub()
	ids := make([]raft.NodeID, n)
	for i := range ids {
		ids[i] = raft.NodeID(i + 1)
	}
	var nodes []*raft.Raft
	var svcs []*Service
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
		s := New(r, leaseDur)
		s.proposeTimeout = 500 * time.Millisecond // bail fast off a dying leader
		hub.register(ids[i], r)
		nodes = append(nodes, r)
		svcs = append(svcs, s)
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
	return hub, nodes, svcs
}

// leaderNode returns the id of the current leader (highest term), or 0 if none.
func leaderNode(nodes []*raft.Raft) raft.NodeID {
	var best raft.NodeID
	var bestTerm uint64
	for _, r := range nodes {
		if st, term := r.Report(); st == raft.Leader && (best == 0 || term > bestTerm) {
			best, bestTerm = raftID(nodes, r), term
		}
	}
	return best
}

func raftID(nodes []*raft.Raft, target *raft.Raft) raft.NodeID {
	for i, r := range nodes {
		if r == target {
			return raft.NodeID(i + 1)
		}
	}
	return 0
}

func leaderSvc(nodes []*raft.Raft, svcs []*Service) *Service {
	id := leaderNode(nodes)
	if id == 0 {
		return nil
	}
	return svcs[int(id)-1]
}

// TestDurableAcrossLeaderKills is the Goal-1 payoff: jobs flow through a 3-node
// cluster while the leader is repeatedly killed. After every kill we require that
// the new leader still holds all committed state — no completed job is lost and
// no job vanishes — and at the end every job has been completed exactly once.
func TestDurableAcrossLeaderKills(t *testing.T) {
	const n, jobs, kills = 3, 20, 12
	hub, nodes, svcs := makeCluster(t, n, 200*time.Millisecond, 50*time.Millisecond)

	if !waitFor(3*time.Second, func() bool { return leaderSvc(nodes, svcs) != nil }) {
		t.Fatal("no initial leader")
	}

	// onLeader runs fn against whichever node is currently leader, retrying
	// across elections until it succeeds or the deadline passes.
	onLeader := func(within time.Duration, fn func(*Service) bool) bool {
		deadline := time.Now().Add(within)
		for time.Now().Before(deadline) {
			if s := leaderSvc(nodes, svcs); s != nil && fn(s) {
				return true
			}
			time.Sleep(10 * time.Millisecond)
		}
		return false
	}

	// Enqueue every job (committed on the cluster).
	for i := 0; i < jobs; i++ {
		id := "j" + strconv.Itoa(i)
		if !onLeader(10*time.Second, func(s *Service) bool { return s.Enqueue(id, nil) == nil }) {
			t.Fatalf("enqueue %s never committed", id)
		}
	}

	acked := 0
	for k := 0; k < kills; k++ {
		// Make a little progress: lease+ack one job on the current leader.
		onLeader(3*time.Second, func(s *Service) bool {
			job, ok, err := s.Lease("w")
			if err != nil {
				return false
			}
			if !ok {
				return true // nothing waiting right now; fine
			}
			if s.Ack(job.ID) != nil {
				return false
			}
			acked++
			return true
		})

		// Kill the current leader.
		old := leaderNode(nodes)
		if old == 0 {
			t.Fatalf("kill %d: no leader to kill", k)
		}
		hub.isolate(old)

		// A new, different leader must emerge from the surviving majority.
		if !waitFor(5*time.Second, func() bool {
			id := leaderNode(nodes)
			return id != 0 && id != old
		}) {
			t.Fatalf("kill %d: no new leader after isolating %d", k, old)
		}

		// Durability check: once the new leader finishes applying its committed
		// backlog, it must still hold every completed job (done >= acked) and
		// account for all jobs. "Committed" (safe in the log on a majority) is
		// immediate; "applied" (reflected in the queryable state machine) lags
		// until the new leader's own-term no-op commits — so we let it settle.
		if !waitFor(3*time.Second, func() bool {
			s := leaderSvc(nodes, svcs)
			if s == nil {
				return false
			}
			w, inf, d := s.Stats()
			return d >= acked && w+inf+d == jobs
		}) {
			s := leaderSvc(nodes, svcs)
			w, inf, d := s.Stats()
			t.Fatalf("kill %d: state not intact after failover: waiting=%d inflight=%d done=%d (acked=%d jobs=%d)", k, w, inf, d, acked, jobs)
		}

		hub.heal() // restore 3 nodes for the next kill
		waitFor(2*time.Second, func() bool { return leaderSvc(nodes, svcs) != nil })
	}

	// Drain the rest: every job must end up done (expiry requeues any stuck lease).
	ok := onLeader(15*time.Second, func(s *Service) bool {
		for {
			job, ok, err := s.Lease("w")
			if err != nil {
				return false
			}
			if ok {
				_ = s.Ack(job.ID)
				continue
			}
			_, _, d := s.Stats()
			return d == jobs
		}
	})
	if !ok {
		s := leaderSvc(nodes, svcs)
		if s != nil {
			w, inf, d := s.Stats()
			t.Fatalf("not fully drained: waiting=%d inflight=%d done=%d (want done=%d)", w, inf, d, jobs)
		}
		t.Fatal("no leader during drain")
	}
	t.Logf("0 lost: all %d jobs completed across %d leader kills", jobs, kills)
}
