package raftqueue

import (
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
		ElectionTimeoutMin: 20 * time.Millisecond,
		ElectionTimeoutMax: 40 * time.Millisecond,
		HeartbeatInterval:  10 * time.Millisecond,
		TickInterval:       5 * time.Millisecond,
	}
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
