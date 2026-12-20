// Package rafteval runs the pure evaluator state machine (internal/evalcore) on
// top of the Raft log (internal/raft), turning the evaluator from a single
// point of failure into a replicated service: three nodes hold identical
// incident/alert state, and if the leader dies another takes over with that
// state already in hand.
//
// Each input becomes a command appended to the Raft log — a check Result, or a
// periodic Tick. Raft commits it (replicating to a majority), then every node
// applies it to its own copy of the core through the apply callback, so all
// replicas compute the identical set of Effects. Only the leader actually
// performs those effects (writes the DB, sends alerts); followers keep their
// state in lock-step, ready to take over.
//
// Time determinism: the leader stamps the current time into every command, and
// every replica applies that same stamped time. A replica must never read its
// own clock inside apply, or the replicas would diverge.
//
// Exactly-once-ish dispatch across failover. Naively gating dispatch on "am I
// the leader right now" double-fires alerts when leadership flips at a committed
// transition. Instead each effect-producing command gets a monotonic sequence
// number, assigned deterministically inside apply, so every node agrees on it.
// The leader performs batches in order and then records an AckDispatch(seq)
// command; once that commits, every node prunes the acked batch and advances
// lastAcked. On failover the new leader redispatches only batches past lastAcked.
// The one irreducible window — a leader performs a side effect then dies before
// its ack commits — becomes a rare *duplicate*, which idempotent DB writes
// absorb. That's effectively-once; true exactly-once against an external world
// (email) is impossible without idempotency on that side.
//
// Two mechanical constraints shape the code:
//   - apply() is invoked by raft while it holds raft's own lock, so apply must
//     never call back into raft. Leadership is read from a cached atomic flag
//     kept current by the OnState callback, not by asking raft at apply time.
//   - effects do real I/O (database, email), far too slow to run under a lock in
//     the apply path, so a separate goroutine performs them outside any lock.
package rafteval

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/evalcore"
	"github.com/saimuu1/uptime-monitor/internal/evaluate"
	"github.com/saimuu1/uptime-monitor/internal/message"
	"github.com/saimuu1/uptime-monitor/internal/raft"
	"github.com/saimuu1/uptime-monitor/internal/raftlog"
)

// ErrNotLeader is returned when an input is submitted to a non-leader node.
var ErrNotLeader = errors.New("rafteval: not the leader")

// ErrTimeout is returned when a proposed command isn't committed+applied in time.
var ErrTimeout = errors.New("rafteval: timed out waiting for commit")

type cmdType uint8

const (
	cmdResult cmdType = iota + 1
	cmdTick
	cmdAck // records that the leader has dispatched effects through Seq
)

// command is one entry in the Raft log. For Result/Tick only the input is
// replicated; the resulting Effects are recomputed on each node. Ack carries the
// highest dispatched sequence number.
type command struct {
	Type    cmdType              `json:"t"`
	Req     uint64               `json:"q,omitempty"` // request id, to wake the proposing waiter on apply
	NowNano int64                `json:"n,omitempty"` // leader-stamped time
	Seq     uint64               `json:"s,omitempty"` // for cmdAck
	Result  *message.CheckResult `json:"r,omitempty"`
}

// Perform executes one effect (write the DB, send the alert). It runs on the
// leader only, outside any lock, one effect at a time in commit order.
type Perform func(ctx context.Context, e evalcore.Effect)

// batch is one committed command's effects, tagged with its sequence number.
type batch struct {
	seq uint64
	fx  []evalcore.Effect
}

// Service is the replicated evaluator.
type Service struct {
	r              *raft.Raft
	core           *evalcore.Core
	now            func() time.Time // overridable in tests
	proposeTimeout time.Duration
	perform        Perform
	ackEnabled     bool // false only in fault-injection tests: perform but skip the ack

	isLeader atomic.Bool

	reqBase uint64 // high bits = node id, so request ids are unique cluster-wide

	mu      sync.Mutex
	cond    *sync.Cond
	waiters map[uint64]chan struct{}
	nextReq uint64

	// Effect-dispatch bookkeeping.
	queue            []batch // committed, unacked effect batches, seq-ascending
	nextSeq          uint64  // replicated: seq assigned to the last effect batch
	lastAcked        uint64  // replicated via cmdAck: highest dispatched+acked seq
	performedThrough uint64  // LOCAL: highest seq this node has performed (leader only)
	leaderActive     bool    // LOCAL: tracks the follower->leader edge

	stopCh  chan struct{}
	stopped bool
	wg      sync.WaitGroup
}

// New wires an evaluator core onto a raft node. Call before the raft node is
// started: it registers the apply and state-change callbacks. cfg/certWarnDays
// tune the underlying engine (see internal/evalcore).
func New(r *raft.Raft, cfg evaluate.Config, certWarnDays int) *Service {
	s := &Service{
		r:              r,
		core:           evalcore.New(cfg, certWarnDays),
		now:            time.Now,
		proposeTimeout: 3 * time.Second,
		ackEnabled:     true,
		reqBase:        uint64(r.ID()) << 48, // namespace request ids by node
		waiters:        map[uint64]chan struct{}{},
		stopCh:         make(chan struct{}),
	}
	s.cond = sync.NewCond(&s.mu)
	r.SetApply(s.apply)
	r.SetOnState(func(_ raft.NodeID, st raft.State, _ uint64) {
		leader := st == raft.Leader
		s.isLeader.Store(leader)
		s.mu.Lock()
		// On the follower->leader edge, rewind the local dispatch cursor to the
		// last acked seq so this node redispatches every batch the previous
		// leader may not have finished acking.
		if leader && !s.leaderActive {
			s.performedThrough = s.lastAcked
		}
		s.leaderActive = leader
		s.cond.Broadcast()
		s.mu.Unlock()
	})
	return s
}

// SetDispatcher registers the effect performer. Call before Start.
func (s *Service) SetDispatcher(p Perform) { s.perform = p }

// Seed registers a monitor's known starting state. It mutates local state
// directly (not through the log), so it must be called identically on every
// node — typically from the same shared database — before Start and before any
// results are proposed.
func (s *Service) Seed(id int64, name, url string, open bool) {
	s.mu.Lock()
	s.core.Seed(id, name, url, open)
	s.mu.Unlock()
}

// Start launches the dispatch loop and (if tickInterval > 0) the tick loop that
// drives periodic re-evaluation so a pending up/down change still commits once
// its stability window elapses. A tickInterval of 0 lets tests drive Tick.
func (s *Service) Start(tickInterval time.Duration) {
	s.wg.Add(1)
	go s.dispatchLoop()
	if tickInterval > 0 {
		s.wg.Add(1)
		go s.tickLoop(tickInterval)
	}
}

// Stop halts the tick and dispatch loops.
func (s *Service) Stop() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	s.cond.Broadcast()
	s.mu.Unlock()
	close(s.stopCh)
	s.wg.Wait()
}

// apply runs on every node for each committed command, under raft's lock. It
// mutates this node's core, assigns effect batches their sequence number, prunes
// acked batches, and wakes the proposing caller. It locks s.mu (raft-lock ->
// s.mu, never the other way) so it can't deadlock against propose.
func (s *Service) apply(msg raft.ApplyMsg) {
	if msg.Type != raftlog.EntryCommand {
		return // skip election no-ops
	}
	var c command
	if err := json.Unmarshal(msg.Data, &c); err != nil {
		return
	}

	s.mu.Lock()
	switch c.Type {
	case cmdResult, cmdTick:
		now := time.Unix(0, c.NowNano)
		var fx []evalcore.Effect
		if c.Type == cmdResult {
			if c.Result != nil {
				fx = s.core.ApplyResult(now, *c.Result)
			}
		} else {
			fx = s.core.Tick(now)
		}
		if len(fx) > 0 {
			s.nextSeq++
			s.queue = append(s.queue, batch{seq: s.nextSeq, fx: fx})
			s.cond.Broadcast() // wake the dispatch loop (it checks leadership itself)
		}
		if ch, ok := s.waiters[c.Req]; ok {
			delete(s.waiters, c.Req)
			close(ch)
		}
	case cmdAck:
		if c.Seq > s.lastAcked {
			s.lastAcked = c.Seq
		}
		if c.Seq > s.performedThrough {
			s.performedThrough = c.Seq
		}
		i := 0
		for i < len(s.queue) && s.queue[i].seq <= c.Seq {
			i++
		}
		if i > 0 {
			s.queue = append([]batch(nil), s.queue[i:]...)
		}
	}
	s.mu.Unlock()
}

// propose appends a command and waits for it to commit and apply on this node.
// It registers the waiter BEFORE proposing and never holds s.mu while calling
// into raft, so apply (raft-lock -> s.mu) and propose (s.mu, then raft-lock)
// can't deadlock.
func (s *Service) propose(c command) error {
	s.mu.Lock()
	s.nextReq++
	c.Req = s.reqBase | s.nextReq
	ch := make(chan struct{})
	s.waiters[c.Req] = ch
	s.mu.Unlock()

	data, err := json.Marshal(c)
	if err != nil {
		s.cancel(c.Req)
		return err
	}
	if _, _, isLeader := s.r.Propose(data); !isLeader {
		s.cancel(c.Req)
		return ErrNotLeader
	}
	select {
	case <-ch:
		return nil
	case <-time.After(s.proposeTimeout):
		s.cancel(c.Req)
		return ErrTimeout
	case <-s.stopCh:
		s.cancel(c.Req)
		return ErrTimeout
	}
}

func (s *Service) cancel(req uint64) {
	s.mu.Lock()
	delete(s.waiters, req)
	s.mu.Unlock()
}

// ApplyResult submits one check result to the cluster. It succeeds only on the
// leader; followers return ErrNotLeader (the leader will replicate it to them).
func (s *Service) ApplyResult(r message.CheckResult) error {
	rr := r
	return s.propose(command{Type: cmdResult, NowNano: s.now().UnixNano(), Result: &rr})
}

// Tick drives periodic re-evaluation using the leader's stamped time. Exported
// so tests can drive it deterministically.
func (s *Service) Tick() error {
	return s.propose(command{Type: cmdTick, NowNano: s.now().UnixNano()})
}

func (s *Service) tickLoop(interval time.Duration) {
	defer s.wg.Done()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-t.C:
			_ = s.Tick() // only the leader's tick commits; followers no-op
		}
	}
}

// dispatchLoop performs committed effect batches in sequence order, on the
// leader only, outside any lock. After performing a batch it records an ack in
// the Raft log so a future leader won't redispatch it. Keeping I/O off the apply
// path means a slow database write or email send never stalls raft replication.
func (s *Service) dispatchLoop() {
	defer s.wg.Done()
	for {
		s.mu.Lock()
		for !s.stopped && !(s.isLeader.Load() && s.hasWorkLocked()) {
			s.cond.Wait()
		}
		if s.stopped {
			s.mu.Unlock()
			return
		}
		b, ok := s.nextBatchLocked()
		if !ok {
			s.mu.Unlock()
			continue
		}
		s.mu.Unlock()

		for _, e := range b.fx {
			if s.perform != nil {
				s.perform(context.Background(), e)
			}
		}

		s.mu.Lock()
		if b.seq > s.performedThrough {
			s.performedThrough = b.seq
		}
		ack := s.ackEnabled
		s.mu.Unlock()

		if ack {
			s.proposeAck(b.seq)
		}
	}
}

// hasWorkLocked / nextBatchLocked find the lowest-seq batch this node has not yet
// performed. Caller holds s.mu.
func (s *Service) hasWorkLocked() bool {
	for _, b := range s.queue {
		if b.seq > s.performedThrough {
			return true
		}
	}
	return false
}

func (s *Service) nextBatchLocked() (batch, bool) {
	for _, b := range s.queue {
		if b.seq > s.performedThrough {
			return b, true
		}
	}
	return batch{}, false
}

// proposeAck records a dispatch ack in the log. Best-effort: if this node is no
// longer the leader the propose is dropped, and the real leader will redispatch
// and ack. It must not hold s.mu (it calls into raft).
func (s *Service) proposeAck(seq uint64) {
	data, err := json.Marshal(command{Type: cmdAck, Seq: seq})
	if err != nil {
		return
	}
	s.r.Propose(data)
}

// Up reports a monitor's last committed up-state on this node (for
// tests/observability); ok is false for an unknown monitor.
func (s *Service) Up(monitorID int64) (up, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.core.Up(monitorID)
}

// IsLeader reports whether this node currently believes it is the leader.
func (s *Service) IsLeader() bool { return s.isLeader.Load() }

// pendingDispatch reports how many committed effect batches are not yet acked
// cluster-wide (for tests/observability).
func (s *Service) pendingDispatch() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.queue)
}
