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
// performs those effects (writes the DB, sends alerts); followers discard them
// and just keep their state in lock-step.
//
// Time determinism: the leader stamps the current time into every command, and
// every replica applies that same stamped time. A replica must never read its
// own clock inside apply, or the replicas would diverge.
//
// Two mechanical constraints shape the code:
//   - apply() is invoked by raft while it holds raft's own lock, so apply must
//     never call back into raft (that would deadlock). Leadership is therefore
//     read from a cached atomic flag kept current by the OnState callback, not
//     by asking raft at apply time.
//   - Effects do real I/O (database, email) which is far too slow to run under a
//     lock in the apply path. apply only appends the effects to an in-memory
//     outbox; a separate goroutine drains it and performs them outside any lock.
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
)

// command is one evaluator input, serialized into a Raft log entry. Only the
// input is replicated; the resulting Effects are recomputed on each node.
type command struct {
	Type    cmdType              `json:"t"`
	Req     uint64               `json:"q"` // request id, so the leader can wake its waiter on apply
	NowNano int64                `json:"n"` // leader-stamped time
	Result  *message.CheckResult `json:"r,omitempty"`
}

// Perform executes one effect (write the DB, send the alert). It runs on the
// leader only, outside any lock, one effect at a time in commit order.
type Perform func(ctx context.Context, e evalcore.Effect)

// Service is the replicated evaluator.
type Service struct {
	r              *raft.Raft
	core           *evalcore.Core
	now            func() time.Time // overridable in tests
	proposeTimeout time.Duration
	perform        Perform

	isLeader atomic.Bool

	mu      sync.Mutex
	pending map[uint64]chan struct{}
	nextReq uint64
	outbox  []evalcore.Effect // committed effects awaiting dispatch (leader only)
	drained *sync.Cond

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
		pending:        map[uint64]chan struct{}{},
		stopCh:         make(chan struct{}),
	}
	s.drained = sync.NewCond(&s.mu)
	r.SetApply(s.apply)
	r.SetOnState(func(_ raft.NodeID, st raft.State, _ uint64) {
		s.isLeader.Store(st == raft.Leader)
	})
	return s
}

// SetDispatcher registers the effect performer. Call before Start. With no
// dispatcher the leader still computes effects but performs nothing (useful in
// tests that only assert replicated state).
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

// Stop halts the tick and dispatch loops (after draining already-queued effects).
func (s *Service) Stop() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	s.drained.Broadcast()
	s.mu.Unlock()
	close(s.stopCh)
	s.wg.Wait()
}

// apply runs on every node for each committed command. It mutates this node's
// core and, on the leader, queues the resulting effects for dispatch and wakes
// the proposing caller. Held locks: raft's (by the caller) then s.mu — never the
// other way round, so it can't deadlock against propose.
func (s *Service) apply(msg raft.ApplyMsg) {
	if msg.Type != raftlog.EntryCommand {
		return // skip election no-ops
	}
	var c command
	if err := json.Unmarshal(msg.Data, &c); err != nil {
		return
	}
	now := time.Unix(0, c.NowNano)

	s.mu.Lock()
	var fx []evalcore.Effect
	switch c.Type {
	case cmdResult:
		if c.Result != nil {
			fx = s.core.ApplyResult(now, *c.Result)
		}
	case cmdTick:
		fx = s.core.Tick(now)
	}
	// Only the leader performs side effects. Followers compute them (the core
	// call above) but throw them away.
	if s.isLeader.Load() && len(fx) > 0 {
		s.outbox = append(s.outbox, fx...)
		s.drained.Signal()
	}
	if ch, ok := s.pending[c.Req]; ok {
		delete(s.pending, c.Req)
		close(ch)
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
	c.Req = s.nextReq
	ch := make(chan struct{})
	s.pending[c.Req] = ch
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
	delete(s.pending, req)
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

// dispatchLoop drains the outbox and performs effects outside any lock, in
// commit order. Keeping I/O off the apply path means a slow database write or
// email send never stalls raft replication.
func (s *Service) dispatchLoop() {
	defer s.wg.Done()
	for {
		s.mu.Lock()
		for len(s.outbox) == 0 && !s.stopped {
			s.drained.Wait()
		}
		if s.stopped && len(s.outbox) == 0 {
			s.mu.Unlock()
			return
		}
		batch := s.outbox
		s.outbox = nil
		s.mu.Unlock()

		for _, e := range batch {
			if s.perform != nil {
				s.perform(context.Background(), e)
			}
		}
	}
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
