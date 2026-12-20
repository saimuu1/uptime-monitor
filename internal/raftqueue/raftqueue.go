// Package raftqueue runs the pure work queue (internal/queue) on top of the Raft
// log (internal/raft), turning it into a durable, replicated work queue.
//
// Each queue operation becomes a command appended to the Raft log. Raft commits
// it (replicating to a majority), then every node applies it to its own copy of
// the queue through the apply callback — so all replicas hold identical queue
// state and the queue survives crashes.
//
// Time determinism: the leader stamps the current time into any command whose
// result depends on it (Lease's deadline, and the periodic Tick that drives
// expiry). Every replica then applies that same stamped time, so lease expiry is
// computed identically everywhere — a replica must never read its own clock
// inside apply, or the replicas would diverge.
package raftqueue

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/queue"
	"github.com/saimuu1/uptime-monitor/internal/raft"
	"github.com/saimuu1/uptime-monitor/internal/raftlog"
)

// ErrNotLeader is returned when a write is attempted on a non-leader node.
var ErrNotLeader = errors.New("raftqueue: not the leader")

// ErrTimeout is returned when a proposed command isn't committed in time.
var ErrTimeout = errors.New("raftqueue: timed out waiting for commit")

type cmdType uint8

const (
	cmdEnqueue cmdType = iota + 1
	cmdLease
	cmdAck
	cmdTick
)

// command is one queue operation, serialized into a Raft log entry.
type command struct {
	Type    cmdType `json:"t"`
	Req     uint64  `json:"r"` // request id, so the leader can match the result to its waiter
	JobID   string  `json:"id,omitempty"`
	Payload []byte  `json:"p,omitempty"`
	Worker  string  `json:"w,omitempty"`
	NowNano int64   `json:"n,omitempty"` // leader-stamped time (Lease, Tick)
	LeaseMs int64   `json:"l,omitempty"`
}

// applyResult is what applying a command produced, delivered back to the waiter.
type applyResult struct {
	job      queue.Job
	ok       bool
	enqueued bool
}

// Service is the durable, replicated work queue.
type Service struct {
	r              *raft.Raft
	leaseDur       time.Duration
	proposeTimeout time.Duration    // how long a client waits for commit+apply
	now            func() time.Time // overridable in tests

	reqBase uint64 // high bits = node id, so request ids are unique cluster-wide

	mu      sync.Mutex
	q       *queue.Queue
	pending map[uint64]chan applyResult
	nextReq uint64

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New wires a queue onto a raft node. Call before the raft node is started
// (it registers the apply callback). The caller starts the raft node, then
// calls Start on this service.
func New(r *raft.Raft, leaseDur time.Duration) *Service {
	s := &Service{
		r:              r,
		leaseDur:       leaseDur,
		proposeTimeout: 3 * time.Second,
		now:            time.Now,
		reqBase:        uint64(r.ID()) << 48, // namespace request ids by node
		q:              queue.New(),
		pending:        map[uint64]chan applyResult{},
		stopCh:         make(chan struct{}),
	}
	r.SetApply(s.apply)
	return s
}

// Start launches the background tick loop that drives lease expiry. A
// tickInterval of 0 disables it (tests drive Tick manually).
func (s *Service) Start(tickInterval time.Duration) {
	if tickInterval <= 0 {
		return
	}
	s.wg.Add(1)
	go s.tickLoop(tickInterval)
}

// Stop halts the tick loop.
func (s *Service) Stop() {
	close(s.stopCh)
	s.wg.Wait()
}

// apply runs on every node for each committed command. It mutates this node's
// queue and, on the leader, delivers the result to the waiting caller.
func (s *Service) apply(msg raft.ApplyMsg) {
	if msg.Type != raftlog.EntryCommand {
		return // skip the leader's election no-ops
	}
	var c command
	if err := json.Unmarshal(msg.Data, &c); err != nil {
		return
	}

	s.mu.Lock()
	var res applyResult
	switch c.Type {
	case cmdEnqueue:
		res.enqueued = s.q.Enqueue(queue.Job{ID: c.JobID, Payload: c.Payload})
	case cmdLease:
		res.job, res.ok = s.q.Lease(c.Worker, time.Unix(0, c.NowNano), time.Duration(c.LeaseMs)*time.Millisecond)
	case cmdAck:
		res.ok = s.q.Ack(c.JobID)
	case cmdTick:
		s.q.Expire(time.Unix(0, c.NowNano))
	}
	if ch, ok := s.pending[c.Req]; ok {
		delete(s.pending, c.Req)
		ch <- res // buffered (cap 1), never blocks
	}
	s.mu.Unlock()
}

// propose appends a command and waits for it to commit and apply. It registers
// the waiter BEFORE proposing, and never holds s.mu while calling into raft, so
// apply (raft-lock -> s.mu) and propose (s.mu, then raft-lock) can't deadlock.
func (s *Service) propose(c command) (applyResult, error) {
	s.mu.Lock()
	s.nextReq++
	c.Req = s.reqBase | s.nextReq
	ch := make(chan applyResult, 1)
	s.pending[c.Req] = ch
	s.mu.Unlock()

	data, err := json.Marshal(c)
	if err != nil {
		s.cancel(c.Req)
		return applyResult{}, err
	}
	if _, _, isLeader := s.r.Propose(data); !isLeader {
		s.cancel(c.Req)
		return applyResult{}, ErrNotLeader
	}
	select {
	case res := <-ch:
		return res, nil
	case <-time.After(s.proposeTimeout):
		s.cancel(c.Req)
		return applyResult{}, ErrTimeout
	case <-s.stopCh:
		s.cancel(c.Req)
		return applyResult{}, ErrTimeout
	}
}

func (s *Service) cancel(req uint64) {
	s.mu.Lock()
	delete(s.pending, req)
	s.mu.Unlock()
}

// Enqueue adds a job (idempotent by id).
func (s *Service) Enqueue(id string, payload []byte) error {
	_, err := s.propose(command{Type: cmdEnqueue, JobID: id, Payload: payload})
	return err
}

// Lease hands the oldest waiting job to worker, or ok=false if none are waiting.
func (s *Service) Lease(worker string) (queue.Job, bool, error) {
	res, err := s.propose(command{
		Type: cmdLease, Worker: worker,
		NowNano: s.now().UnixNano(), LeaseMs: s.leaseDur.Milliseconds(),
	})
	return res.job, res.ok, err
}

// Ack marks a job done (idempotent).
func (s *Service) Ack(id string) error {
	_, err := s.propose(command{Type: cmdAck, JobID: id})
	return err
}

// Tick drives lease expiry using the leader's stamped time. Called periodically
// by the tick loop; exported so tests can drive it deterministically.
func (s *Service) Tick() error {
	_, err := s.propose(command{Type: cmdTick, NowNano: s.now().UnixNano()})
	return err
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

// Handler processes one leased job. Returning nil acks the job (it's done);
// returning an error leaves the job leased, so it is redelivered once its lease
// expires — this is what makes delivery at-least-once even if a worker crashes
// (a crash is just "never returned nil").
type Handler func(queue.Job) error

// RunWorker leases jobs and runs them through h until ctx is cancelled. It only
// acks a job when h returns nil. (Simple polling: it leases on a fixed interval;
// a production version would avoid proposing empty leases when idle.)
func (s *Service) RunWorker(ctx context.Context, worker string, poll time.Duration, h Handler) {
	t := time.NewTicker(poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			job, ok, err := s.Lease(worker)
			if err != nil || !ok {
				continue
			}
			if h(job) == nil {
				_ = s.Ack(job.ID)
			}
		}
	}
}

// Stats returns the queue's counts (for tests/observability).
func (s *Service) Stats() (waiting, inflight, done int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.q.WaitingLen(), s.q.InflightLen(), s.q.DoneLen()
}
