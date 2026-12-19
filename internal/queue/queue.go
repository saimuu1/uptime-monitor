// Package queue implements a durable work queue as a deterministic state
// machine, intended to run on top of the Raft log (internal/raft). Every
// mutating operation is a command that Raft replicates, so the queue's state is
// identical on every node and survives crashes.
//
// It provides at-least-once delivery: a worker leases a job, does the work, and
// acks it; if the worker dies, the lease expires and the job is handed to
// someone else. Because a job can therefore run more than once, each job has a
// stable ID so a downstream consumer can ignore duplicates.
//
// Like internal/evaluate, this type is PURE: time is passed in, never read from
// the clock. That's required for a replicated state machine (every replica must
// compute the identical result) and it makes the logic unit-testable without a
// clock, a network, or Raft.
package queue

import (
	"sort"
	"time"
)

// Job is one unit of work. ID is a stable, unique identifier; Payload is opaque
// bytes the queue never interprets.
type Job struct {
	ID      string
	Payload []byte
}

// lease records that a job is currently out with a worker, until expiry.
type lease struct {
	job    Job
	worker string
	expiry time.Time
}

// Queue is the replicated work-queue state machine.
type Queue struct {
	waiting  []Job            // FIFO: jobs ready to be leased
	inflight map[string]lease // jobID -> active lease
	known    map[string]bool  // every jobID ever enqueued (for idempotent enqueue)
	done     map[string]bool  // acked jobIDs (for idempotent ack)
}

// New creates an empty queue.
func New() *Queue {
	return &Queue{
		inflight: map[string]lease{},
		known:    map[string]bool{},
		done:     map[string]bool{},
	}
}

// Enqueue adds a job. It is idempotent: enqueuing an ID that is already waiting,
// leased, or done does nothing — so a retried or duplicated enqueue can never
// create two copies of the same job. Returns true only if the job was newly added.
func (q *Queue) Enqueue(j Job) bool {
	if q.known[j.ID] {
		return false
	}
	q.known[j.ID] = true
	q.waiting = append(q.waiting, j)
	return true
}

// Lease hands the oldest waiting job to a worker and marks it in-flight until
// now+dur. Returns ok=false if nothing is waiting.
func (q *Queue) Lease(worker string, now time.Time, dur time.Duration) (Job, bool) {
	if len(q.waiting) == 0 {
		return Job{}, false
	}
	j := q.waiting[0]
	q.waiting = q.waiting[1:]
	q.inflight[j.ID] = lease{job: j, worker: worker, expiry: now.Add(dur)}
	return j, true
}

// Ack marks a job done and clears its lease. It is idempotent: acking an
// already-done job returns true. Returns false only for a completely unknown job.
func (q *Queue) Ack(jobID string) bool {
	if q.done[jobID] {
		return true
	}
	if _, ok := q.inflight[jobID]; ok {
		delete(q.inflight, jobID)
		q.done[jobID] = true
		return true
	}
	// Known but not in-flight (e.g. acking a job still waiting): still mark done
	// so it can't be leased later. A truly unknown job returns false.
	if q.known[jobID] {
		q.removeWaiting(jobID)
		q.done[jobID] = true
		return true
	}
	return false
}

// Expire requeues every lease whose deadline has passed (the worker is presumed
// dead), making those jobs available again. This is what guarantees no job is
// lost. It must be called from a committed, leader-stamped time (a "tick"),
// never each node's wall clock. Returns how many jobs were requeued.
func (q *Queue) Expire(now time.Time) int {
	var expired []lease
	for id, l := range q.inflight {
		if !now.Before(l.expiry) { // now >= expiry
			expired = append(expired, l)
			delete(q.inflight, id)
		}
	}
	// Go map iteration order is random, but a replicated state machine must put
	// the jobs back in an identical order on every node — otherwise replicas
	// diverge. So sort by (expiry, job ID) before requeuing.
	sort.Slice(expired, func(i, j int) bool {
		if !expired[i].expiry.Equal(expired[j].expiry) {
			return expired[i].expiry.Before(expired[j].expiry)
		}
		return expired[i].job.ID < expired[j].job.ID
	})
	for _, l := range expired {
		q.waiting = append(q.waiting, l.job)
	}
	return len(expired)
}

func (q *Queue) removeWaiting(id string) {
	for i, j := range q.waiting {
		if j.ID == id {
			q.waiting = append(q.waiting[:i], q.waiting[i+1:]...)
			return
		}
	}
}

// WaitingLen, InflightLen, and DoneLen expose counts for tests/observability.
func (q *Queue) WaitingLen() int  { return len(q.waiting) }
func (q *Queue) InflightLen() int { return len(q.inflight) }
func (q *Queue) DoneLen() int     { return len(q.done) }
