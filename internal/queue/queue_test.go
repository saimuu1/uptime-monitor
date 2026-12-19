package queue

import (
	"testing"
	"time"
)

func job(id string) Job { return Job{ID: id, Payload: []byte(id)} }

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestEnqueueLeaseAck(t *testing.T) {
	q := New()
	q.Enqueue(job("a"))
	q.Enqueue(job("b"))
	if q.WaitingLen() != 2 {
		t.Fatalf("waiting = %d, want 2", q.WaitingLen())
	}

	j, ok := q.Lease("w1", t0, time.Minute)
	if !ok || j.ID != "a" {
		t.Fatalf("lease = %+v,%v; want job a", j, ok)
	}
	if q.WaitingLen() != 1 || q.InflightLen() != 1 {
		t.Fatalf("after lease: waiting=%d inflight=%d", q.WaitingLen(), q.InflightLen())
	}

	if !q.Ack("a") {
		t.Fatal("ack a should succeed")
	}
	if q.InflightLen() != 0 || q.DoneLen() != 1 {
		t.Fatalf("after ack: inflight=%d done=%d", q.InflightLen(), q.DoneLen())
	}
	// b is still waiting and leasable.
	if j, ok := q.Lease("w1", t0, time.Minute); !ok || j.ID != "b" {
		t.Fatalf("lease b = %+v,%v", j, ok)
	}
}

func TestIdempotentEnqueue(t *testing.T) {
	q := New()
	if !q.Enqueue(job("a")) {
		t.Fatal("first enqueue should be new")
	}
	if q.Enqueue(job("a")) {
		t.Fatal("second enqueue of same ID must be a no-op")
	}
	if q.WaitingLen() != 1 {
		t.Fatalf("waiting = %d, want 1 (no duplicate)", q.WaitingLen())
	}
	// Re-enqueuing an ID that's leased or done also does nothing.
	q.Lease("w1", t0, time.Minute)
	if q.Enqueue(job("a")) {
		t.Fatal("enqueue of in-flight ID must be a no-op")
	}
	q.Ack("a")
	if q.Enqueue(job("a")) {
		t.Fatal("enqueue of done ID must be a no-op")
	}
}

func TestLeaseEmptyReturnsFalse(t *testing.T) {
	q := New()
	if _, ok := q.Lease("w1", t0, time.Minute); ok {
		t.Fatal("lease on empty queue should return ok=false")
	}
}

func TestExpireRedelivers(t *testing.T) {
	q := New()
	q.Enqueue(job("a"))
	q.Lease("w1", t0, time.Minute) // leased until t0+1m

	// Before expiry: nothing requeued.
	if n := q.Expire(t0.Add(30 * time.Second)); n != 0 {
		t.Fatalf("expire before deadline requeued %d, want 0", n)
	}
	if q.WaitingLen() != 0 {
		t.Fatal("job should still be in-flight")
	}

	// After expiry: the job comes back (worker presumed dead).
	if n := q.Expire(t0.Add(2 * time.Minute)); n != 1 {
		t.Fatalf("expire after deadline requeued %d, want 1", n)
	}
	if q.WaitingLen() != 1 || q.InflightLen() != 0 {
		t.Fatalf("after expire: waiting=%d inflight=%d", q.WaitingLen(), q.InflightLen())
	}
	// And it can be leased again.
	if j, ok := q.Lease("w2", t0.Add(2*time.Minute), time.Minute); !ok || j.ID != "a" {
		t.Fatalf("release = %+v,%v", j, ok)
	}
}

// TestAckAfterExpireIsIdempotent is the at-least-once duplicate case: a worker
// finishes but its lease expires and the job is handed to a second worker before
// the first worker's ack lands. The job must end up done exactly once.
func TestAckAfterExpireIsIdempotent(t *testing.T) {
	q := New()
	q.Enqueue(job("a"))
	q.Lease("w1", t0, time.Minute)                    // w1 leases
	q.Expire(t0.Add(2 * time.Minute))                 // w1's lease expires -> back to waiting
	q.Lease("w2", t0.Add(2*time.Minute), time.Minute) // w2 leases the retry

	// w1's late ack lands first.
	if !q.Ack("a") {
		t.Fatal("w1 ack should succeed")
	}
	// w2's ack lands later — idempotent, still true, no double-done.
	if !q.Ack("a") {
		t.Fatal("w2 ack should be idempotent true")
	}
	if q.DoneLen() != 1 {
		t.Fatalf("done = %d, want exactly 1", q.DoneLen())
	}
	if q.InflightLen() != 0 || q.WaitingLen() != 0 {
		t.Fatalf("queue should be empty: waiting=%d inflight=%d", q.WaitingLen(), q.InflightLen())
	}
}

func TestAckUnknownReturnsFalse(t *testing.T) {
	q := New()
	if q.Ack("nope") {
		t.Fatal("acking an unknown job should return false")
	}
}

// TestExpireIsDeterministic proves that requeuing multiple expired leases is
// order-stable regardless of Go's random map iteration — the property that lets
// every Raft replica stay identical. We run the same scenario on two separate
// queues and require identical resulting waiting order.
func TestExpireIsDeterministic(t *testing.T) {
	build := func() *Queue {
		q := New()
		for _, id := range []string{"a", "b", "c", "d", "e"} {
			q.Enqueue(job(id))
			q.Lease("w", t0, time.Minute) // each leased with the SAME expiry
		}
		return q
	}
	order := func(q *Queue) []string {
		q.Expire(t0.Add(2 * time.Minute)) // all five expire at once
		var got []string
		for _, j := range q.waiting {
			got = append(got, j.ID)
		}
		return got
	}

	first := order(build())
	// Same inputs must always yield the same requeue order (sorted by expiry, ID).
	for i := 0; i < 20; i++ {
		got := order(build())
		if len(got) != len(first) {
			t.Fatalf("length changed: %v vs %v", got, first)
		}
		for k := range got {
			if got[k] != first[k] {
				t.Fatalf("non-deterministic requeue order: %v vs %v", got, first)
			}
		}
	}
	// And since all expiries tie, the tiebreak is job ID ascending.
	want := []string{"a", "b", "c", "d", "e"}
	for k := range want {
		if first[k] != want[k] {
			t.Fatalf("requeue order = %v, want %v", first, want)
		}
	}
}
