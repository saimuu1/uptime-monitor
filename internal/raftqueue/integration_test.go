package raftqueue

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/check"
	"github.com/saimuu1/uptime-monitor/internal/message"
	"github.com/saimuu1/uptime-monitor/internal/queue"
)

// TestRealChecksRunOnQueue wires the actual uptime-monitor check pipeline onto
// the durable queue: real CheckJob payloads are enqueued, worker goroutines
// lease them and run the real check.Do against a live local HTTP server, then
// ack. It proves the real monitoring work runs on the Raft-backed queue.
func TestRealChecksRunOnQueue(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	_, nodes, svcs := makeCluster(t, 1, 200*time.Millisecond, 50*time.Millisecond)
	if !waitFor(3*time.Second, func() bool { return leaderSvc(nodes, svcs) != nil }) {
		t.Fatal("no leader")
	}
	s := leaderSvc(nodes, svcs)

	const N = 10
	for i := 0; i < N; i++ {
		cj := message.CheckJob{
			MonitorID: int64(i), Name: "m" + strconv.Itoa(i), URL: srv.URL,
			Method: "GET", TimeoutMs: 2000, ExpectedStatus: 200,
		}
		payload, _ := json.Marshal(cj)
		if err := s.Enqueue("check-"+strconv.Itoa(i), payload); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}

	var mu sync.Mutex
	results := map[string]check.Result{}
	handler := func(j queue.Job) error {
		var cj message.CheckJob
		if err := json.Unmarshal(j.Payload, &cj); err != nil {
			return err
		}
		res := check.Do(context.Background(), check.Monitor{
			ID: cj.MonitorID, Name: cj.Name, URL: cj.URL, Method: cj.Method,
			Timeout: time.Duration(cj.TimeoutMs) * time.Millisecond, ExpectedStatus: cj.ExpectedStatus,
		})
		mu.Lock()
		if _, seen := results[j.ID]; !seen {
			results[j.ID] = res
		}
		mu.Unlock()
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for w := 0; w < 3; w++ {
		go s.RunWorker(ctx, "w"+strconv.Itoa(w), 5*time.Millisecond, handler)
	}

	if !waitFor(10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(results) == N
	}) {
		mu.Lock()
		got := len(results)
		mu.Unlock()
		t.Fatalf("only %d/%d checks ran through the queue", got, N)
	}

	mu.Lock()
	defer mu.Unlock()
	for id, res := range results {
		if !res.Up || res.StatusCode != 200 {
			t.Fatalf("%s: up=%v status=%d, want up/200", id, res.Up, res.StatusCode)
		}
	}
}

var errSimulatedCrash = errors.New("simulated crash before ack")

// TestAtLeastOnceAndDedup proves the end-to-end at-least-once guarantee with the
// real worker loop: one job's worker "does the work but crashes before acking"
// (returns an error on its first attempt), so the job is redelivered and runs a
// second time — yet dedup by job ID means its result is recorded only once.
func TestAtLeastOnceAndDedup(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	_, nodes, svcs := makeCluster(t, 1, 150*time.Millisecond, 40*time.Millisecond)
	if !waitFor(3*time.Second, func() bool { return leaderSvc(nodes, svcs) != nil }) {
		t.Fatal("no leader")
	}
	s := leaderSvc(nodes, svcs)

	const N = 5
	const flaky = "c0"
	for i := 0; i < N; i++ {
		if err := s.Enqueue("c"+strconv.Itoa(i), []byte(srv.URL)); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}

	var mu sync.Mutex
	attempts := map[string]int{}
	inserted := map[string]bool{}
	insertCount := 0
	handler := func(j queue.Job) error {
		mu.Lock()
		attempts[j.ID]++
		att := attempts[j.ID]
		if !inserted[j.ID] { // dedup: record a job's result only once
			inserted[j.ID] = true
			insertCount++
		}
		mu.Unlock()

		// The flaky job finishes its work but "crashes" before acking the first
		// time, so it will be redelivered.
		if j.ID == flaky && att == 1 {
			return errSimulatedCrash
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for w := 0; w < 2; w++ {
		go s.RunWorker(ctx, "w"+strconv.Itoa(w), 5*time.Millisecond, handler)
	}

	// Every job finishes, and the flaky one was delivered at least twice.
	if !waitFor(10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(inserted) == N && attempts[flaky] >= 2
	}) {
		mu.Lock()
		t.Fatalf("not satisfied: inserted=%d attempts[%s]=%d", len(inserted), flaky, attempts[flaky])
		mu.Unlock()
	}

	mu.Lock()
	defer mu.Unlock()
	// Despite the flaky job running >= 2 times, dedup recorded exactly N results.
	if insertCount != N {
		t.Fatalf("insertCount = %d, want %d — dedup failed to suppress the duplicate", insertCount, N)
	}
	if attempts[flaky] < 2 {
		t.Fatalf("flaky job attempts = %d, want >= 2 (should have been redelivered)", attempts[flaky])
	}
	t.Logf("at-least-once: %q ran %d times, dedup kept results at exactly %d", flaky, attempts[flaky], insertCount)
}
