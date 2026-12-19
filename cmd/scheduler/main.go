// Command scheduler owns the monitor list. On each monitor's interval it
// publishes a "check this" job — to the durable Raft queue (internal/qnode) when
// QUEUE_NODES is set, otherwise to NATS. It does no checking itself.
//
// QUEUE_NODES, when set, is "id@host:port,..." of the queue cluster's client
// addresses. Leaving it unset keeps the original NATS behaviour, so an existing
// deployment is unchanged until it's configured.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/saimuu1/uptime-monitor/internal/config"
	"github.com/saimuu1/uptime-monitor/internal/env"
	"github.com/saimuu1/uptime-monitor/internal/message"
	"github.com/saimuu1/uptime-monitor/internal/metrics"
	"github.com/saimuu1/uptime-monitor/internal/qnode"
	"github.com/saimuu1/uptime-monitor/internal/store"
)

// publisher sends one check job to wherever the checkers read from.
type publisher func(message.CheckJob)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := store.New(ctx, env.DBURL())
	if err != nil {
		log.Fatalf("database: %v", err)
	}
	defer st.Close()

	pub := buildPublisher(ctx)

	// Seed monitors from config (source of truth on start), then read them back.
	// A missing config is tolerated so you can also run from what's in the DB.
	if cfg, err := config.Load(env.ConfigPath()); err != nil {
		log.Printf("config: %v (using monitors already in the DB)", err)
	} else {
		for _, m := range cfg.StoreMonitors() {
			if _, err := st.UpsertMonitor(ctx, m); err != nil {
				log.Fatalf("seed monitor %q: %v", m.Name, err)
			}
		}
	}

	go metrics.Serve(ctx, env.MetricsAddr())

	log.Printf("scheduler up; reconciling every %s", reconcileInterval)
	reconcile(ctx, st, pub)
	log.Print("scheduler shutdown complete")
}

// buildPublisher returns a queue publisher when QUEUE_NODES is set, else a NATS
// publisher (the default, so the existing deployment is unchanged).
func buildPublisher(ctx context.Context) publisher {
	if nodesEnv := os.Getenv("QUEUE_NODES"); nodesEnv != "" {
		addrs, err := qnode.ParseNodeAddrs(nodesEnv)
		if err != nil {
			log.Fatalf("QUEUE_NODES: %v", err)
		}
		client := qnode.NewClient(addrs)
		context.AfterFunc(ctx, client.Close)
		log.Printf("scheduler: enqueueing jobs to the raft queue (%d nodes)", len(addrs))
		return func(job message.CheckJob) {
			payload, err := json.Marshal(job)
			if err != nil {
				log.Printf("[%s] marshal job: %v", job.Name, err)
				return
			}
			// A stable id per scheduled check (idempotent enqueue dedups a
			// double-fire within the same second).
			id := fmt.Sprintf("%d:%d", job.MonitorID, time.Now().Unix())
			if err := client.Enqueue(id, payload); err != nil {
				log.Printf("[%s] enqueue: %v", job.Name, err)
				return
			}
			metrics.JobsPublished.Inc()
		}
	}

	nc, err := nats.Connect(env.NatsURL(), nats.Name("scheduler"))
	if err != nil {
		log.Fatalf("nats: %v", err)
	}
	context.AfterFunc(ctx, func() { nc.Drain() })
	return func(job message.CheckJob) {
		payload, err := json.Marshal(job)
		if err != nil {
			log.Printf("[%s] marshal job: %v", job.Name, err)
			return
		}
		if err := nc.Publish(message.SubjectCheckRequest, payload); err != nil {
			log.Printf("[%s] publish: %v", job.Name, err)
			return
		}
		metrics.JobsPublished.Inc()
	}
}

const reconcileInterval = 15 * time.Second

// active is one running per-monitor publish loop.
type active struct {
	cancel  context.CancelFunc
	monitor store.Monitor
}

// changed reports whether anything the publish loop bakes into its job changed.
func (a active) changed(m store.Monitor) bool {
	o := a.monitor
	return o.URL != m.URL || o.Method != m.Method || o.Name != m.Name ||
		o.IntervalSeconds != m.IntervalSeconds || o.TimeoutMs != m.TimeoutMs ||
		o.ExpectedStatus != m.ExpectedStatus
}

// reconcile loops until ctx is done, keeping a publish loop running per enabled
// monitor: it starts loops for new monitors, restarts ones whose config
// changed, and stops loops for monitors that were removed or disabled.
func reconcile(ctx context.Context, st *store.Store, pub publisher) {
	running := map[int64]active{}
	start := func(m store.Monitor) {
		loopCtx, cancel := context.WithCancel(ctx)
		running[m.ID] = active{cancel: cancel, monitor: m}
		go publishLoop(loopCtx, pub, m)
	}

	syncOnce := func() {
		monitors, err := st.EnabledMonitors(ctx)
		if err != nil {
			log.Printf("reconcile: %v", err)
			return
		}
		seen := make(map[int64]bool, len(monitors))
		for _, m := range monitors {
			seen[m.ID] = true
			if a, ok := running[m.ID]; !ok {
				log.Printf("now watching [%s] %s", m.Name, m.URL)
				start(m)
			} else if a.changed(m) {
				a.cancel()
				start(m)
			}
		}
		for id, a := range running {
			if !seen[id] {
				log.Printf("stopped watching [%s]", a.monitor.Name)
				a.cancel()
				delete(running, id)
			}
		}
	}

	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	syncOnce() // reconcile immediately, then on each tick
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			syncOnce()
		}
	}
}

func publishLoop(ctx context.Context, pub publisher, m store.Monitor) {
	job := message.CheckJob{
		MonitorID:       m.ID,
		Name:            m.Name,
		URL:             m.URL,
		Method:          m.Method,
		TimeoutMs:       m.TimeoutMs,
		ExpectedStatus:  m.ExpectedStatus,
		ExpectedKeyword: m.ExpectedKeyword,
		SlowThresholdMs: m.SlowThresholdMs,
	}

	ticker := time.NewTicker(time.Duration(m.IntervalSeconds) * time.Second)
	defer ticker.Stop()

	pub(job) // fire once immediately, then on every tick
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pub(job)
		}
	}
}
