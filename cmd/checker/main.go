// Command checker performs checks. It gets jobs from the durable Raft queue
// (internal/qnode) when QUEUE_NODES is set, otherwise from a NATS queue group,
// runs the HTTP check, and publishes the result to the evaluator over NATS. It
// is stateless, so you can run as many instances as you like.
//
// QUEUE_NODES, when set, is "id@host:port,..." of the queue cluster's client
// addresses. Leaving it unset keeps the original NATS behaviour.
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/saimuu1/uptime-monitor/internal/check"
	"github.com/saimuu1/uptime-monitor/internal/env"
	"github.com/saimuu1/uptime-monitor/internal/message"
	"github.com/saimuu1/uptime-monitor/internal/metrics"
	"github.com/saimuu1/uptime-monitor/internal/qnode"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	region := env.Region()

	// Results always go to the evaluator over NATS (moving that path is Goal 2).
	nc, err := nats.Connect(env.NatsURL(), nats.Name("checker-"+region))
	if err != nil {
		log.Fatalf("nats: %v", err)
	}
	defer nc.Drain()

	go metrics.Serve(ctx, env.MetricsAddr())

	// Queue mode: lease jobs from the durable Raft queue.
	if nodesEnv := os.Getenv("QUEUE_NODES"); nodesEnv != "" {
		addrs, err := qnode.ParseNodeAddrs(nodesEnv)
		if err != nil {
			log.Fatalf("QUEUE_NODES: %v", err)
		}
		client := qnode.NewClient(addrs)
		defer client.Close()
		log.Printf("checker up (region=%s), leasing jobs from the raft queue", region)
		leaseLoop(ctx, client, nc, region)
		log.Print("checker shutdown complete")
		return
	}

	// Default: NATS queue-group subscribe (each job goes to one checker).
	sub, err := nc.QueueSubscribe(message.SubjectCheckRequest, message.QueueCheckers, func(msg *nats.Msg) {
		var job message.CheckJob
		if err := json.Unmarshal(msg.Data, &job); err != nil {
			log.Printf("bad job: %v", err)
			return
		}
		_ = process(ctx, nc, region, "", job)
	})
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()

	log.Printf("checker up (region=%s), waiting for jobs", region)
	<-ctx.Done()
	log.Print("checker shutdown complete")
}

// leaseLoop pulls jobs from the durable queue, runs them, and acks only on
// success. A failure (or a crash) leaves the job unacked, so it is redelivered —
// at-least-once delivery.
func leaseLoop(ctx context.Context, client *qnode.Client, nc *nats.Conn, region string) {
	worker := "checker-" + region
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		job, ok, err := client.Lease(worker)
		if err != nil || !ok {
			select {
			case <-ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}

		var cj message.CheckJob
		if err := json.Unmarshal(job.Payload, &cj); err != nil {
			log.Printf("bad job payload %s: %v", job.ID, err)
			_ = client.Ack(job.ID) // poison message: drop it rather than loop forever
			continue
		}
		if process(ctx, nc, region, job.ID, cj) == nil {
			if err := client.Ack(job.ID); err != nil {
				log.Printf("ack %s: %v", job.ID, err)
			}
		}
	}
}

// process runs one check and publishes the result to the evaluator. It returns
// an error if the result couldn't be published, so the queue can redeliver.
func process(ctx context.Context, nc *nats.Conn, region, jobID string, job message.CheckJob) error {
	res := check.Do(ctx, check.Monitor{
		ID:              job.MonitorID,
		Name:            job.Name,
		URL:             job.URL,
		Method:          job.Method,
		Timeout:         time.Duration(job.TimeoutMs) * time.Millisecond,
		ExpectedStatus:  job.ExpectedStatus,
		ExpectedKeyword: job.ExpectedKeyword,
	})

	result := message.CheckResult{
		MonitorID:       job.MonitorID,
		JobID:           jobID,
		Name:            job.Name,
		URL:             job.URL,
		Region:          region,
		CheckedAt:       time.Now(),
		Up:              res.Up,
		StatusCode:      res.StatusCode,
		LatencyMs:       res.LatencyMs,
		Error:           res.Err,
		CertExpiry:      res.CertExpiry,
		SlowThresholdMs: job.SlowThresholdMs,
	}

	payload, err := json.Marshal(result)
	if err != nil {
		log.Printf("[%s] marshal result: %v", job.Name, err)
		return err
	}
	if err := nc.Publish(message.SubjectCheckResult, payload); err != nil {
		log.Printf("[%s] publish result: %v", job.Name, err)
		return err
	}

	outcome := "up"
	if !res.Up {
		outcome = "down"
	}
	metrics.ChecksTotal.WithLabelValues(region, outcome).Inc()
	metrics.CheckLatency.WithLabelValues(region).Observe(float64(res.LatencyMs))
	log.Printf("checked [%s] -> %s (%dms)", job.Name, outcome, res.LatencyMs)
	return nil
}
