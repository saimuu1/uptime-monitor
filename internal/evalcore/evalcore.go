// Package evalcore is the evaluator's decision logic as a deterministic state
// machine, intended to run on top of the Raft log (internal/raft) so that three
// evaluator nodes hold identical incident state and no single one is a point of
// failure.
//
// Today cmd/evaluator does four things in one goroutine: runs the consensus
// engine (internal/evaluate), reads the wall clock, writes the database, and
// sends alerts. Only the first is pure. This package pulls the engine plus all
// the per-monitor bookkeeping (cert/slow warnings, incident start time, dedup)
// into one PURE type:
//
//   - Time is passed in (every command carries a leader-stamped `now`), never
//     read from the clock.
//   - It performs no I/O. Instead each command returns an ordered list of
//     Effects — "store this check", "open an incident", "send this alert" —
//     that describe what should happen. The caller performs them.
//
// That split is what makes replication possible: every replica applies the same
// commands in the same order and computes the identical Effects, but only the
// leader actually performs them (writes the DB, sends the email). Followers
// discard the Effects and just keep their state in lock-step, ready to take over.
package evalcore

import (
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/alert"
	"github.com/saimuu1/uptime-monitor/internal/check"
	"github.com/saimuu1/uptime-monitor/internal/evaluate"
	"github.com/saimuu1/uptime-monitor/internal/message"
)

// Effect is one thing the caller should do as a result of a command. Effects are
// pure data (no I/O happens inside this package); the leader performs them and
// followers throw them away.
type Effect interface{ effect() }

// StoreCheck: persist the raw check result (append-only history).
type StoreCheck struct {
	MonitorID int64
	Region    string
	CheckedAt time.Time
	Result    check.Result
}

// SetCertExpiry: record a monitor's latest observed TLS cert expiry.
type SetCertExpiry struct {
	MonitorID int64
	Expiry    time.Time
}

// OpenIncident: a monitor just went down — open an incident row.
type OpenIncident struct {
	MonitorID int64
	Cause     string
}

// ResolveIncident: a monitor just recovered — close its open incident.
type ResolveIncident struct {
	MonitorID int64
}

// SendAlert: deliver a notification. Event.To is intentionally left empty — the
// recipient list and mute check depend on live account data and are resolved by
// the caller at send time (keyed by MonitorID), so they stay fresh and out of
// the replicated state.
type SendAlert struct {
	MonitorID int64
	Event     alert.Event
}

func (StoreCheck) effect()      {}
func (SetCertExpiry) effect()   {}
func (OpenIncident) effect()    {}
func (ResolveIncident) effect() {}
func (SendAlert) effect()       {}

// entry is the per-monitor bookkeeping around the pure consensus engine. It is
// the exact state cmd/evaluator kept in memory, now part of the replicated
// state machine so a failover node inherits it rather than relearning it.
type entry struct {
	id         int64
	name       string
	url        string
	engine     *evaluate.Monitor
	lastRegion string
	lastMs     int
	downCause  string

	certAlerted bool

	slowStreak  int
	slowAlerted bool

	// incidentStart is when the current outage was committed (zero when up), so
	// downtime on recovery is computed from replicated state rather than a DB
	// round-trip. Zero while an incident that predates this process is open
	// (seeded open), in which case downtime is reported as unknown.
	incidentStart time.Time
}

// Core is the replicated evaluator state machine.
type Core struct {
	cfg          evaluate.Config
	certWarnDays int
	monitors     map[int64]*entry
	seen         map[string]bool // job IDs already applied, for at-least-once dedup
}

// New creates an empty core. cfg tunes the consensus/flap engine; certWarnDays
// is how many days before expiry to warn about a TLS cert.
func New(cfg evaluate.Config, certWarnDays int) *Core {
	return &Core{
		cfg:          cfg,
		certWarnDays: certWarnDays,
		monitors:     map[int64]*entry{},
		seen:         map[string]bool{},
	}
}

// Seed registers a monitor with a known starting state (open = an incident is
// already open in the DB), so a fresh process doesn't reopen or re-resolve an
// outage that is already recorded. Call once per monitor before applying results.
func (c *Core) Seed(id int64, name, url string, open bool) {
	c.monitors[id] = &entry{
		id:     id,
		name:   name,
		url:    url,
		engine: evaluate.NewMonitor(c.cfg, !open),
		// incidentStart stays zero: if an incident is open from before, we don't
		// know when it started, so recovery downtime is reported as unknown.
	}
}

// slowStreakToAlert is how many consecutive over-threshold checks before we warn
// (so a single latency spike doesn't page anyone).
const slowStreakToAlert = 3

// ApplyResult applies one check result at leader-stamped time `now` and returns
// the ordered effects it produced. A result whose JobID was already applied is a
// duplicate (at-least-once redelivery) and produces no effects.
func (c *Core) ApplyResult(now time.Time, r message.CheckResult) []Effect {
	if r.JobID != "" {
		if c.seen[r.JobID] {
			return nil
		}
		c.seen[r.JobID] = true
	}

	var fx []Effect

	// Persist the raw check at the time it actually ran.
	fx = append(fx, StoreCheck{
		MonitorID: r.MonitorID,
		Region:    r.Region,
		CheckedAt: r.CheckedAt,
		Result: check.Result{
			Up:         r.Up,
			StatusCode: r.StatusCode,
			LatencyMs:  r.LatencyMs,
			Err:        r.Error,
		},
	})

	en, ok := c.monitors[r.MonitorID]
	if !ok { // monitor added after startup: assume up as baseline
		en = &entry{id: r.MonitorID, name: r.Name, url: r.URL, engine: evaluate.NewMonitor(c.cfg, true)}
		c.monitors[r.MonitorID] = en
	}
	en.url = r.URL
	if r.Name != "" {
		en.name = r.Name
	}
	en.lastRegion = r.Region
	en.lastMs = r.LatencyMs
	if !r.Up {
		en.downCause = causeOf(r)
	}

	fx = c.applyCert(fx, now, en, r.CertExpiry)
	fx = c.applySlow(fx, now, en, r)
	en.engine.Observe(r.Region, evaluate.Sample{Up: r.Up, At: r.CheckedAt})
	fx = c.commit(fx, now, en, en.engine.Evaluate(now))
	return fx
}

// Tick re-evaluates every monitor at leader-stamped time `now`, so a pending
// up/down change still commits once its stability window elapses even if no new
// result arrives. Monitors are visited in ID order so the effect list is
// identical on every replica.
func (c *Core) Tick(now time.Time) []Effect {
	ids := make([]int64, 0, len(c.monitors))
	for id := range c.monitors {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	var fx []Effect
	for _, id := range ids {
		en := c.monitors[id]
		fx = c.commit(fx, now, en, en.engine.Evaluate(now))
	}
	return fx
}

// applySlow warns once when a monitor stays up but responds slower than its
// threshold for several checks in a row; re-arms once it's fast again.
func (c *Core) applySlow(fx []Effect, now time.Time, en *entry, r message.CheckResult) []Effect {
	if r.SlowThresholdMs <= 0 || !r.Up || r.LatencyMs <= r.SlowThresholdMs {
		en.slowStreak = 0
		en.slowAlerted = false
		return fx
	}
	en.slowStreak++
	if en.slowStreak < slowStreakToAlert || en.slowAlerted {
		return fx
	}
	en.slowAlerted = true
	cause := fmt.Sprintf("%dms responses (over %dms) for %d checks", r.LatencyMs, r.SlowThresholdMs, en.slowStreak)
	return append(fx, SendAlert{MonitorID: en.id, Event: alert.Event{
		Monitor: en.name, URL: en.url, Kind: alert.Slow, Cause: cause, At: now,
	}})
}

// applyCert records a monitor's TLS cert expiry and warns once when it's within
// the warning window. Re-arms if the cert is renewed (expiry moves out again).
func (c *Core) applyCert(fx []Effect, now time.Time, en *entry, expiry time.Time) []Effect {
	if expiry.IsZero() {
		return fx // non-HTTPS or no cert seen
	}
	fx = append(fx, SetCertExpiry{MonitorID: en.id, Expiry: expiry})
	daysLeft := int(expiry.Sub(now).Hours() / 24)
	if daysLeft >= c.certWarnDays {
		en.certAlerted = false // healthy / renewed — re-arm the warning
		return fx
	}
	if en.certAlerted {
		return fx // already warned about this cert
	}
	en.certAlerted = true
	cause := fmt.Sprintf("expires in %d days (%s)", daysLeft, expiry.Format("2006-01-02"))
	return append(fx, SendAlert{MonitorID: en.id, Event: alert.Event{
		Monitor: en.name, URL: en.url, Kind: alert.CertExpiring, Cause: cause, At: now,
	}})
}

// commit turns a committed engine transition into incident + alert effects.
func (c *Core) commit(fx []Effect, now time.Time, en *entry, ev evaluate.Event) []Effect {
	switch ev {
	case evaluate.Down:
		en.incidentStart = now
		fx = append(fx, OpenIncident{MonitorID: en.id, Cause: en.downCause})
		fx = append(fx, SendAlert{MonitorID: en.id, Event: alert.Event{
			Monitor: en.name, URL: en.url, Kind: alert.Down,
			Region: en.lastRegion, Cause: en.downCause, At: now,
		}})
	case evaluate.Recovered:
		var downtime time.Duration
		if !en.incidentStart.IsZero() {
			downtime = now.Sub(en.incidentStart)
		}
		en.incidentStart = time.Time{}
		fx = append(fx, ResolveIncident{MonitorID: en.id})
		fx = append(fx, SendAlert{MonitorID: en.id, Event: alert.Event{
			Monitor: en.name, URL: en.url, Kind: alert.Recovered,
			Region: en.lastRegion, At: now, Duration: downtime,
		}})
	}
	return fx
}

// Up reports a monitor's last committed up-state (for observability/tests);
// ok is false for an unknown monitor.
func (c *Core) Up(monitorID int64) (up, ok bool) {
	en, ok := c.monitors[monitorID]
	if !ok {
		return false, false
	}
	return en.engine.Up(), true
}

func causeOf(r message.CheckResult) string {
	if r.Error != "" {
		return r.Error
	}
	return "unexpected status " + strconv.Itoa(r.StatusCode)
}
