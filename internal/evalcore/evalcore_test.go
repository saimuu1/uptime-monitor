package evalcore

import (
	"reflect"
	"testing"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/alert"
	"github.com/saimuu1/uptime-monitor/internal/evaluate"
	"github.com/saimuu1/uptime-monitor/internal/message"
)

var testCfg = evaluate.Config{Freshness: 60 * time.Second, Stability: 10 * time.Second}

func t0() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

func res(id int64, jobID, region string, up bool, at time.Time) message.CheckResult {
	r := message.CheckResult{
		MonitorID: id, JobID: jobID, Name: "m", URL: "http://x", Region: region,
		CheckedAt: at, Up: up,
	}
	if up {
		r.StatusCode = 200
	} else {
		r.StatusCode = 500
	}
	return r
}

// countAlerts returns how many SendAlert effects of a given kind appear.
func countAlerts(fx []Effect, kind alert.Kind) int {
	n := 0
	for _, e := range fx {
		if a, ok := e.(SendAlert); ok && a.Event.Kind == kind {
			n++
		}
	}
	return n
}

func has[T Effect](fx []Effect) bool {
	for _, e := range fx {
		if _, ok := e.(T); ok {
			return true
		}
	}
	return false
}

// TestResultAlwaysStores: every applied result persists the raw check.
func TestResultAlwaysStores(t *testing.T) {
	c := New(testCfg, 14)
	fx := c.ApplyResult(t0(), res(1, "", "us", true, t0()))
	if !has[StoreCheck](fx) {
		t.Fatalf("expected a StoreCheck effect, got %v", fx)
	}
}

// TestDownThenRecover: a sustained outage opens an incident and alerts, and the
// recovery resolves it and alerts with the correct downtime.
func TestDownThenRecover(t *testing.T) {
	c := New(testCfg, 14)
	base := t0()

	// t=0: first down result — candidate starts, nothing committed yet.
	fx := c.ApplyResult(base, res(1, "", "us", false, base))
	if countAlerts(fx, alert.Down) != 0 || has[OpenIncident](fx) {
		t.Fatalf("down should not commit before stability window: %v", fx)
	}

	// t=10s: stability window elapsed — Down commits.
	fx = c.Tick(base.Add(10 * time.Second))
	if !has[OpenIncident](fx) || countAlerts(fx, alert.Down) != 1 {
		t.Fatalf("expected OpenIncident + 1 Down alert, got %v", fx)
	}
	if up, _ := c.Up(1); up {
		t.Fatal("monitor should be down")
	}

	// t=20s: up result — recovery candidate starts.
	fx = c.ApplyResult(base.Add(20*time.Second), res(1, "", "us", true, base.Add(20*time.Second)))
	if has[ResolveIncident](fx) {
		t.Fatalf("recovery should not commit before stability window: %v", fx)
	}

	// t=30s: recovery commits; downtime = 30s - 10s (when it went down) = 20s.
	fx = c.Tick(base.Add(30 * time.Second))
	if !has[ResolveIncident](fx) || countAlerts(fx, alert.Recovered) != 1 {
		t.Fatalf("expected ResolveIncident + 1 Recovered alert, got %v", fx)
	}
	for _, e := range fx {
		if a, ok := e.(SendAlert); ok && a.Event.Kind == alert.Recovered {
			if a.Event.Duration != 20*time.Second {
				t.Fatalf("downtime: want 20s, got %v", a.Event.Duration)
			}
		}
	}
	if up, _ := c.Up(1); !up {
		t.Fatal("monitor should be back up")
	}
}

// TestFlapSuppressed: a blip that clears before the stability window never
// commits a state change.
func TestFlapSuppressed(t *testing.T) {
	c := New(testCfg, 14)
	base := t0()
	c.ApplyResult(base, res(1, "", "us", false, base)) // down candidate at t=0
	// up again at t=3s, well within the 10s window
	fx := c.ApplyResult(base.Add(3*time.Second), res(1, "", "us", true, base.Add(3*time.Second)))
	if has[OpenIncident](fx) || countAlerts(fx, alert.Down) != 0 {
		t.Fatalf("flap should not open an incident: %v", fx)
	}
	fx = c.Tick(base.Add(30 * time.Second))
	if has[OpenIncident](fx) {
		t.Fatalf("flap should never commit down: %v", fx)
	}
	if up, _ := c.Up(1); !up {
		t.Fatal("monitor should still be up after a suppressed flap")
	}
}

// TestDedup: a duplicate JobID (at-least-once redelivery) produces no effects.
func TestDedup(t *testing.T) {
	c := New(testCfg, 14)
	first := c.ApplyResult(t0(), res(1, "job-1", "us", true, t0()))
	if len(first) == 0 {
		t.Fatal("first delivery should produce effects")
	}
	dup := c.ApplyResult(t0(), res(1, "job-1", "us", true, t0()))
	if dup != nil {
		t.Fatalf("duplicate delivery should produce no effects, got %v", dup)
	}
}

// TestCertWarnOnceAndRearm: warn once while a cert is near expiry, stay quiet on
// repeats, and re-arm after the cert is renewed.
func TestCertWarnOnceAndRearm(t *testing.T) {
	c := New(testCfg, 14)
	base := t0()
	near := base.Add(3 * 24 * time.Hour) // expires in 3 days (< 14)

	r := res(1, "", "us", true, base)
	r.CertExpiry = near
	fx := c.ApplyResult(base, r)
	if countAlerts(fx, alert.CertExpiring) != 1 {
		t.Fatalf("expected 1 cert warning, got %v", fx)
	}
	if !has[SetCertExpiry](fx) {
		t.Fatal("expected SetCertExpiry effect")
	}

	// Same near-expiry cert again — no second warning.
	fx = c.ApplyResult(base, r)
	if countAlerts(fx, alert.CertExpiring) != 0 {
		t.Fatalf("expected no repeat cert warning, got %v", fx)
	}

	// Cert renewed (far future) — re-arm, no warning.
	r.CertExpiry = base.Add(60 * 24 * time.Hour)
	fx = c.ApplyResult(base, r)
	if countAlerts(fx, alert.CertExpiring) != 0 {
		t.Fatalf("renewed cert should not warn, got %v", fx)
	}

	// Near expiry again — warns again (re-armed).
	r.CertExpiry = near
	fx = c.ApplyResult(base, r)
	if countAlerts(fx, alert.CertExpiring) != 1 {
		t.Fatalf("expected cert warning after re-arm, got %v", fx)
	}
}

// TestSlowWarnsAfterStreak: a monitor that stays up but slow warns once after
// the streak threshold, not on every slow check.
func TestSlowWarnsAfterStreak(t *testing.T) {
	c := New(testCfg, 14)
	base := t0()
	slow := func(n int) message.CheckResult {
		r := res(1, "", "us", true, base.Add(time.Duration(n)*time.Second))
		r.SlowThresholdMs = 100
		r.LatencyMs = 200
		return r
	}
	var warnings int
	for n := 0; n < 5; n++ {
		warnings += countAlerts(c.ApplyResult(base.Add(time.Duration(n)*time.Second), slow(n)), alert.Slow)
	}
	if warnings != 1 {
		t.Fatalf("expected exactly 1 slow warning across 5 slow checks, got %d", warnings)
	}
}

// TestSeededOpenDoesNotReopen: a monitor seeded as already-down doesn't re-open
// an incident on the next down result (the outage is already recorded).
func TestSeededOpenDoesNotReopen(t *testing.T) {
	c := New(testCfg, 14)
	c.Seed(1, "m", "http://x", true) // already down
	base := t0()
	fx := c.ApplyResult(base, res(1, "", "us", false, base))
	if has[OpenIncident](fx) {
		t.Fatalf("seeded-open monitor should not reopen: %v", fx)
	}
	fx = c.Tick(base.Add(30 * time.Second))
	if has[OpenIncident](fx) {
		t.Fatalf("seeded-open monitor should not reopen on tick: %v", fx)
	}
}

// TestDeterministic is the core replication-safety property: two independent
// cores fed the identical command sequence must produce byte-identical effects.
// If this ever fails, replicas would diverge under Raft.
func TestDeterministic(t *testing.T) {
	base := t0()
	// A mixed sequence touching several monitors, outages, recoveries, cert and
	// slow warnings, and a duplicate.
	type step struct {
		tick bool
		now  time.Time
		r    message.CheckResult
	}
	cert := base.Add(2 * 24 * time.Hour)
	slowR := res(2, "s1", "eu", true, base)
	slowR.SlowThresholdMs = 100
	slowR.LatencyMs = 500
	certR := res(3, "c1", "us", true, base)
	certR.CertExpiry = cert

	steps := []step{
		{r: res(1, "a1", "us", false, base)},
		{r: res(2, "b1", "eu", true, base)},
		{tick: true, now: base.Add(10 * time.Second)},
		{r: res(1, "a1", "us", false, base.Add(11 * time.Second))}, // duplicate job id
		{r: slowR},
		{r: slowR},
		{r: slowR},
		{r: certR},
		{r: res(1, "a2", "us", true, base.Add(20 * time.Second))},
		{tick: true, now: base.Add(30 * time.Second)},
	}

	run := func() []Effect {
		c := New(testCfg, 14)
		var all []Effect
		for _, s := range steps {
			if s.tick {
				all = append(all, c.Tick(s.now)...)
			} else {
				all = append(all, c.ApplyResult(base, s.r)...)
			}
		}
		return all
	}

	a, b := run(), run()
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("effects differ across identical runs:\n a=%#v\n b=%#v", a, b)
	}
}
