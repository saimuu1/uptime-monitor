<h1 align="center">Uptime Monitor</h1>

<p align="center">
  <em>Watches your websites so you don't have to — and the moment one goes down, it tells you.</em>
</p>

<p align="center">
  <img alt="Go" src="https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white">
  <img alt="Postgres" src="https://img.shields.io/badge/TimescaleDB-Postgres-4169E1?logo=postgresql&logoColor=white">
  <img alt="NATS" src="https://img.shields.io/badge/NATS-queue-27AAE1">
  <img alt="Raft" src="https://img.shields.io/badge/Raft-from%20scratch-D33833">
  <img alt="Docker" src="https://img.shields.io/badge/Docker-compose-2496ED?logo=docker&logoColor=white">
  <img alt="Terraform" src="https://img.shields.io/badge/Terraform-IaC-7B42BC?logo=terraform&logoColor=white">
  <img alt="Deployed" src="https://img.shields.io/badge/deployed-Google%20Cloud-4285F4?logo=googlecloud&logoColor=white">
  <img alt="License" src="https://img.shields.io/badge/license-MIT-green">
</p>

<p align="center">
  <strong>🟢 Live demo: <a href="http://34.9.241.54:8090">34.9.241.54:8090</a></strong> — deployed on Google Cloud, running 24/7. Sign up and add a site to try it.
</p>

<p align="center">
  <img src="docs/status-page.svg" alt="Uptime Monitor status page — live up/down, uptime history, SSL and latency" width="760">
</p>

---

Ever refreshed your own site at 2 a.m. wondering if it's still alive? I got tired
of *being the monitoring system* — so I built one.

**Uptime Monitor** is a self-hosted service that pings your websites and APIs on a
schedule, from multiple regions, and emails you the instant one actually goes
down — then again when it recovers. It's the kind of tool companies pay for
(Pingdom, UptimeRobot, Better Uptime)… built from scratch, in Go, to learn how
real distributed systems are put together.

I started with a 40-line script and grew it, one hard concept at a time, into a
multi-user product with accounts, a live status page, and infrastructure-as-code —
then **deployed it to Google Cloud, where it runs 24/7 and emails real alerts.**
This repo is that whole journey, in small, numbered commits: from a single
process to a containerized, multi-region, production distributed system — and,
most recently, a **from-scratch Raft consensus engine** that now backs both the
work queue and the evaluator, removing the system's last single points of failure
(see below).

## What it does

- 🔔 **Tells you when your site breaks** — a clean email on `DOWN`, another on `RECOVERED`, with exactly how long it was out.
- 🗳️ **Doesn't cry wolf** — checks from several regions and only alarms when a *majority agree* the site is down, and only after it *stays* down (flap suppression). One bad network path won't wake you at 3 a.m.
- 🌍 **Add any site from the web page** — type a URL, hit add, and it's watched within seconds. No config files.
- 👤 **Multi-user** — secure sign-up/login (bcrypt + sessions), email-based password reset, and strict per-user data isolation; each site alerts *its* owner.
- 📊 **A real status page** — live up/down, 90-day uptime history bars, and p50/p95 response times.
- 🔒 **Catches sneaky failures** — warns before an SSL certificate expires, alerts when a site is merely *slow*, and can require a page to contain expected text ("200 OK but the page is broken").
- 🛠️ **Maintenance mode** — mute a monitor during planned downtime so it doesn't page you.

## Architecture

The interesting part: it isn't one program. A **scheduler** decides *what* to
check and drops jobs on a **NATS** queue; a pool of **checkers** (one per region)
pull those jobs and do the actual pinging; and a single **evaluator** collects the
results, runs the consensus + flap logic, stores everything, and fires alerts. A
separate **web** service serves the status page and accounts. You can run as many
checkers as you like, and killing one doesn't stop monitoring.

```mermaid
flowchart LR
    U([You]) -->|add sites, log in| W[web<br/>status page + accounts]
    S[scheduler<br/>owns the list] -->|check jobs| Q(("NATS queue"))
    Q --> C1[checker · east]
    Q --> C2[checker · west]
    Q --> C3[checker · …]
    C1 -->|results| Q
    C2 -->|results| Q
    C3 -->|results| Q
    Q --> E[evaluator<br/>consensus · incidents · alerts]
    E --> DB[("TimescaleDB")]
    W --> DB
    E -->|DOWN / RECOVERED| M[["📧 email · webhook"]]
```

Every service is a ~20 MB container built from one multi-stage Dockerfile, and the
whole system comes up with a single `docker compose up`.

The diagram above is the simple default. It also has two weak points — the NATS
queue is at-most-once (a dropped message is gone) and the evaluator is a single
process holding authoritative state. Both are now solved by an **opt-in
Raft-replicated mode** that swaps the queue and the evaluator for 3-node clusters
running on a from-scratch Raft engine — [see below](#going-deeper-a-raft-consensus-engine-from-scratch).

## Tech stack

| Concern | Choice | Why |
|---|---|---|
| Language | **Go** | Goroutines map perfectly onto "run many checks at once" |
| Time-series + relational DB | **TimescaleDB** (Postgres) | One engine for both config and the flood of check results |
| Message queue | **NATS** | Decouples scheduling from checking; load-balances via queue groups |
| Migrations | **goose** (embedded) | Plain SQL, applied automatically on boot |
| Auth | **bcrypt + session cookies** | Real accounts, no passwords stored in the clear |
| Containers | **Docker Compose** | The whole stack, one command |
| Infra-as-code | **Terraform** | Multi-region deploy to the cloud, defined in code |
| Observability | **Prometheus + Grafana** | Metrics and dashboards for the monitor itself |
| CI | **GitHub Actions** | `gofmt`, `go vet`, race tests, and image builds on every push |

## Quickstart (just try it)

Only needs **Docker**:

```bash
git clone https://github.com/saimuu1/uptime-monitor
cd uptime-monitor
docker compose -f deploy/docker-compose.yml up --build
```

Open **http://localhost:8090**, sign up, and add your sites. That one command
builds and runs the entire system. To get email alerts, copy `deploy/.env.example`
to `deploy/.env` and fill in a Gmail app password. Optional dashboards:
`--profile observability` (Grafana on :3000).

Deploying it 24/7 to the cloud is a one-command Terraform apply or a single VM —
see [`deploy/`](deploy/).

## Live deployment (Google Cloud)

This project runs live on a **Google Cloud Compute Engine VM** (Ubuntu 24.04,
`e2-small`), reachable on the public internet. Getting it there was three steps:

1. **Provision** — create the VM and open port `8090` with a VPC firewall rule.
2. **Bootstrap** — one command installs Docker, adds swap (so the Go build fits on
   a small machine), and clones the repo:
   ```bash
   curl -fsSL https://raw.githubusercontent.com/saimuu1/uptime-monitor/main/deploy/vm-setup.sh | bash
   ```
3. **Launch** — set SMTP in `deploy/.env`, then `docker compose up -d --build`.

Full walkthroughs for **Google Cloud, Azure (student), and Oracle** are in
[`deploy/`](deploy/) ([DEPLOY-azure.md](deploy/DEPLOY-azure.md),
[DEPLOY-oracle.md](deploy/DEPLOY-oracle.md)). Ship a change to the running server
with the standard loop:

```bash
cd ~/uptime-monitor && git pull && docker compose -f deploy/docker-compose.yml up -d --build
```

Access it at `http://<VM-external-IP>:8090` (reserve a static IP so the address is
permanent; add a domain + Caddy/Cloudflare Tunnel for HTTPS).

## How the clever bit works: consensus + flap suppression

The heart of the project is a small, **pure** state machine
([`internal/evaluate`](internal/evaluate/evaluate.go)) — time is passed in, so it's
unit-tested without a clock, a network, or a database:

- Each region's latest result is a **vote**. A monitor is "down" only when a
  *strict majority* of fresh regions agree; ties stay up. A region whose checker
  died stops voting once its sample goes stale — so it can never cause a false alarm.
- A new state must **hold for a stability window** before it's committed, so a
  one-second blip never opens an incident.

That single design decision — treating the decision logic as a pure function — is
why the trickiest behavior in the whole system is also the easiest to test.

## What I learned building it

- **Distributed-systems patterns for real:** a work queue with load-balancing and
  failover, splitting a monolith into services, and why "check from many places and
  vote" beats "check once and panic."
- **Designing for testability:** pushing the hard logic into pure functions
  (consensus, flap suppression, state transitions) so it's provable in milliseconds.
- **The full stack:** from goroutines and SQL up through auth, sessions, and a
  self-serve web UI — plus the ops side: Docker, CI, Terraform, and Prometheus.
- **Multi-tenancy:** the surprisingly deep changes needed to go from "one shared
  page" to "every user owns their own data."
- **Shipping to production:** provisioning a cloud VM, opening firewalls, taming
  a memory-constrained build with swap, and running the redeploy loop
  (`git pull` → rebuild) — the difference between "works on my machine" and *live*.
- **Consensus from first principles:** implementing Raft myself — leader election,
  log replication, the Figure-8 commit rule, snapshots — and then the subtler part:
  turning a replicated log into real services (leader-stamped time for determinism,
  exactly-once-ish effects across failover, cluster-wide-unique request ids).

## Going deeper: a Raft consensus engine, from scratch

The system started with two honest weak points: check delivery rode on **core
NATS** (at-most-once — a dropped message is simply lost) and the **evaluator was a
single process** holding authoritative state. Making the "fault-tolerant" story
literally true meant *owning* the hard part — replicated consensus — instead of
delegating it to a library.

So [`internal/raft`](internal/raft) and [`internal/raftlog`](internal/raftlog)
are a **from-scratch implementation of the Raft consensus algorithm** — no
third-party consensus library — and it now backs two things the system actually
relies on.

### The engine

What's implemented and verified under fault injection:

- **Crash-safe log** — append-only records with fsync-per-append, torn-tail
  recovery on restart, and atomic persistence of the term/vote a node must never
  forget.
- **Leader election** — the up-to-date-log election restriction, term step-down,
  randomized timeouts; an in-memory network harness that injects partitions
  asserts *never two leaders in one term* across thousands of samples.
- **Log replication + commitment** — the `prevLogIndex`/`prevLogTerm` consistency
  check with accelerated conflict backtracking, and the Figure-8 commit rule
  (advance the commit index by replica-count only for current-term entries). A
  5-node replicated key-value store stays **byte-identical across all nodes**
  through 200 writes while nodes are repeatedly partitioned.
- **Snapshotting + compaction** — crash-safe log compaction and an
  `InstallSnapshot` path; a follower isolated until the leader compacts past it is
  caught up from a snapshot and converges.

The transport is hand-rolled too ([`internal/rafttcp`](internal/rafttcp):
length-framed JSON over TCP, one cached connection per peer) — no gRPC. The entire
suite runs clean under Go's race detector.

### Where it's used

The engine is wrapped as a generic **replicated state machine** (a pure,
deterministic core → a Raft-log wrapper → a node that assembles raft + transport)
and that pattern is reused for both roles:

- **A durable work queue that replaces NATS** ([`internal/raftqueue`](internal/raftqueue),
  [`internal/qnode`](internal/qnode)). The scheduler enqueues through the Raft log;
  checkers lease jobs, run the check, and ack. A lease that expires is redelivered,
  so delivery is **at-least-once** instead of NATS's lossy at-most-once; a
  per-job id keeps redeliveries from being double-counted. A capstone test runs 3
  real TCP nodes with workers on each, kills the leader mid-drain of 20 jobs, and
  the survivors still finish **all 20 with zero lost** across the failover.
- **A replicated evaluator with no single point of failure**
  ([`internal/evalcore`](internal/evalcore), [`internal/rafteval`](internal/rafteval),
  [`internal/enode`](internal/enode)). Incident state *is* the replicated state
  machine: three evaluators hold identical state and any of them can be leader, so
  killing the leader doesn't lose the brain. The determinism trap here is time — a
  replica must never read its own clock inside the state machine, or replicas
  diverge — so the **leader stamps the time into each log entry** (including the
  periodic tick that drives incident expiry) and every replica applies that same
  value. Alerts are effects only the leader performs, dispatched in commit order
  with an ack protocol, so failover yields **effectively-once alerting** (the
  irreducible "performed, then died before ack" window is absorbed by idempotent DB
  writes). A capstone test commits an outage, crashes the leader, and the survivor
  inherits the down state and fires the recovery alert exactly once.

Both are proven **end-to-end across real processes over TCP**, under the race
detector, through repeated leader kills. They ship as **opt-in deploy overlays**
([`docker-compose.queue.yml`](deploy/docker-compose.queue.yml),
[`docker-compose.evalcluster.yml`](deploy/docker-compose.evalcluster.yml)) layered
on the base stack, so the switch from NATS + single evaluator to the
Raft-replicated path is a non-breaking config change. (The public live demo above
still runs the simpler single-process build; the replicated mode is a redeploy
away.)

## Project layout

| Path | Role |
|---|---|
| `cmd/scheduler` | owns the monitor list, publishes check jobs (NATS or the Raft queue) |
| `cmd/checker` | stateless worker, one per region |
| `cmd/evaluator` | incidents + alerts — single-process, or a 3-node Raft cluster |
| `cmd/web` | status page + accounts |
| `cmd/qnode` | a node of the Raft-backed work queue |
| `cmd/migrate` | applies embedded DB migrations |
| `cmd/monitor` | the original v1 all-in-one binary |
| `internal/evaluate` | pure consensus + flap-suppression engine (well-tested) |
| `internal/check` · `alert` · `store` · `metrics` | checking, notifications, DB, Prometheus |
| `internal/raft` · `raftlog` · `rafttcp` | from-scratch Raft consensus engine, log, and TCP transport |
| `internal/queue` · `raftqueue` · `qnode` | pure work queue → Raft RSM → assembled node (replaces NATS) |
| `internal/evalcore` · `rafteval` · `enode` | pure evaluator → Raft RSM → assembled node (replicated brain) |
| `deploy/` | Docker, Terraform, and cloud deploy guides |
| `migrations/` | goose SQL |

## The journey

Built as four milestones, each adding one hard concept, then extended into a real
product and **shipped**:

- **v1 → v4:** single process → queue-based workers over NATS → multi-region
  consensus + status page → containers, CI, Terraform, and Prometheus/Grafana.
- **Product:** a self-serve web UI, multi-user accounts with password reset, and
  email + webhook alerting.
- **Pro features:** 90-day uptime history, SSL-expiry warnings, an incident log,
  keyword checks, p50/p95 latency, slow-response alerts, and maintenance muting.
- **Deployed:** running live on a Google Cloud VM, watching real sites 24/7, with
  email alerts verified end-to-end. Ships as one `docker compose up`; see
  [`deploy/`](deploy/) for the cloud guides and Terraform.

- **Systems-depth capstone:** a from-scratch **Raft consensus engine** (above),
  now backing a durable at-least-once **work queue** (replacing NATS) and a
  **replicated evaluator** (no single point of failure) — both proven end-to-end
  over TCP under repeated leader kills, shipped as opt-in deploy overlays. Next
  steps: cut the live deployment over to the replicated overlays, plus a custom
  domain with HTTPS, request rate-limiting, and auto-deploy on push.

## License

MIT — see [LICENSE](LICENSE).
