// Package enode assembles the three layers — the Raft engine (internal/raft),
// the TCP transport (internal/rafttcp), and the replicated evaluator
// (internal/rafteval) — into a single runnable node. One process runs one
// enode; a cluster of them (pointed at each other's addresses) is a replicated
// evaluator with no single point of failure: whichever node is leader owns
// incident state and fires alerts, and if it dies another takes over with that
// state already in hand.
//
// Unlike internal/qnode, an enode needs no client-facing port. Each evaluator
// process subscribes to check results itself (over NATS) and submits them to its
// own local node; only the leader's submission commits, and it replicates to the
// rest, so there is nothing to forward across the network.
package enode

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/evaluate"
	"github.com/saimuu1/uptime-monitor/internal/message"
	"github.com/saimuu1/uptime-monitor/internal/rafteval"
	"github.com/saimuu1/uptime-monitor/internal/raft"
	"github.com/saimuu1/uptime-monitor/internal/rafttcp"
)

// ParseNodeAddrs parses "id@host:port,id@host:port,..." into a map. Empty input
// yields an empty map (a valid single-node cluster).
func ParseNodeAddrs(s string) (map[raft.NodeID]string, error) {
	out := map[raft.NodeID]string{}
	s = strings.TrimSpace(s)
	if s == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		at := strings.IndexByte(part, '@')
		if at <= 0 || at == len(part)-1 {
			return nil, fmt.Errorf("enode: bad node %q (want id@host:port)", part)
		}
		id, err := strconv.ParseUint(part[:at], 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("enode: bad id in %q", part)
		}
		out[raft.NodeID(id)] = part[at+1:]
	}
	return out, nil
}

// Seed is a monitor's known starting state, applied to every node before Start
// so a fresh process doesn't reopen or re-resolve an outage already in the DB.
type Seed struct {
	ID   int64
	Name string
	URL  string
	Open bool // an incident is currently open in the DB
}

// Config describes one node in the cluster.
type Config struct {
	ID           raft.NodeID
	Peers        map[raft.NodeID]string // peer id -> "host:port" (excludes self)
	Listener     net.Listener           // this node's raft (peer) listener
	DataDir      string                 // where the raft log + state live
	TickInterval time.Duration          // how often the leader re-evaluates pending changes
	Eval         evaluate.Config        // consensus/flap tuning
	CertWarnDays int
	Seeds        []Seed            // starting per-monitor state (same on every node)
	Dispatch     rafteval.Perform  // performs effects on the leader (DB writes, alerts)
	Raft         raft.Config
}

// Node is a running evaluator node.
type Node struct {
	raft *raft.Raft
	tr   *rafttcp.Transport
	svc  *rafteval.Service
}

// Start wires and starts the full stack. The caller provides an already-bound
// Listener (so peer addresses are known up front). Seeds are applied before the
// raft log replays, so replayed commands build on the seeded state rather than
// clobbering it.
func Start(cfg Config) (*Node, error) {
	if cfg.Listener == nil {
		return nil, fmt.Errorf("enode: Listener is required")
	}
	peerIDs := make([]raft.NodeID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		peerIDs = append(peerIDs, id)
	}

	tr := rafttcp.New(cfg.ID, cfg.Peers, cfg.Listener)
	r, err := raft.New(cfg.ID, peerIDs, tr, cfg.Raft, cfg.DataDir)
	if err != nil {
		cfg.Listener.Close()
		return nil, fmt.Errorf("enode: raft: %w", err)
	}
	svc := rafteval.New(r, cfg.Eval, cfg.CertWarnDays)
	if cfg.Dispatch != nil {
		svc.SetDispatcher(cfg.Dispatch)
	}
	// Seed before the log replays (Start restores/ replays), so an open incident
	// from a previous run isn't reopened.
	for _, s := range cfg.Seeds {
		svc.Seed(s.ID, s.Name, s.URL, s.Open)
	}

	tr.Attach(r)
	tr.Serve()
	r.Start()
	svc.Start(cfg.TickInterval)

	return &Node{raft: r, tr: tr, svc: svc}, nil
}

// Submit feeds a check result to the cluster. It commits only on the leader; a
// follower returns rafteval.ErrNotLeader (the leader will replicate it). Every
// evaluator process calls this for every result it receives; the non-leaders'
// calls are harmless no-ops.
func (n *Node) Submit(r message.CheckResult) error { return n.svc.ApplyResult(r) }

// Up reports a monitor's last committed up-state on this node.
func (n *Node) Up(monitorID int64) (up, ok bool) { return n.svc.Up(monitorID) }

// IsLeader reports whether this node is currently the cluster leader.
func (n *Node) IsLeader() bool { return n.svc.IsLeader() }

// Stop shuts the node down (a crash, from the cluster's point of view).
func (n *Node) Stop() {
	n.svc.Stop()
	n.tr.Close()
	n.raft.Stop()
}
