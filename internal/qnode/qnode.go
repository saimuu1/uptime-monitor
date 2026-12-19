// Package qnode assembles the three layers — the Raft engine (internal/raft),
// the TCP transport (internal/rafttcp), and the durable work queue
// (internal/raftqueue) — into a single runnable node. One process runs one
// qnode; a cluster of them (pointed at each other's addresses) is a durable,
// replicated work queue reachable over the network.
package qnode

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/queue"
	"github.com/saimuu1/uptime-monitor/internal/raft"
	"github.com/saimuu1/uptime-monitor/internal/raftqueue"
	"github.com/saimuu1/uptime-monitor/internal/rafttcp"
)

// ParseNodeAddrs parses "id@host:port,id@host:port,..." into a map. Empty input
// yields an empty map (a valid single-node cluster). Used by cmd/qnode and by
// the scheduler/checker to find the queue cluster.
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
			return nil, fmt.Errorf("qnode: bad node %q (want id@host:port)", part)
		}
		id, err := strconv.ParseUint(part[:at], 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("qnode: bad id in %q", part)
		}
		out[raft.NodeID(id)] = part[at+1:]
	}
	return out, nil
}

// Config describes one node in the cluster.
type Config struct {
	ID             raft.NodeID
	Peers          map[raft.NodeID]string // peer id -> "host:port" (excludes self)
	Listener       net.Listener           // this node's raft (peer) listener
	ClientListener net.Listener           // optional: listener for external queue clients
	DataDir        string                 // where the raft log + state live
	LeaseDur       time.Duration          // how long a leased job is held before redelivery
	TickInterval   time.Duration          // how often the leader drives lease expiry
	Raft           raft.Config
}

// Node is a running queue node.
type Node struct {
	raft *raft.Raft
	tr   *rafttcp.Transport
	svc  *raftqueue.Service

	clientLn    net.Listener
	cmu         sync.Mutex
	clientConns []net.Conn
	closed      bool
}

// Start wires and starts the full stack. The caller provides an already-bound
// Listener (so addresses are known up front); Stop shuts everything down.
func Start(cfg Config) (*Node, error) {
	if cfg.Listener == nil {
		return nil, fmt.Errorf("qnode: Listener is required")
	}
	peerIDs := make([]raft.NodeID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		peerIDs = append(peerIDs, id)
	}

	tr := rafttcp.New(cfg.ID, cfg.Peers, cfg.Listener)
	r, err := raft.New(cfg.ID, peerIDs, tr, cfg.Raft, cfg.DataDir)
	if err != nil {
		cfg.Listener.Close()
		return nil, fmt.Errorf("qnode: raft: %w", err)
	}
	svc := raftqueue.New(r, cfg.LeaseDur)

	tr.Attach(r)
	tr.Serve()
	r.Start()
	svc.Start(cfg.TickInterval)

	n := &Node{raft: r, tr: tr, svc: svc, clientLn: cfg.ClientListener}
	if n.clientLn != nil {
		go n.acceptClients()
	}
	return n, nil
}

// Enqueue adds a job to the durable queue (idempotent by id). Works only on the
// leader; a follower returns raftqueue.ErrNotLeader.
func (n *Node) Enqueue(id string, payload []byte) error { return n.svc.Enqueue(id, payload) }

// Lease leases the oldest waiting job (leader only).
func (n *Node) Lease(worker string) (queue.Job, bool, error) { return n.svc.Lease(worker) }

// Ack marks a job done (leader only).
func (n *Node) Ack(id string) error { return n.svc.Ack(id) }

// RunWorker runs a lease->handle->ack loop. Run one on every node: whichever
// node is leader does the work, so the worker pool fails over automatically.
func (n *Node) RunWorker(ctx context.Context, worker string, poll time.Duration, h raftqueue.Handler) {
	n.svc.RunWorker(ctx, worker, poll, h)
}

// IsLeader reports whether this node is currently the cluster leader.
func (n *Node) IsLeader() bool {
	st, _ := n.raft.Report()
	return st == raft.Leader
}

// Stop shuts the node down (simulating a crash, from the cluster's point of view).
func (n *Node) Stop() {
	n.cmu.Lock()
	n.closed = true
	conns := n.clientConns
	n.clientConns = nil
	ln := n.clientLn
	n.cmu.Unlock()
	if ln != nil {
		ln.Close()
	}
	for _, c := range conns {
		c.Close()
	}

	n.svc.Stop()
	n.tr.Close()
	n.raft.Stop()
}
