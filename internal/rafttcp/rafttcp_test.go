package rafttcp

import (
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/raft"
	"github.com/saimuu1/uptime-monitor/internal/raftlog"
)

func tcpConfig() raft.Config {
	return raft.Config{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		TickInterval:       10 * time.Millisecond,
	}
}

func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// TestTCPClusterElectsAndReplicates brings up a real 3-node cluster over TCP,
// waits for a leader, proposes commands on it, and requires every node to apply
// them — proving the transport carries RequestVote and AppendEntries across real
// network connections.
func TestTCPClusterElectsAndReplicates(t *testing.T) {
	const n = 3
	ids := []raft.NodeID{1, 2, 3}

	// Bind a listener per node first so we know every address up front.
	lns := map[raft.NodeID]net.Listener{}
	addrs := map[raft.NodeID]string{}
	for _, id := range ids {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		lns[id] = ln
		addrs[id] = ln.Addr().String()
	}

	nodes := map[raft.NodeID]*raft.Raft{}
	trs := map[raft.NodeID]*Transport{}
	counts := map[raft.NodeID]*int64{}

	for _, id := range ids {
		// Peer address map and peer id list exclude self.
		peerAddrs := map[raft.NodeID]string{}
		var peerIDs []raft.NodeID
		for _, other := range ids {
			if other != id {
				peerAddrs[other] = addrs[other]
				peerIDs = append(peerIDs, other)
			}
		}
		tr := New(id, peerAddrs, lns[id])
		r, err := raft.New(id, peerIDs, tr, tcpConfig(), t.TempDir())
		if err != nil {
			t.Fatalf("raft.New: %v", err)
		}
		var c int64
		counts[id] = &c
		cnt := &c
		r.SetApply(func(msg raft.ApplyMsg) {
			if msg.Type == raftlog.EntryCommand {
				atomic.AddInt64(cnt, 1)
			}
		})
		tr.Attach(r)
		tr.Serve()
		nodes[id] = r
		trs[id] = tr
	}
	for _, id := range ids {
		nodes[id].Start()
	}
	t.Cleanup(func() {
		for _, id := range ids {
			trs[id].Close()
			nodes[id].Stop()
		}
	})

	leader := func() *raft.Raft {
		var best *raft.Raft
		var bestTerm uint64
		for _, id := range ids {
			if st, term := nodes[id].Report(); st == raft.Leader && (best == nil || term > bestTerm) {
				best, bestTerm = nodes[id], term
			}
		}
		return best
	}

	if !waitFor(5*time.Second, func() bool { return leader() != nil }) {
		t.Fatal("no leader elected over TCP")
	}

	// Propose commands on whichever node is leader, retrying across any churn.
	const cmds = 15
	for i := 0; i < cmds; i++ {
		ok := waitFor(5*time.Second, func() bool {
			l := leader()
			if l == nil {
				return false
			}
			_, _, isLeader := l.Propose([]byte("cmd-" + strconv.Itoa(i)))
			return isLeader
		})
		if !ok {
			t.Fatalf("command %d never accepted by a leader", i)
		}
	}

	// Every node must apply all commands (replicated over the wire).
	if !waitFor(5*time.Second, func() bool {
		for _, id := range ids {
			if atomic.LoadInt64(counts[id]) < cmds {
				return false
			}
		}
		return true
	}) {
		for _, id := range ids {
			t.Logf("node %d applied %d/%d", id, atomic.LoadInt64(counts[id]), cmds)
		}
		t.Fatal("not all nodes applied all commands")
	}
	t.Logf("3 nodes elected a leader and replicated %d commands over real TCP", cmds)
}
