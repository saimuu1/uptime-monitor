package qnode

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/raft"
)

// makeClientCluster starts an n-node cluster where every node also serves the
// client protocol, and returns a Client wired to all client addresses.
func makeClientCluster(t *testing.T, n int) (map[raft.NodeID]*Node, *Client) {
	t.Helper()
	ids := make([]raft.NodeID, n)
	for i := range ids {
		ids[i] = raft.NodeID(i + 1)
	}

	raftAddr := map[raft.NodeID]string{}
	raftLn := map[raft.NodeID]net.Listener{}
	clientAddr := map[raft.NodeID]string{}
	clientLn := map[raft.NodeID]net.Listener{}
	for _, id := range ids {
		rl, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		cl, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		raftLn[id], raftAddr[id] = rl, rl.Addr().String()
		clientLn[id], clientAddr[id] = cl, cl.Addr().String()
	}

	active := map[raft.NodeID]*Node{}
	for _, id := range ids {
		peers := map[raft.NodeID]string{}
		for _, other := range ids {
			if other != id {
				peers[other] = raftAddr[other]
			}
		}
		node, err := Start(Config{
			ID: id, Peers: peers, Listener: raftLn[id], ClientListener: clientLn[id],
			DataDir: t.TempDir(), LeaseDur: 200 * time.Millisecond, TickInterval: 50 * time.Millisecond,
			Raft: tcpConfig(),
		})
		if err != nil {
			t.Fatalf("start node %d: %v", id, err)
		}
		active[id] = node
	}
	client := NewClient(clientAddr)
	t.Cleanup(func() {
		client.Close()
		for _, node := range active {
			node.Stop()
		}
	})
	return active, client
}

func anyLeader(active map[raft.NodeID]*Node) bool {
	for _, node := range active {
		if node.IsLeader() {
			return true
		}
	}
	return false
}

// TestClientFollowsLeader proves the client works through leader redirection:
// it starts with no idea who the leader is, so its first probe may hit a
// follower, which redirects it. It enqueues jobs, then leases and acks them all.
func TestClientFollowsLeader(t *testing.T) {
	active, client := makeClientCluster(t, 3)
	if !waitFor(5*time.Second, func() bool { return anyLeader(active) }) {
		t.Fatal("no leader")
	}

	const jobs = 10
	for i := 0; i < jobs; i++ {
		if err := client.Enqueue("j"+strconv.Itoa(i), nil); err != nil {
			t.Fatalf("enqueue j%d: %v", i, err)
		}
	}

	// Lease + ack everything through the client until the queue drains.
	acked := 0
	deadline := time.Now().Add(10 * time.Second)
	for acked < jobs && time.Now().Before(deadline) {
		job, ok, err := client.Lease("w1")
		if err != nil {
			t.Fatalf("lease: %v", err)
		}
		if !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if err := client.Ack(job.ID); err != nil {
			t.Fatalf("ack %s: %v", job.ID, err)
		}
		acked++
	}
	if acked != jobs {
		t.Fatalf("acked %d/%d through the client", acked, jobs)
	}
}

// TestClientSurvivesLeaderCrash proves the client transparently re-targets a new
// leader: after enqueuing, we crash the leader; the client keeps leasing and
// acking against the newly elected leader until every job is done.
func TestClientSurvivesLeaderCrash(t *testing.T) {
	active, client := makeClientCluster(t, 3)
	if !waitFor(5*time.Second, func() bool { return anyLeader(active) }) {
		t.Fatal("no leader")
	}

	const jobs = 15
	for i := 0; i < jobs; i++ {
		if err := client.Enqueue("j"+strconv.Itoa(i), nil); err != nil {
			t.Fatalf("enqueue j%d: %v", i, err)
		}
	}

	// Drain a few, then crash the leader.
	acked := 0
	drain := func(limit int) {
		for acked < limit {
			job, ok, err := client.Lease("w1")
			if err != nil || !ok {
				return
			}
			if client.Ack(job.ID) == nil {
				acked++
			}
		}
	}
	drain(5)

	var victim raft.NodeID
	for id, node := range active {
		if node.IsLeader() {
			victim = id
			break
		}
	}
	if victim == 0 {
		t.Fatal("no leader to crash")
	}
	active[victim].Stop()
	delete(active, victim)
	t.Logf("crashed leader node %d after %d acks; client must re-target", victim, acked)

	// The client keeps going against the new leader until all jobs are done.
	deadline := time.Now().Add(20 * time.Second)
	for acked < jobs && time.Now().Before(deadline) {
		job, ok, err := client.Lease("w1")
		if err != nil || !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if client.Ack(job.ID) == nil {
			acked++
		}
	}
	if acked != jobs {
		t.Fatalf("only %d/%d jobs acked through the client after leader crash", acked, jobs)
	}
	t.Logf("client completed all %d jobs across a leader crash", jobs)
}
