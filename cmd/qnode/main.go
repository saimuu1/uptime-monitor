// Command qnode runs one node of the durable, replicated work queue
// (internal/qnode). A cluster is several qnodes pointed at each other's
// addresses. Configuration comes from the environment:
//
//	QNODE_ID            this node's id (a positive integer), e.g. 1
//	QNODE_LISTEN        host:port for raft peer traffic, e.g. 0.0.0.0:7001
//	QNODE_CLIENT_LISTEN host:port for external queue clients, e.g. 0.0.0.0:8001
//	                    (optional; omit to run with no client port)
//	QNODE_PEERS         comma-separated "id@host:port" for every OTHER node,
//	                    e.g. 2@node2:7001,3@node3:7001  (empty = single node)
//	QNODE_DATA          data directory for the raft log/state (default ./qnode-data-<id>)
//
// It logs its role periodically and shuts down cleanly on SIGINT/SIGTERM.
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/qnode"
	"github.com/saimuu1/uptime-monitor/internal/raft"
)

func main() {
	id, err := strconv.ParseUint(os.Getenv("QNODE_ID"), 10, 64)
	if err != nil || id == 0 {
		log.Fatalf("QNODE_ID must be a positive integer, got %q", os.Getenv("QNODE_ID"))
	}
	listen := os.Getenv("QNODE_LISTEN")
	if listen == "" {
		log.Fatal("QNODE_LISTEN is required (host:port)")
	}
	peers, err := parsePeers(os.Getenv("QNODE_PEERS"))
	if err != nil {
		log.Fatalf("QNODE_PEERS: %v", err)
	}
	dataDir := os.Getenv("QNODE_DATA")
	if dataDir == "" {
		dataDir = fmt.Sprintf("./qnode-data-%d", id)
	}

	ln, err := net.Listen("tcp", listen)
	if err != nil {
		log.Fatalf("listen on %s: %v", listen, err)
	}

	var clientLn net.Listener
	if clientAddr := os.Getenv("QNODE_CLIENT_LISTEN"); clientAddr != "" {
		clientLn, err = net.Listen("tcp", clientAddr)
		if err != nil {
			log.Fatalf("client listen on %s: %v", clientAddr, err)
		}
	}

	node, err := qnode.Start(qnode.Config{
		ID:             raft.NodeID(id),
		Peers:          peers,
		Listener:       ln,
		ClientListener: clientLn,
		DataDir:        dataDir,
		LeaseDur:       30 * time.Second,
		TickInterval:   2 * time.Second,
		Raft:           raft.DefaultConfig(),
	})
	if err != nil {
		log.Fatalf("start node: %v", err)
	}
	log.Printf("qnode %d up: listen=%s client=%s peers=%d data=%s",
		id, listen, os.Getenv("QNODE_CLIENT_LISTEN"), len(peers), dataDir)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Log role transitions so an operator can see who the leader is.
	go func() {
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		last := ""
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				role := "follower"
				if node.IsLeader() {
					role = "leader"
				}
				if role != last {
					log.Printf("qnode %d is now %s", id, role)
					last = role
				}
			}
		}
	}()

	<-ctx.Done()
	log.Printf("qnode %d shutting down", id)
	node.Stop()
}

// parsePeers parses "id@host:port,id@host:port" into a map. Empty input is a
// valid single-node cluster.
func parsePeers(s string) (map[raft.NodeID]string, error) {
	peers := map[raft.NodeID]string{}
	s = strings.TrimSpace(s)
	if s == "" {
		return peers, nil
	}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		at := strings.IndexByte(part, '@')
		if at <= 0 || at == len(part)-1 {
			return nil, fmt.Errorf("bad peer %q (want id@host:port)", part)
		}
		pid, err := strconv.ParseUint(part[:at], 10, 64)
		if err != nil || pid == 0 {
			return nil, fmt.Errorf("bad peer id in %q", part)
		}
		peers[raft.NodeID(pid)] = part[at+1:]
	}
	return peers, nil
}
