// Package rafttcp is a real network transport for the Raft engine: it implements
// raft.Network over TCP so nodes in different processes (or machines) can form a
// cluster, instead of the in-memory test network. Messages are length-framed
// JSON ([4-byte big-endian length][payload]); each peer link is one cached TCP
// connection used request/response under a mutex, re-dialed on any error (which
// Raft treats as "peer unreachable").
//
// This is deliberately simple (one connection per peer, blocking request/
// response). Throughput work — pooling, pipelining, or swapping in gRPC — is a
// later optimization; the point here is a working cross-process transport.
package rafttcp

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/raft"
)

// RPC kinds on the wire.
const (
	kindVote   uint8 = 1
	kindAppend uint8 = 2
	kindSnap   uint8 = 3
)

const rpcTimeout = 400 * time.Millisecond

type envelope struct {
	Kind uint8           `json:"k"`
	Data json.RawMessage `json:"d"`
}

// peerLink is one cached connection to a peer, serialized by its mutex.
type peerLink struct {
	mu   sync.Mutex
	addr string
	c    net.Conn
}

func (p *peerLink) reset() {
	if p.c != nil {
		p.c.Close()
		p.c = nil
	}
}

// Transport implements raft.Network over TCP.
type Transport struct {
	self  raft.NodeID
	ln    net.Listener
	links map[raft.NodeID]*peerLink

	mu     sync.Mutex
	node   *raft.Raft
	closed bool
	conns  []net.Conn // accepted server-side connections, closed on Close
}

// New creates a transport for node self, given each peer's address and a
// listener already bound to this node's own address. Call Attach then Serve.
func New(self raft.NodeID, peers map[raft.NodeID]string, ln net.Listener) *Transport {
	links := make(map[raft.NodeID]*peerLink, len(peers))
	for id, addr := range peers {
		links[id] = &peerLink{addr: addr}
	}
	return &Transport{self: self, ln: ln, links: links}
}

// Attach gives the transport the local raft node it dispatches incoming RPCs to.
func (t *Transport) Attach(r *raft.Raft) {
	t.mu.Lock()
	t.node = r
	t.mu.Unlock()
}

// Serve starts accepting connections and dispatching RPCs to the attached node.
func (t *Transport) Serve() {
	go func() {
		for {
			c, err := t.ln.Accept()
			if err != nil {
				return // listener closed
			}
			t.mu.Lock()
			if t.closed {
				t.mu.Unlock()
				c.Close()
				return
			}
			t.conns = append(t.conns, c)
			t.mu.Unlock()
			go t.handleConn(c)
		}
	}()
}

// Close stops the transport and closes all connections.
func (t *Transport) Close() {
	t.mu.Lock()
	t.closed = true
	conns := t.conns
	t.conns = nil
	t.mu.Unlock()

	t.ln.Close()
	for _, c := range conns {
		c.Close()
	}
	for _, l := range t.links {
		l.mu.Lock()
		l.reset()
		l.mu.Unlock()
	}
}

func (t *Transport) handleConn(c net.Conn) {
	defer c.Close()
	for {
		req, err := readFrame(c)
		if err != nil {
			return
		}
		var env envelope
		if json.Unmarshal(req, &env) != nil {
			return
		}
		reply, err := t.dispatch(env)
		if err != nil {
			return
		}
		if err := writeFrame(c, reply); err != nil {
			return
		}
	}
}

func (t *Transport) dispatch(env envelope) ([]byte, error) {
	t.mu.Lock()
	node := t.node
	t.mu.Unlock()
	if node == nil {
		return nil, errors.New("rafttcp: no node attached")
	}
	switch env.Kind {
	case kindVote:
		var a raft.RequestVoteArgs
		if err := json.Unmarshal(env.Data, &a); err != nil {
			return nil, err
		}
		return json.Marshal(node.HandleRequestVote(a))
	case kindAppend:
		var a raft.AppendEntriesArgs
		if err := json.Unmarshal(env.Data, &a); err != nil {
			return nil, err
		}
		return json.Marshal(node.HandleAppendEntries(a))
	case kindSnap:
		var a raft.InstallSnapshotArgs
		if err := json.Unmarshal(env.Data, &a); err != nil {
			return nil, err
		}
		return json.Marshal(node.HandleInstallSnapshot(a))
	default:
		return nil, fmt.Errorf("rafttcp: unknown kind %d", env.Kind)
	}
}

// --- raft.Network (client side) ---

func (t *Transport) SendRequestVote(_ raft.NodeID, to raft.NodeID, a raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	var r raft.RequestVoteReply
	err := t.roundtrip(to, kindVote, a, &r)
	return r, err
}

func (t *Transport) SendAppendEntries(_ raft.NodeID, to raft.NodeID, a raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	var r raft.AppendEntriesReply
	err := t.roundtrip(to, kindAppend, a, &r)
	return r, err
}

func (t *Transport) SendInstallSnapshot(_ raft.NodeID, to raft.NodeID, a raft.InstallSnapshotArgs) (raft.InstallSnapshotReply, error) {
	var r raft.InstallSnapshotReply
	err := t.roundtrip(to, kindSnap, a, &r)
	return r, err
}

// roundtrip sends one request to a peer and decodes its reply, re-dialing on any
// connection error. An error means "unreachable", which Raft handles.
func (t *Transport) roundtrip(to raft.NodeID, kind uint8, args, reply any) error {
	link, ok := t.links[to]
	if !ok {
		return fmt.Errorf("rafttcp: unknown peer %d", to)
	}
	data, err := json.Marshal(args)
	if err != nil {
		return err
	}
	frame, err := json.Marshal(envelope{Kind: kind, Data: data})
	if err != nil {
		return err
	}

	link.mu.Lock()
	defer link.mu.Unlock()
	if link.c == nil {
		c, err := net.DialTimeout("tcp", link.addr, rpcTimeout)
		if err != nil {
			return err
		}
		link.c = c
	}
	_ = link.c.SetDeadline(time.Now().Add(rpcTimeout))
	if err := writeFrame(link.c, frame); err != nil {
		link.reset()
		return err
	}
	resp, err := readFrame(link.c)
	if err != nil {
		link.reset()
		return err
	}
	return json.Unmarshal(resp, reply)
}

// --- framing ---

func writeFrame(w io.Writer, b []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(b)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(b)
	return err
}

func readFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
