package qnode

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/saimuu1/uptime-monitor/internal/queue"
	"github.com/saimuu1/uptime-monitor/internal/raft"
	"github.com/saimuu1/uptime-monitor/internal/raftqueue"
)

// Client/queue wire protocol. A client may connect to ANY node; only the leader
// can serve writes, so a non-leader replies NotLeader with the leader's id and
// the client retries against it. Messages are length-framed JSON.

type clientReq struct {
	Op      string `json:"op"` // "enqueue" | "lease" | "ack"
	JobID   string `json:"id,omitempty"`
	Payload []byte `json:"p,omitempty"`
	Worker  string `json:"w,omitempty"`
}

type clientResp struct {
	OK        bool       `json:"ok"`            // for enqueue/ack: committed; for lease: a job was leased
	NotLeader bool       `json:"nl,omitempty"`  // this node isn't the leader
	LeaderID  uint64     `json:"lid,omitempty"` // who the leader is (0 if unknown)
	Job       *queue.Job `json:"job,omitempty"` // for lease, when OK
	Err       string     `json:"err,omitempty"`
}

// --- server side (runs on every node) ---

func (n *Node) acceptClients() {
	for {
		c, err := n.clientLn.Accept()
		if err != nil {
			return // listener closed
		}
		n.cmu.Lock()
		if n.closed {
			n.cmu.Unlock()
			c.Close()
			return
		}
		n.clientConns = append(n.clientConns, c)
		n.cmu.Unlock()
		go n.serveClient(c)
	}
}

func (n *Node) serveClient(c net.Conn) {
	defer c.Close()
	for {
		b, err := readFrame(c)
		if err != nil {
			return
		}
		var req clientReq
		if json.Unmarshal(b, &req) != nil {
			return
		}
		resp := n.handleClient(req)
		out, err := json.Marshal(resp)
		if err != nil {
			return
		}
		if writeFrame(c, out) != nil {
			return
		}
	}
}

func (n *Node) handleClient(req clientReq) clientResp {
	if !n.IsLeader() {
		return clientResp{NotLeader: true, LeaderID: uint64(n.raft.LeaderID())}
	}
	var err error
	resp := clientResp{}
	switch req.Op {
	case "enqueue":
		err = n.svc.Enqueue(req.JobID, req.Payload)
		resp.OK = err == nil
	case "lease":
		var job queue.Job
		var ok bool
		job, ok, err = n.svc.Lease(req.Worker)
		resp.OK = ok
		if ok {
			resp.Job = &job
		}
	case "ack":
		err = n.svc.Ack(req.JobID)
		resp.OK = err == nil
	default:
		resp.Err = "unknown op " + req.Op
		return resp
	}
	// Leadership may have changed between the check and the propose.
	if err == raftqueue.ErrNotLeader {
		return clientResp{NotLeader: true, LeaderID: uint64(n.raft.LeaderID())}
	}
	if err != nil {
		resp.Err = err.Error()
	}
	return resp
}

// --- client side (used by the scheduler/checker processes) ---

// Client talks to a queue cluster, automatically following redirects to the
// current leader. Safe for concurrent use.
type Client struct {
	addrs   map[raft.NodeID]string // node id -> client address
	order   []raft.NodeID          // stable iteration order for probing
	timeout time.Duration

	mu     sync.Mutex
	leader raft.NodeID // best guess; 0 = unknown
	conns  map[raft.NodeID]net.Conn
}

// NewClient builds a client given every node's client address.
func NewClient(addrs map[raft.NodeID]string) *Client {
	order := make([]raft.NodeID, 0, len(addrs))
	for id := range addrs {
		order = append(order, id)
	}
	return &Client{
		addrs:   addrs,
		order:   order,
		timeout: 2 * time.Second,
		conns:   map[raft.NodeID]net.Conn{},
	}
}

// Close drops all cached connections.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, conn := range c.conns {
		conn.Close()
		delete(c.conns, id)
	}
}

// Enqueue adds a job to the queue (idempotent by id).
func (c *Client) Enqueue(id string, payload []byte) error {
	_, err := c.do(clientReq{Op: "enqueue", JobID: id, Payload: payload})
	return err
}

// Lease leases the oldest waiting job, or ok=false if none are waiting.
func (c *Client) Lease(worker string) (queue.Job, bool, error) {
	resp, err := c.do(clientReq{Op: "lease", Worker: worker})
	if err != nil {
		return queue.Job{}, false, err
	}
	if resp.Job == nil {
		return queue.Job{}, resp.OK, nil
	}
	return *resp.Job, resp.OK, nil
}

// Ack marks a job done.
func (c *Client) Ack(id string) error {
	_, err := c.do(clientReq{Op: "ack", JobID: id})
	return err
}

// ErrNoLeader is returned when the client can't find a leader within its budget.
var ErrNoLeader = fmt.Errorf("qnode client: no leader reachable")

// do sends a request, following NotLeader redirects until it reaches the leader
// or runs out of attempts. It tries the cached leader first, then every node.
func (c *Client) do(req clientReq) (clientResp, error) {
	deadline := time.Now().Add(c.timeout)
	for attempt := 0; attempt < 2*len(c.order)+4 && time.Now().Before(deadline); attempt++ {
		target := c.pickTarget(attempt)
		if target == 0 {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		resp, err := c.send(target, req)
		if err != nil {
			c.forget(target)
			continue
		}
		if resp.NotLeader {
			c.setLeader(raft.NodeID(resp.LeaderID)) // may be 0 (unknown) -> probe next
			continue
		}
		c.setLeader(target) // this node answered as leader
		if resp.Err != "" {
			return resp, fmt.Errorf("qnode client: %s", resp.Err)
		}
		return resp, nil
	}
	return clientResp{}, ErrNoLeader
}

// pickTarget chooses which node to try: the cached leader first, then a
// round-robin sweep over all nodes.
func (c *Client) pickTarget(attempt int) raft.NodeID {
	c.mu.Lock()
	defer c.mu.Unlock()
	if attempt == 0 && c.leader != 0 {
		return c.leader
	}
	if len(c.order) == 0 {
		return 0
	}
	return c.order[attempt%len(c.order)]
}

func (c *Client) setLeader(id raft.NodeID) {
	c.mu.Lock()
	c.leader = id
	c.mu.Unlock()
}

func (c *Client) send(to raft.NodeID, req clientReq) (clientResp, error) {
	conn, err := c.conn(to)
	if err != nil {
		return clientResp{}, err
	}
	body, err := json.Marshal(req)
	if err != nil {
		return clientResp{}, err
	}
	_ = conn.SetDeadline(time.Now().Add(c.timeout))
	if err := writeFrame(conn, body); err != nil {
		return clientResp{}, err
	}
	respBytes, err := readFrame(conn)
	if err != nil {
		return clientResp{}, err
	}
	var resp clientResp
	if err := json.Unmarshal(respBytes, &resp); err != nil {
		return clientResp{}, err
	}
	return resp, nil
}

func (c *Client) conn(to raft.NodeID) (net.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.conns[to]; ok {
		return conn, nil
	}
	addr, ok := c.addrs[to]
	if !ok {
		return nil, fmt.Errorf("qnode client: unknown node %d", to)
	}
	conn, err := net.DialTimeout("tcp", addr, c.timeout)
	if err != nil {
		return nil, err
	}
	c.conns[to] = conn
	return conn, nil
}

func (c *Client) forget(to raft.NodeID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.conns[to]; ok {
		conn.Close()
		delete(c.conns, to)
	}
	if c.leader == to {
		c.leader = 0
	}
}

// --- length-framed messages ([4-byte big-endian length][payload]) ---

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
