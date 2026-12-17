// Package consensus runs the node's part of the cluster's Raft group (ADR-0035): hashicorp/raft over streams of the
// interconnect, the log applied to the store, and commands taken on any node and appended by the leader.
package consensus

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/mesh"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// ErrUnavailable is returned when no leader takes the command in time, e.g. outside the majority.
var ErrUnavailable = errors.New("no leader in reach: the cluster takes no changes right now")

// Timing of ADR-0035; tests shorten it.
type Timing struct {
	Heartbeat   time.Duration // raft's HeartbeatTimeout; the leader sends heartbeats every tenth of it
	Election    time.Duration
	LeaderLease time.Duration
	// Wait is how long a command waits for a leader before it is unavailable.
	Wait time.Duration
}

// DefaultTiming is the timing of ADR-0035.
var DefaultTiming = Timing{Heartbeat: time.Second, Election: time.Second, LeaderLease: 500 * time.Millisecond, Wait: 2 * time.Second}

// Config sets up a node's Raft.
type Config struct {
	Self   uint32
	Voters []uint32 // every node of the cluster file, arbiters included
	Dir    string   // Raft's log, stable store and snapshots
	Mesh   *mesh.Mesh
	Store  *store.Store
	Log    *slog.Logger
	Timing Timing
	// SnapshotThreshold defaults to 8192 entries (ADR-0035).
	SnapshotThreshold uint64
	// SnapshotInterval and TrailingLogs keep Raft's defaults (2 min, 10240 entries); tests lower them to force a
	// node to catch up from a snapshot.
	SnapshotInterval time.Duration
	TrailingLogs     uint64
}

// Node is this node's Raft.
type Node struct {
	cfg   Config
	log   *slog.Logger
	r     *raft.Raft
	store *store.Store
	layer *layer
	bolt  *raftboltdb.BoltStore
}

// New sets Raft up and starts it. It registers its streams with the mesh, so it must be called before the mesh runs.
func New(cfg Config) (*Node, error) {
	if cfg.Timing == (Timing{}) {
		cfg.Timing = DefaultTiming
	}
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = 8192
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	n := &Node{cfg: cfg, log: cfg.Log, store: cfg.Store}
	n.layer = &layer{self: cfg.Self, mesh: cfg.Mesh, conns: make(chan net.Conn), closed: make(chan struct{})}
	cfg.Mesh.Handle(nodev1.StreamKind_STREAM_KIND_RAFT, n.layer.accept)
	cfg.Mesh.Handle(nodev1.StreamKind_STREAM_KIND_COMMAND, n.serveCommand)

	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, err
	}
	hlog := hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Warn, Output: os.Stderr})
	bolt, err := raftboltdb.New(raftboltdb.Options{Path: filepath.Join(cfg.Dir, "raft.db")})
	if err != nil {
		return nil, err
	}
	n.bolt = bolt
	snaps, err := raft.NewFileSnapshotStoreWithLogger(cfg.Dir, 2, hlog)
	if err != nil {
		return nil, err
	}
	// The store keeps its own state on disk; it is restored from a snapshot only when it is behind the newest one
	// (a lost or damaged file), before Raft starts (ADR-0035).
	if list, err := snaps.List(); err == nil && len(list) > 0 && cfg.Store.Applied() < list[0].Index {
		n.log.Warn("store behind the newest snapshot, restoring", "applied", cfg.Store.Applied(), "snapshot", list[0].Index)
		_, rc, err := snaps.Open(list[0].ID)
		if err != nil {
			return nil, err
		}
		err = cfg.Store.Restore(rc)
		rc.Close()
		if err != nil {
			return nil, err
		}
	}
	transport := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream:  n.layer,
		MaxPool: 3,
		Timeout: 2 * time.Second,
		Logger:  hlog,
	})

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(strconv.Itoa(int(cfg.Self)))
	rc.HeartbeatTimeout = cfg.Timing.Heartbeat
	rc.ElectionTimeout = cfg.Timing.Election
	rc.LeaderLeaseTimeout = cfg.Timing.LeaderLease
	rc.SnapshotThreshold = cfg.SnapshotThreshold
	rc.NoSnapshotRestoreOnStart = true
	if cfg.SnapshotInterval > 0 {
		rc.SnapshotInterval = cfg.SnapshotInterval
	}
	if cfg.TrailingLogs > 0 {
		rc.TrailingLogs = cfg.TrailingLogs
	}
	rc.Logger = hlog

	has, err := raft.HasExistingState(bolt, bolt, snaps)
	if err != nil {
		return nil, err
	}
	r, err := raft.NewRaft(rc, &fsm{store: cfg.Store, log: cfg.Log}, bolt, bolt, snaps, transport)
	if err != nil {
		return nil, err
	}
	n.r = r
	// Log every change of leader, so operators and the harness see who leads.
	obs := make(chan raft.Observation, 16)
	r.RegisterObserver(raft.NewObserver(obs, false, func(o *raft.Observation) bool {
		_, ok := o.Data.(raft.LeaderObservation)
		return ok
	}))
	go func() {
		for o := range obs {
			lo := o.Data.(raft.LeaderObservation)
			n.log.Info("raft leader", "leader", string(lo.LeaderID), "term", n.r.CurrentTerm(), "self", lo.LeaderID == rc.LocalID)
		}
	}()
	if !has {
		// Every node bootstraps with the same list from the cluster file; Raft allows that (ADR-0035).
		var servers []raft.Server
		for _, v := range cfg.Voters {
			id := strconv.Itoa(int(v))
			servers = append(servers, raft.Server{Suffrage: raft.Voter, ID: raft.ServerID(id), Address: raft.ServerAddress(id)})
		}
		if err := r.BootstrapCluster(raft.Configuration{Servers: servers}).Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			return nil, err
		}
		n.log.Info("raft bootstrapped", "voters", len(servers))
	}
	return n, nil
}

// Shutdown stops Raft.
func (n *Node) Shutdown() {
	n.layer.Close()
	n.r.Shutdown().Error()
	n.bolt.Close()
}

// Term is the current Raft term.
func (n *Node) Term() uint64 { return n.r.CurrentTerm() }

// Leader is the leader's node number, or 0 while there is none.
func (n *Node) Leader() uint32 {
	_, id := n.r.LeaderWithID()
	v, _ := strconv.Atoi(string(id))
	return uint32(v)
}

// HandOver gives the lead to another voter if this node has it, before a planned stop (ADR-0039, step 3), so
// commands do not wait for an election timeout. A node that does not lead does nothing.
func (n *Node) HandOver(timeout time.Duration) error {
	if !n.IsLeader() {
		return nil
	}
	f := n.r.LeadershipTransfer()
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		return errors.New("timed out")
	}
}

// IsLeader says whether this node leads.
func (n *Node) IsLeader() bool { return n.r.State() == raft.Leader }

// Propose stamps cmd with id and time, has the leader append it, and returns once this node has applied it, with
// what applying returned. Without a leader within the wait it returns ErrUnavailable.
func (n *Node) Propose(ctx context.Context, cmd *storev1.Command) (*storev1.Result, error) {
	cmd = proto.Clone(cmd).(*storev1.Command)
	if len(cmd.Id) == 0 {
		cmd.Id = make([]byte, 16)
		rand.Read(cmd.Id)
	}
	if cmd.ProposedAtUnixMs == 0 {
		cmd.ProposedAtUnixMs = time.Now().UnixMilli()
	}
	b, err := proto.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	wctx, cancel := context.WithTimeout(ctx, n.cfg.Timing.Wait)
	defer cancel()
	for {
		index, resBytes, err := n.append(wctx, b)
		if err == nil {
			if err := n.store.WaitApplied(ctx, index); err != nil {
				return nil, err
			}
			var res storev1.Result
			if err := proto.Unmarshal(resBytes, &res); err != nil {
				return nil, err
			}
			return &res, nil
		}
		if !errors.Is(err, errRetry) {
			return nil, err
		}
		select {
		case <-wctx.Done():
			return nil, ErrUnavailable
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// errRetry means: no leader right now, or it changed; ask again.
var errRetry = errors.New("retry")

// append has the command appended, here when this node leads, else by the leader over a command stream.
func (n *Node) append(ctx context.Context, b []byte) (uint64, []byte, error) {
	if n.IsLeader() {
		return n.applyHere(b)
	}
	leader := n.Leader()
	if leader == 0 || leader == n.cfg.Self {
		return 0, nil, errRetry
	}
	conn, err := n.cfg.Mesh.OpenStream(ctx, leader, nodev1.StreamKind_STREAM_KIND_COMMAND)
	if err != nil {
		return 0, nil, errRetry
	}
	defer conn.Close()
	if dl, ok := ctx.Deadline(); ok {
		conn.SetDeadline(dl)
	}
	if _, err := protodelim.MarshalTo(conn, &nodev1.CommandRequest{Command: b}); err != nil {
		return 0, nil, errRetry
	}
	var resp nodev1.CommandResponse
	if err := (protodelim.UnmarshalOptions{MaxSize: store.MaxSeed + 1<<20}).UnmarshalFrom(bufio.NewReader(conn), &resp); err != nil {
		return 0, nil, errRetry
	}
	switch resp.Error {
	case nodev1.CommandError_COMMAND_ERROR_UNSPECIFIED:
		return resp.Index, resp.Result, nil
	case nodev1.CommandError_COMMAND_ERROR_INVALID:
		return 0, nil, errors.New("the leader could not read the command")
	}
	return 0, nil, errRetry
}

func (n *Node) applyHere(b []byte) (uint64, []byte, error) {
	f := n.r.Apply(b, n.cfg.Timing.Wait)
	if err := f.Error(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) || errors.Is(err, raft.ErrEnqueueTimeout) {
			return 0, nil, errRetry
		}
		return 0, nil, err
	}
	res, _ := f.Response().(*storev1.Result)
	if res == nil {
		res = &storev1.Result{}
	}
	out, err := proto.Marshal(res)
	return f.Index(), out, err
}

// serveCommand answers a command stream from a follower.
func (n *Node) serveCommand(peer uint32, conn net.Conn) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(n.cfg.Timing.Wait + time.Second))
	var req nodev1.CommandRequest
	if err := (protodelim.UnmarshalOptions{MaxSize: store.MaxSeed + 1<<20}).UnmarshalFrom(bufio.NewReader(conn), &req); err != nil {
		return
	}
	resp := &nodev1.CommandResponse{Term: n.Term()}
	var cmd storev1.Command
	switch {
	case proto.Unmarshal(req.Command, &cmd) != nil:
		resp.Error = nodev1.CommandError_COMMAND_ERROR_INVALID
	case !n.IsLeader():
		resp.Error = nodev1.CommandError_COMMAND_ERROR_NOT_LEADER
	default:
		index, res, err := n.applyHere(req.Command)
		switch {
		case errors.Is(err, errRetry):
			resp.Error = nodev1.CommandError_COMMAND_ERROR_NOT_LEADER
		case err != nil:
			resp.Error = nodev1.CommandError_COMMAND_ERROR_UNAVAILABLE
		default:
			resp.Index, resp.Result = index, res
		}
	}
	protodelim.MarshalTo(conn, resp)
}

// fsm applies the log to the store.
type fsm struct {
	store *store.Store
	log   *slog.Logger
}

func (f *fsm) Apply(l *raft.Log) any {
	if l.Type != raft.LogCommand {
		return nil
	}
	var cmd storev1.Command
	if err := proto.Unmarshal(l.Data, &cmd); err != nil {
		f.stop(l.Index, err)
	}
	res, err := f.store.Apply(l.Index, &cmd)
	if err != nil {
		f.stop(l.Index, err)
	}
	return res
}

// stop ends the node: an entry it cannot apply must not be skipped (ADR-0035), and the next start tries again.
func (f *fsm) stop(index uint64, err error) {
	f.log.Error("cannot apply the log; stopping", "index", index, "err", err)
	panic(fmt.Sprintf("cannot apply log entry %d: %v", index, err))
}

func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	name, err := f.store.SnapshotFile()
	if err != nil {
		return nil, err
	}
	return &snapshot{file: name}, nil
}

func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	return f.store.Restore(rc)
}

type snapshot struct{ file string }

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	f, err := os.Open(s.file)
	if err != nil {
		sink.Cancel()
		return err
	}
	defer f.Close()
	if _, err := io.Copy(sink, f); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *snapshot) Release() { os.Remove(s.file) }

// layer is Raft's StreamLayer on the interconnect: an address is a node number.
type layer struct {
	self   uint32
	mesh   *mesh.Mesh
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func (l *layer) accept(peer uint32, c net.Conn) {
	select {
	case l.conns <- c:
	case <-l.closed:
		c.Close()
	}
}

func (l *layer) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, errors.New("raft transport closed")
	}
}

func (l *layer) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *layer) Addr() net.Addr { return mesh.NodeAddr(l.self) }

func (l *layer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	v, err := strconv.Atoi(string(address))
	if err != nil {
		return nil, fmt.Errorf("raft address %q is not a node number", address)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return l.mesh.OpenStream(ctx, uint32(v), nodev1.StreamKind_STREAM_KIND_RAFT)
}
