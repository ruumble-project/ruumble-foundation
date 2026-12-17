package consensus

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/certs"
	"github.com/ruumble-project/ruumble-foundation/internal/mesh"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

var fast = Timing{Heartbeat: 300 * time.Millisecond, Election: 300 * time.Millisecond, LeaderLease: 150 * time.Millisecond, Wait: 1500 * time.Millisecond}

// testCluster is three nodes on localhost, each with mesh, store and Raft, which can be stopped and started again.
type testCluster struct {
	t     *testing.T
	peers []mesh.Peer
	keys  []tls.Certificate
	dirs  []string
	nodes []*testNode
}

type testNode struct {
	n     *Node
	store *store.Store
	stop  func()
}

func newCluster(t *testing.T, size int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, nodes: make([]*testNode, size)}
	for i := 1; i <= size; i++ {
		cert, err := certs.SelfSigned(fmt.Sprintf("n%d", i))
		if err != nil {
			t.Fatal(err)
		}
		leaf, _ := x509.ParseCertificate(cert.Certificate[0])
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := pc.LocalAddr().String()
		pc.Close()
		c.keys = append(c.keys, cert)
		c.dirs = append(c.dirs, t.TempDir())
		c.peers = append(c.peers, mesh.Peer{Number: uint32(i), Name: fmt.Sprintf("n%d", i), Addr: addr, Pin: mesh.PinOf(leaf)})
	}
	for i := range size {
		c.start(i)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			if n != nil {
				n.stop()
			}
		}
	})
	return c
}

func (c *testCluster) start(i int) {
	t := c.t
	t.Helper()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	pc, err := net.ListenPacket("udp", c.peers[i].Addr)
	if err != nil {
		t.Fatal(err)
	}
	m, err := mesh.New(mesh.Config{Cluster: "test", Self: uint32(i + 1), Nodes: c.peers, Cert: c.keys[i], Log: quiet, PingInterval: 50 * time.Millisecond}, pc)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(c.dirs[i], "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	var voters []uint32
	for _, p := range c.peers {
		voters = append(voters, p.Number)
	}
	n, err := New(Config{Self: uint32(i + 1), Voters: voters, Dir: filepath.Join(c.dirs[i], "raft"), Mesh: m, Store: st, Log: quiet, Timing: fast, SnapshotThreshold: 4, SnapshotInterval: 100 * time.Millisecond, TrailingLogs: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		m.Run(ctx, nopHandler{})
		close(done)
	}()
	c.nodes[i] = &testNode{n: n, store: st, stop: func() {
		n.Shutdown()
		cancel()
		<-done
		pc.Close()
		st.Close()
	}}
}

func (c *testCluster) stop(i int) {
	c.nodes[i].stop()
	c.nodes[i] = nil
}

func (c *testCluster) leader() int {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, n := range c.nodes {
			if n != nil && n.n.IsLeader() {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return -1
}

func createChannel(name string) *storev1.Command {
	return &storev1.Command{Command: &storev1.Command_CreateChannel{CreateChannel: &storev1.CreateChannel{ParentId: store.Root, Name: name}}}
}

func (c *testCluster) channels(i int) int {
	chs, err := c.nodes[i].store.Channels()
	if err != nil {
		c.t.Fatal(err)
	}
	return len(chs)
}

func (c *testCluster) waitChannels(want int) {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ok := true
		for i, n := range c.nodes {
			if n != nil && c.channels(i) != want {
				ok = false
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			for i, n := range c.nodes {
				if n != nil {
					c.t.Logf("node %d: %d channels, applied %d", i+1, c.channels(i), n.store.Applied())
				}
			}
			c.t.Fatalf("not every node has %d channels", want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestCommandFromAFollowerReachesEveryNode(t *testing.T) {
	c := newCluster(t, 3)
	follower := (c.leader() + 1) % 3
	res, err := c.nodes[follower].n.Propose(context.Background(), createChannel("Kitchen"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Error != "" || res.ChannelId != 1 {
		t.Fatalf("result %+v", res)
	}
	// Propose returns once the asking node has applied it.
	if got := c.channels(follower); got != 2 {
		t.Errorf("the follower has %d channels right after its command", got)
	}
	c.waitChannels(2)
	// A refused command comes back with its reason, from a follower too.
	if res, err := c.nodes[follower].n.Propose(context.Background(), createChannel("Kitchen")); err != nil || res.Error == "" {
		t.Errorf("second Kitchen: %+v, %v", res, err)
	}
}

func TestLeaderLostAndNodeCatchesUpAfterRestart(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	if _, err := c.nodes[l].n.Propose(context.Background(), createChannel("A")); err != nil {
		t.Fatal(err)
	}
	c.waitChannels(2)
	c.stop(l)
	other := (l + 1) % 3
	// The two left elect a new leader and take commands; more than the snapshot threshold, so the restarted node
	// has to catch up past a snapshot.
	for i := range 6 {
		if _, err := c.nodes[other].n.Propose(context.Background(), createChannel(fmt.Sprintf("B%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	c.waitChannels(8)
	// Let the two take a snapshot and drop the log before it, so the restarted node cannot catch up from the log.
	time.Sleep(500 * time.Millisecond)
	c.start(l)
	c.waitChannels(8)
	if _, err := c.nodes[l].n.Propose(context.Background(), createChannel("C")); err != nil {
		t.Fatal(err)
	}
	c.waitChannels(9)
}

func TestNoChangesWithoutAMajority(t *testing.T) {
	c := newCluster(t, 3)
	c.leader()
	c.stop(0)
	c.stop(1)
	start := time.Now()
	_, err := c.nodes[2].n.Propose(context.Background(), createChannel("Alone"))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("got %v, want ErrUnavailable", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("took %v to give up", d)
	}
	if c.channels(2) != 1 {
		t.Error("a node alone changed the store")
	}
}

type nopHandler struct{}

func (nopHandler) PeerSync(uint32, *nodev1.Sync)               {}
func (nopHandler) PeerSession(uint32, *nodev1.Session)         {}
func (nopHandler) PeerSessionGone(uint32, *nodev1.SessionGone) {}
func (nopHandler) PeerStatus(uint32, *nodev1.NodeStatus)       {}
func (nopHandler) PeerUserCommand(uint32, *nodev1.UserCommand) {}
func (nopHandler) PeerDeliver(uint32, *nodev1.Deliver)         {}
func (nopHandler) PeerVoice(uint32, *nodev1.Voice)             {}
func (nopHandler) PeerDown(uint32)                             {}
func (nopHandler) Majority(bool)                               {}

// A fresh cluster takes over the store of a node that ran on its own (ADR-0039): every node ends with the same
// store and goes on from the seed's index, however many entries the single node had counted; a second seed is
// refused, and so is a file that is not a store.
func TestSeedFromASingleNodeStore(t *testing.T) {
	dir := t.TempDir()
	single, err := store.Open(filepath.Join(dir, "single.db"))
	if err != nil {
		t.Fatal(err)
	}
	local := &Local{Store: single}
	for i := range 50 {
		if _, err := local.Propose(context.Background(), createChannel(fmt.Sprintf("S%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	name, err := single.SnapshotFile()
	if err != nil {
		t.Fatal(err)
	}
	single.Close()
	seed, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CheckSeed(seed, dir); err != nil {
		t.Fatal(err)
	}
	if err := store.CheckSeed([]byte("not a store"), dir); err == nil {
		t.Error("garbage passed the check")
	}

	c := newCluster(t, 3)
	follower := (c.leader() + 1) % 3
	bad, err := c.nodes[follower].n.Propose(context.Background(), &storev1.Command{Command: &storev1.Command_SeedStore{SeedStore: &storev1.SeedStore{Store: []byte("not a store")}}})
	if err != nil || bad.Error == "" {
		t.Fatalf("garbage seed: %+v %v", bad, err)
	}
	res, err := c.nodes[follower].n.Propose(context.Background(), &storev1.Command{Command: &storev1.Command_SeedStore{SeedStore: &storev1.SeedStore{Store: seed}}})
	if err != nil || res.Error != "" {
		t.Fatalf("seed: %+v %v", res, err)
	}
	c.waitChannels(51)
	if _, err := c.nodes[c.leader()].n.Propose(context.Background(), createChannel("After")); err != nil {
		t.Fatal(err)
	}
	c.waitChannels(52)
	again, err := c.nodes[follower].n.Propose(context.Background(), &storev1.Command{Command: &storev1.Command_SeedStore{SeedStore: &storev1.SeedStore{Store: seed}}})
	if err != nil || again.Error == "" {
		t.Fatalf("second seed: %+v %v", again, err)
	}
	// A node that restarts goes on from its store, past snapshots, with the seed in place.
	c.stop(follower)
	for i := range 6 {
		if _, err := c.nodes[c.leader()].n.Propose(context.Background(), createChannel(fmt.Sprintf("L%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(500 * time.Millisecond)
	c.start(follower)
	c.waitChannels(58)
}

// Before a planned stop the leader hands over the lead, so another node leads at once; a follower does nothing.
func TestHandOver(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	if err := c.nodes[(l+1)%3].n.HandOver(time.Second); err != nil {
		t.Errorf("a follower: %v", err)
	}
	if err := c.nodes[l].n.HandOver(3 * time.Second); err != nil {
		t.Fatal(err)
	}
	if c.nodes[l].n.IsLeader() {
		t.Error("still the leader after handing over")
	}
	if nl := c.leader(); nl == l {
		t.Errorf("the lead stayed on node %d", l+1)
	}
	if _, err := c.nodes[l].n.Propose(context.Background(), createChannel("After")); err != nil {
		t.Fatal(err)
	}
}
