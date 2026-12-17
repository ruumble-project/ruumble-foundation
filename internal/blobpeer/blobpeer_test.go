package blobpeer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/blob"
	"github.com/ruumble-project/ruumble-foundation/internal/certs"
	"github.com/ruumble-project/ruumble-foundation/internal/mesh"
)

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

type node struct {
	mesh  *mesh.Mesh
	blobs *blob.Store
	peer  *Peer
}

// three nodes, the third an arbiter without files; every node with files serves them
func cluster(t *testing.T) []*node {
	t.Helper()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	var peers []mesh.Peer
	var keys []tls.Certificate
	var conns []net.PacketConn
	for i := 1; i <= 3; i++ {
		cert, err := certs.SelfSigned(fmt.Sprintf("n%d", i))
		if err != nil {
			t.Fatal(err)
		}
		leaf, _ := x509.ParseCertificate(cert.Certificate[0])
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, pc)
		keys = append(keys, cert)
		peers = append(peers, mesh.Peer{Number: uint32(i), Name: fmt.Sprintf("n%d", i), Addr: pc.LocalAddr().String(), Pin: mesh.PinOf(leaf), Arbiter: i == 3})
	}
	var nodes []*node
	for i := range 3 {
		m, err := mesh.New(mesh.Config{Cluster: "test", Self: uint32(i + 1), Nodes: peers, Cert: keys[i], Log: quiet, PingInterval: 50 * time.Millisecond}, conns[i])
		if err != nil {
			t.Fatal(err)
		}
		n := &node{mesh: m}
		if i < 2 {
			if n.blobs, err = blob.Open(t.TempDir()); err != nil {
				t.Fatal(err)
			}
			n.peer = New(m, n.blobs, quiet)
			m.Handle(nodev1.StreamKind_STREAM_KIND_BLOB, n.peer.Serve)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { m.Run(ctx, nopHandler{}); close(done) }()
		pc := conns[i]
		t.Cleanup(func() { cancel(); <-done; pc.Close() })
		nodes = append(nodes, n)
	}
	// wait until every node sees both peers
	deadline := time.Now().Add(5 * time.Second)
	for _, n := range nodes {
		for len(n.mesh.Peers()) < 2 {
			if time.Now().After(deadline) {
				t.Fatal("peers did not connect")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	return nodes
}

func put(t *testing.T, s *blob.Store, b []byte) string {
	t.Helper()
	h, err := s.Put(bytes.NewReader(b), uint64(len(b)), 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestFetchFromAPeer(t *testing.T) {
	nodes := cluster(t)
	ctx := context.Background()
	big := bytes.Repeat([]byte("ruumble "), 200_000) // 1.6 MB, more than one write
	h := put(t, nodes[0].blobs, big)
	if err := nodes[1].peer.Fetch(ctx, h); err != nil {
		t.Fatal(err)
	}
	f, size, err := nodes[1].blobs.Open(h)
	if err != nil || size != int64(len(big)) {
		t.Fatalf("fetched file: %d %v", size, err)
	}
	f.Close()
	// a file nobody holds
	none := sha256.Sum256([]byte("nobody"))
	if err := nodes[1].peer.Fetch(ctx, hex.EncodeToString(none[:])); err != ErrNotFound {
		t.Errorf("unknown file: %v", err)
	}
}

func TestKeepFetchesWhatPostsReferTo(t *testing.T) {
	nodes := cluster(t)
	h1 := put(t, nodes[0].blobs, []byte("first"))
	h2 := put(t, nodes[0].blobs, []byte("second"))
	var mu sync.Mutex
	refs := map[string]bool{h1: true}
	kick := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go nodes[1].peer.Keep(ctx, func() (map[string]bool, error) {
		mu.Lock()
		defer mu.Unlock()
		return refs, nil
	}, kick, time.Hour)
	waitHas := func(h string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !nodes[1].blobs.Has(h) {
			if time.Now().After(deadline) {
				t.Fatalf("node 2 never got %s", h[:8])
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitHas(h1)
	if nodes[1].blobs.Has(h2) {
		t.Error("a file no post refers to was fetched")
	}
	mu.Lock()
	refs = map[string]bool{h1: true, h2: true}
	mu.Unlock()
	kick <- struct{}{}
	waitHas(h2)
}

func copyFile(from, to string) error {
	b, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(to), 0o700); err != nil {
		return err
	}
	return os.WriteFile(to, b, 0o600)
}

// A peer that answers with other bytes than asked for: the file is not taken as the one asked for.
func TestWrongBytesAreRefused(t *testing.T) {
	nodes := cluster(t)
	asked := sha256.Sum256([]byte("asked"))
	h := hex.EncodeToString(asked[:])
	// node 1 serves "other" under the asked name by placing it at that path
	other := put(t, nodes[0].blobs, []byte("other"))
	if err := copyFile(nodes[0].blobs.Path(other), nodes[0].blobs.Path(h)); err != nil {
		t.Fatal(err)
	}
	if err := nodes[1].peer.Fetch(context.Background(), h); err == nil {
		t.Fatal("wrong bytes taken")
	}
	if nodes[1].blobs.Has(h) {
		t.Error("the asked hash is held after wrong bytes")
	}
}

// Files missing at the start (no peer in reach yet) are fetched on the next try, without waiting for the interval.
func TestKeepTriesAgainWhileFilesAreMissing(t *testing.T) {
	nodes := cluster(t)
	RetryAfter = 100 * time.Millisecond
	defer func() { RetryAfter = 30 * time.Second }()
	missing := sha256.Sum256([]byte("later"))
	h := hex.EncodeToString(missing[:])
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go nodes[1].peer.Keep(ctx, func() (map[string]bool, error) { return map[string]bool{h: true}, nil }, nil, time.Hour)
	time.Sleep(200 * time.Millisecond)
	// the file turns up on node 1 only now; node 2 takes it without a kick
	put(t, nodes[0].blobs, []byte("later"))
	deadline := time.Now().Add(5 * time.Second)
	for !nodes[1].blobs.Has(h) {
		if time.Now().After(deadline) {
			t.Fatal("node 2 did not try again")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
