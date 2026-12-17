// Package blobpeer moves board files between nodes (ADR-0029, Files; site office ADR-0039, step 2). Files are kept
// per node outside Raft; a node with clients fetches every file posts refer to from a peer that holds it, ahead of
// need, so the files are there when the node that took the upload is gone. Arbiters hold no files and are not asked.
package blobpeer

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"sort"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protodelim"

	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/blob"
	"github.com/ruumble-project/ruumble-foundation/internal/mesh"
)

// MaxFile bounds a file taken from a peer. The file is checked against its hash, and only files posts refer to are
// asked for, so the bound guards against a broken peer, not against the building's own limit (which may have been
// lowered since the file was posted).
const MaxFile = 4 << 30

// Mesh is what blobpeer needs of the interconnect.
type Mesh interface {
	Peers() []mesh.PeerInfo
	OpenStream(ctx context.Context, peer uint32, kind nodev1.StreamKind) (net.Conn, error)
}

// Peer serves this node's files to its peers and fetches the ones it lacks.
type Peer struct {
	mesh  Mesh
	blobs *blob.Store
	log   *slog.Logger
	// Timeout bounds one fetch from one peer; 5 minutes when zero.
	Timeout time.Duration

	mu       sync.Mutex
	inflight map[string]chan struct{}
	// lastMissing is how many files the last round could not get, so a lasting gap is logged once, not every round.
	lastMissing int
}

// New makes a Peer. Register Serve with the mesh for STREAM_KIND_BLOB before the mesh runs.
func New(m Mesh, blobs *blob.Store, log *slog.Logger) *Peer {
	if log == nil {
		log = slog.Default()
	}
	return &Peer{mesh: m, blobs: blobs, log: log, inflight: map[string]chan struct{}{}}
}

// Serve answers one BlobRequest from a peer.
func (p *Peer) Serve(peer uint32, conn net.Conn) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(30 * time.Second))
	var req nodev1.BlobRequest
	if err := (protodelim.UnmarshalOptions{MaxSize: 1024}).UnmarshalFrom(bufio.NewReader(conn), &req); err != nil {
		return
	}
	f, size, err := p.blobs.Open(req.Sha256)
	if err != nil {
		protodelim.MarshalTo(conn, &nodev1.BlobResponse{})
		return
	}
	defer f.Close()
	if _, err := protodelim.MarshalTo(conn, &nodev1.BlobResponse{Found: true, Size: uint64(size)}); err != nil {
		return
	}
	// A large file may take a while; the deadline moves with the bytes.
	buf := make([]byte, 64<<10)
	for {
		n, rerr := f.Read(buf)
		if n > 0 {
			conn.SetDeadline(time.Now().Add(30 * time.Second))
			if _, err := conn.Write(buf[:n]); err != nil {
				return
			}
		}
		if rerr != nil {
			return
		}
	}
}

// ErrNotFound: no peer in reach holds the file.
var ErrNotFound = errors.New("no peer in reach holds the file")

// Fetch takes the file with hash h from a peer, nearest first, unless the node holds it already. Several callers
// asking for the same file share one transfer.
func (p *Peer) Fetch(ctx context.Context, h string) error {
	if !blob.ValidHash(h) {
		return fs.ErrNotExist
	}
	if p.blobs.Has(h) {
		return nil
	}
	p.mu.Lock()
	if ch, ok := p.inflight[h]; ok {
		p.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
		if p.blobs.Has(h) {
			return nil
		}
		return ErrNotFound
	}
	ch := make(chan struct{})
	p.inflight[h] = ch
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.inflight, h)
		p.mu.Unlock()
		close(ch)
	}()

	peers := p.mesh.Peers()
	sort.Slice(peers, func(i, j int) bool { return peers[i].RTT < peers[j].RTT })
	var last error = ErrNotFound
	for _, peer := range peers {
		if peer.Arbiter {
			continue
		}
		err := p.fetchFrom(ctx, peer.Number, h)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			last = err
			p.log.Debug("file from peer", "peer", peer.Name, "hash", h, "err", err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return last
}

func (p *Peer) fetchFrom(ctx context.Context, peer uint32, h string) error {
	timeout := p.Timeout
	if timeout == 0 {
		timeout = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := p.mesh.OpenStream(ctx, peer, nodev1.StreamKind_STREAM_KIND_BLOB)
	if err != nil {
		return err
	}
	defer conn.Close()
	if dl, ok := ctx.Deadline(); ok {
		conn.SetDeadline(dl)
	}
	if _, err := protodelim.MarshalTo(conn, &nodev1.BlobRequest{Sha256: h}); err != nil {
		return err
	}
	r := bufio.NewReader(conn)
	var resp nodev1.BlobResponse
	if err := (protodelim.UnmarshalOptions{MaxSize: 1024}).UnmarshalFrom(r, &resp); err != nil {
		return err
	}
	if !resp.Found {
		return ErrNotFound
	}
	got, err := p.blobs.Put(r, resp.Size, MaxFile)
	if err != nil {
		return err
	}
	if got != h {
		// Put kept what came under its own hash; a file nothing refers to goes with the next sweep.
		return fmt.Errorf("peer %d sent a file with hash %s for %s", peer, got, h)
	}
	return nil
}

// Missing fetches every file in refs the node lacks and returns how many it took and how many it could not.
func (p *Peer) Missing(ctx context.Context, refs map[string]bool) (fetched, failed int) {
	for h := range refs {
		if ctx.Err() != nil {
			return
		}
		if p.blobs.Has(h) {
			continue
		}
		if err := p.Fetch(ctx, h); err != nil {
			failed++
			continue
		}
		fetched++
	}
	return
}

// RetryAfter is how soon Keep tries again while files are missing (no peer in reach yet at the start, say).
var RetryAfter = 30 * time.Second

// Keep fetches what the node lacks whenever kick is signalled and every interval, until ctx ends; while files are
// missing it tries again after RetryAfter. refs lists the files posts refer to.
func (p *Peer) Keep(ctx context.Context, refs func() (map[string]bool, error), kick <-chan struct{}, interval time.Duration) {
	for {
		wait := interval
		r, err := refs()
		if err != nil {
			p.log.Warn("files", "err", err)
		} else {
			fetched, failed := p.Missing(ctx, r)
			if fetched > 0 || failed != p.lastMissing {
				p.log.Info("files from peers", "fetched", fetched, "missing", failed)
				p.lastMissing = failed
			}
			if failed > 0 {
				wait = min(wait, RetryAfter)
			}
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-kick:
		case <-t.C:
		}
		t.Stop()
	}
}
