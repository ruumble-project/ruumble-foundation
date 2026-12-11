package api

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1/foundationv1connect"
)

// fakeLive is a live state the test changes by hand.
type fakeLive struct {
	mu       sync.Mutex
	snap     *foundationv1.Snapshot
	minority bool
	watchers []chan struct{}
}

func (f *fakeLive) Live() *foundationv1.Snapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return proto.Clone(f.snap).(*foundationv1.Snapshot)
}

func (f *fakeLive) LiveChanges() (<-chan struct{}, func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := make(chan struct{}, 1)
	f.watchers = append(f.watchers, ch)
	return ch, func() {}
}

func (f *fakeLive) Minority() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.minority
}

// change edits the state and signals, or only signals when edit is nil.
func (f *fakeLive) change(edit func(*foundationv1.Snapshot)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if edit != nil {
		edit(f.snap)
	}
	for _, ch := range f.watchers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// serve starts the API on a socket in a temporary directory and returns a client for it over HTTP/2, as the
// service uses it.
func serve(t *testing.T, live Live) foundationv1connect.LiveServiceClient {
	t.Helper()
	return foundationv1connect.NewLiveServiceClient(dial(t, Config{Live: live, Term: func() uint64 { return 7 }, Applied: func() uint64 { return 42 }, Version: "test"}), "http://foundation")
}

// dial starts the API with cfg on a socket in a temporary directory and returns an HTTP/2 client for it.
func dial(t *testing.T, cfg Config) *http.Client {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "foundation.sock")
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	srv := New(cfg)
	go srv.ServeSocket(ctx, sock)
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	hc := &http.Client{Transport: &http.Transport{
		Protocols: protocols,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			for {
				c, err := d.DialContext(ctx, "unix", sock)
				if err == nil || ctx.Err() != nil {
					return c, err
				}
				time.Sleep(10 * time.Millisecond)
			}
		},
	}}
	return hc
}

func TestWatchSendsSnapshotThenChanges(t *testing.T) {
	live := &fakeLive{snap: &foundationv1.Snapshot{Server: &foundationv1.ServerInfo{Name: "Root"}, Channels: []*foundationv1.Channel{{Id: 0, Name: "Root"}}}}
	client := serve(t, live)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := client.Watch(ctx, connect.NewRequest(&foundationv1.WatchRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	next := func() *foundationv1.WatchResponse {
		t.Helper()
		if !stream.Receive() {
			t.Fatalf("stream ended: %v", stream.Err())
		}
		return stream.Msg()
	}
	first := next()
	if s := first.GetSnapshot(); s == nil || s.Server.Name != "Root" || s.Server.Version != "test" || len(s.Channels) != 1 {
		t.Fatalf("first answer %v", first)
	}
	if p := first.Position; p.Term != 7 || p.AppliedIndex != 42 || p.Minority {
		t.Errorf("position %v", p)
	}
	// A signal without a change sends nothing; the next real change is the next answer.
	live.change(nil)
	time.Sleep(100 * time.Millisecond)
	live.change(func(s *foundationv1.Snapshot) {
		s.Users = append(s.Users, &foundationv1.User{Session: 1, Name: "bob"})
	})
	if s := next().GetSnapshot(); len(s.Users) != 1 || s.Users[0].Name != "bob" {
		t.Errorf("after bob joined %v", s)
	}
	// Losing the majority is news even when nothing else changed.
	live.mu.Lock()
	live.minority = true
	live.mu.Unlock()
	live.change(nil)
	if p := next().Position; !p.Minority {
		t.Errorf("position after losing the majority %v", p)
	}
}

func TestWatchForOnePersonNotServedYet(t *testing.T) {
	live := &fakeLive{snap: &foundationv1.Snapshot{Server: &foundationv1.ServerInfo{}}}
	client := serve(t, live)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := client.Watch(ctx, connect.NewRequest(&foundationv1.WatchRequest{Actor: &foundationv1.Actor{CertHash: "ab"}}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if stream.Receive() {
		t.Fatal("got an answer")
	}
	if connect.CodeOf(stream.Err()) != connect.CodeUnimplemented {
		t.Errorf("error %v", stream.Err())
	}
}
