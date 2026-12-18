// Package api is the foundation API the service talks to (ADR-0031): ConnectRPC over a Unix socket on the node.
// So far it serves LiveService.Watch, the service's shared stream of the live state, StatusService, EquipmentService and TaskBoardService (ADR-0038).
package api

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1/foundationv1connect"
	"github.com/ruumble-project/ruumble-foundation/internal/blob"
)

// Live is what the API reads of the voice server.
type Live interface {
	Live() *foundationv1.Snapshot
	LiveChanges() (<-chan struct{}, func())
	Minority() bool
}

// Config is what the API serves from.
type Config struct {
	Live Live
	// State takes the commands and answers the reads of the stored state; nil: only Watch is served.
	State State
	// Sessions answers who is connected with which permissions; needed by commands that check one.
	Sessions Sessions
	// Board is what the board and the building settings read of the stored state; nil: not served.
	Board BoardState
	// Blobs are the node's files; nil: BlobService is not served.
	Blobs *blob.Store
	// FetchBlob takes a file the node lacks from a peer (ADR-0039, step 2); nil on a node alone.
	FetchBlob func(ctx context.Context, hash string) error
	// MaxBlob is the largest file the building takes; 10 MB when nil.
	MaxBlob func() uint64
	// Now is the clock reads compare expiry times with; time.Now when nil.
	Now func() time.Time
	// Term is the Raft term, nil on a node without Raft.
	Term func() uint64
	// Applied is the index of the last log entry applied to the store.
	Applied func() uint64
	// Version is the foundation's version, as the snapshot reports it.
	Version string
	Log     *slog.Logger
	// Coalesce is how long Watch waits after a change for more before it sends; 50 ms when zero.
	Coalesce time.Duration
	// Refresh is how often Watch looks at the state without being told of a change, for what changes on its own
	// (idle minutes); 10 s when zero.
	Refresh time.Duration
}

// Server serves the foundation API.
type Server struct {
	cfg Config
}

// New makes an API server.
func New(cfg Config) *Server {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Coalesce == 0 {
		cfg.Coalesce = 50 * time.Millisecond
	}
	if cfg.Refresh == 0 {
		cfg.Refresh = 10 * time.Second
	}
	return &Server{cfg: cfg}
}

// Handler is the HTTP handler with every service of the API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(foundationv1connect.NewLiveServiceHandler(&live{s}))
	mux.Handle(foundationv1connect.NewStatusServiceHandler(&status{s}))
	mux.Handle(foundationv1connect.NewEquipmentServiceHandler(&equipment{s}))
	mux.Handle(foundationv1connect.NewTaskBoardServiceHandler(&tasks{s}))
	mux.Handle(foundationv1connect.NewBlobServiceHandler(&blobs{s}))
	mux.Handle(foundationv1connect.NewPairingServiceHandler(&pairing{s}))
	bd := &board{s}
	mux.Handle(foundationv1connect.NewBoardServiceHandler(bd))
	mux.Handle(foundationv1connect.NewMaintenanceServiceHandler(&maintenance{bd}))
	return mux
}

// ServeSocket serves the API on a Unix socket at path until ctx ends. A socket left from an earlier run is
// replaced. The socket is made readable and writable for the owner and group only: who may connect is who may act
// for anyone (ADR-0031).
func (s *Server) ServeSocket(ctx context.Context, path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	if err := os.Chmod(path, 0o660); err != nil {
		ln.Close()
		return err
	}
	return s.Serve(ctx, ln)
}

// Serve serves the API on ln until ctx ends, over HTTP/1.1 and HTTP/2 without TLS.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	hs := &http.Server{Handler: s.Handler(), Protocols: protocols, ReadHeaderTimeout: 10 * time.Second}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			hs.Shutdown(sctx)
			hs.Close()
		case <-done:
		}
	}()
	defer close(done)
	err := hs.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) now() time.Time {
	if s.cfg.Now != nil {
		return s.cfg.Now()
	}
	return time.Now()
}

func (s *Server) position() *foundationv1.Position {
	p := &foundationv1.Position{Minority: s.cfg.Live.Minority()}
	if s.cfg.Term != nil {
		p.Term = s.cfg.Term()
	}
	if s.cfg.Applied != nil {
		p.AppliedIndex = s.cfg.Applied()
	}
	return p
}

type live struct{ s *Server }

// Watch sends the live state and a new one after every change that alters it (ADR-0038). Only the service's shared
// stream exists so far: a request naming an actor is refused.
func (l *live) Watch(ctx context.Context, req *connect.Request[foundationv1.WatchRequest], stream *connect.ServerStream[foundationv1.WatchResponse]) error {
	if req.Msg.GetActor() != nil {
		return connect.NewError(connect.CodeUnimplemented, errors.New("Watch for one person is not served yet; watch without an actor"))
	}
	cfg := l.s.cfg
	changes, stop := cfg.Live.LiveChanges()
	defer stop()
	// Task board events go out as they happen, ahead of the snapshot that holds their change.
	var events <-chan *foundationv1.TaskEvent
	if ev, ok := cfg.Live.(interface {
		TaskEvents() (<-chan *foundationv1.TaskEvent, func())
	}); ok {
		var stopEvents func()
		events, stopEvents = ev.TaskEvents()
		defer stopEvents()
	}
	var boardEvents <-chan *foundationv1.BoardEvent
	if ev, ok := cfg.Live.(interface {
		BoardEvents() (<-chan *foundationv1.BoardEvent, func())
	}); ok {
		var stopBoard func()
		boardEvents, stopBoard = ev.BoardEvents()
		defer stopBoard()
	}
	refresh := time.NewTicker(cfg.Refresh)
	defer refresh.Stop()
	var last *foundationv1.Snapshot
	var lastMinority bool
	for {
		snap := cfg.Live.Live()
		snap.Server.Version = cfg.Version
		pos := l.s.position()
		if last == nil || !proto.Equal(snap, last) || pos.Minority != lastMinority {
			if err := stream.Send(&foundationv1.WatchResponse{Position: pos, Event: &foundationv1.WatchResponse_Snapshot{Snapshot: snap}}); err != nil {
				return err
			}
			last, lastMinority = snap, pos.Minority
		}
		select {
		case <-ctx.Done():
			return nil
		case <-refresh.C:
			continue
		case e := <-boardEvents:
			if err := stream.Send(&foundationv1.WatchResponse{Position: l.s.position(), Event: &foundationv1.WatchResponse_BoardEvent{BoardEvent: e}}); err != nil {
				return err
			}
			continue
		case e := <-events:
			if err := stream.Send(&foundationv1.WatchResponse{Position: l.s.position(), Event: &foundationv1.WatchResponse_TaskEvent{TaskEvent: e}}); err != nil {
				return err
			}
			continue
		case <-changes:
		}
		// More changes usually follow at once (a move is several messages): wait for them.
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(cfg.Coalesce):
		}
	}
}

// Relay is not served yet (ADR-0038: direct chat and nudges come later).
// GetTexture serves a registered user's avatar from the local store (ADR-0041).
func (l *live) GetTexture(_ context.Context, req *connect.Request[foundationv1.GetTextureRequest]) (*connect.Response[foundationv1.GetTextureResponse], error) {
	if l.s.cfg.State == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	b, err := l.s.cfg.State.Texture(req.Msg.GetUserId())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.GetTextureResponse{Texture: b}), nil
}

func (l *live) Relay(context.Context, *connect.Request[foundationv1.RelayRequest]) (*connect.Response[foundationv1.RelayResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("Relay is not served yet"))
}
