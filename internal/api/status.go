package api

import (
	"context"
	"encoding/hex"
	"errors"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/consensus"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// State is the replicated state the API's commands go to and its reads come from.
type State interface {
	// Propose applies cmd through Raft (or the store directly on a node alone) and returns once it is applied here.
	Propose(ctx context.Context, cmd *storev1.Command) (*storev1.Result, error)
	StatusOf(certHash string) (store.StatusEntry, error)
	Equipment() (map[uint32]store.Equipment, error)
	Tasks() ([]*foundationv1.TaskRequest, error)
	Keys() ([]store.Key, error)
	Texture(userID uint32) ([]byte, error)
}

// Sessions is what the API asks the voice server about connected people, for commands that need a permission.
type Sessions interface {
	// SessionWrite: session is the person's, connected to some node, with Write on channel.
	SessionWrite(certHash string, session, channel uint32) bool
	// SessionEnter: session is the person's, connected to some node, and may enter channel.
	SessionEnter(certHash string, session, channel uint32) bool
	// SessionAt: where the person's session is and their name there.
	SessionAt(certHash string, session uint32) (channel uint32, name string, ok bool)
	// Connected: the name of someone with this certificate connected to any node.
	Connected(certHash string) (string, bool)
	Channels() map[uint32]store.Channel
}

// actorHash is the actor's certificate hash, which every person-bound request needs: 40 hex digits.
func actorHash(a *foundationv1.Actor) (string, error) {
	h := a.GetCertHash()
	if b, err := hex.DecodeString(h); err != nil || len(b) != 20 {
		return "", connect.NewError(connect.CodeInvalidArgument, errors.New("the actor needs a certificate hash of 40 hex digits"))
	}
	return h, nil
}

// propose sends a command for the actor and turns what went wrong into the API's errors: unavailable outside the
// majority or without a leader, invalid_argument for a command the store refused.
func (s *Server) propose(ctx context.Context, a *foundationv1.Actor, cmd *storev1.Command) error {
	if s.cfg.State == nil {
		return connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	if s.cfg.Live.Minority() {
		return connect.NewError(connect.CodeUnavailable, errors.New("this node is outside the majority and takes no changes"))
	}
	cmd.Actor = &storev1.Actor{CertHash: a.GetCertHash(), Session: a.GetSession()}
	res, err := s.cfg.State.Propose(ctx, cmd)
	switch {
	case errors.Is(err, consensus.ErrUnavailable):
		return connect.NewError(connect.CodeUnavailable, err)
	case err != nil:
		return err
	case res.GetError() != "":
		return connect.NewError(connect.CodeInvalidArgument, errors.New(res.GetError()))
	}
	return nil
}

type status struct{ s *Server }

func (st *status) view(hash string) (*foundationv1.StatusView, error) {
	if st.s.cfg.State == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	e, err := st.s.cfg.State.StatusOf(hash)
	if err != nil {
		return nil, err
	}
	v := &foundationv1.StatusView{Recent: e.Recent}
	if e.Current.LiveAt(st.s.now().UnixMilli()) {
		v.Current = &foundationv1.UserStatus{Text: e.Current.Text}
		if e.Current.UntilMs != 0 {
			v.Current.UntilUnixMs = proto.Int64(e.Current.UntilMs)
		}
	}
	return v, nil
}

func (st *status) GetStatus(_ context.Context, req *connect.Request[foundationv1.GetStatusRequest]) (*connect.Response[foundationv1.GetStatusResponse], error) {
	hash, err := actorHash(req.Msg.GetActor())
	if err != nil {
		return nil, err
	}
	v, err := st.view(hash)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.GetStatusResponse{Position: st.s.position(), View: v}), nil
}

func (st *status) SetStatus(ctx context.Context, req *connect.Request[foundationv1.SetStatusRequest]) (*connect.Response[foundationv1.SetStatusResponse], error) {
	hash, err := actorHash(req.Msg.GetActor())
	if err != nil {
		return nil, err
	}
	text := store.NormalizeStatus(req.Msg.GetText())
	if text == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("a status needs a text"))
	}
	if err := st.s.propose(ctx, req.Msg.GetActor(), &storev1.Command{Command: &storev1.Command_SetStatus{SetStatus: &storev1.SetStatus{Text: text, Minutes: req.Msg.Minutes}}}); err != nil {
		return nil, err
	}
	v, err := st.view(hash)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.SetStatusResponse{Position: st.s.position(), View: v}), nil
}

func (st *status) ClearStatus(ctx context.Context, req *connect.Request[foundationv1.ClearStatusRequest]) (*connect.Response[foundationv1.ClearStatusResponse], error) {
	hash, err := actorHash(req.Msg.GetActor())
	if err != nil {
		return nil, err
	}
	if err := st.s.propose(ctx, req.Msg.GetActor(), &storev1.Command{Command: &storev1.Command_ClearStatus{ClearStatus: &storev1.ClearStatus{}}}); err != nil {
		return nil, err
	}
	v, err := st.view(hash)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ClearStatusResponse{Position: st.s.position(), View: v}), nil
}
