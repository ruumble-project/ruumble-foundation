package api

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"regexp"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/consensus"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
	"github.com/ruumble-project/ruumble-foundation/internal/taskboard"
)

// The task board (server ADR-0033): the node checks who acts against the live state (in the room, Enter, Write),
// stamps the request, and the store applies the rules (internal/taskboard).

type tasks struct{ s *Server }

var clock = regexp.MustCompile(`^([01]\d|2[0-3]):[0-5]\d$`)

func newID() string {
	b := make([]byte, 16)
	rand.Read(b)
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// run applies cmd and turns refusals into the API's codes (taskboard.proto).
func (t *tasks) run(ctx context.Context, cmd *storev1.Command) (*storev1.Result, error) {
	cfg := t.s.cfg
	if cfg.State == nil || cfg.Sessions == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	if cfg.Live.Minority() {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("this node is outside the majority and takes no changes"))
	}
	res, err := cfg.State.Propose(ctx, cmd)
	switch {
	case errors.Is(err, consensus.ErrUnavailable):
		return nil, connect.NewError(connect.CodeUnavailable, err)
	case err != nil:
		return nil, err
	case res.GetError() == "":
		return res, nil
	}
	code := connect.CodeInvalidArgument
	switch taskboard.Refusal(res.GetCode()) {
	case taskboard.NotFound:
		code = connect.CodeNotFound
	case taskboard.Forbidden:
		code = connect.CodePermissionDenied
	case taskboard.Invalid:
		code = connect.CodeFailedPrecondition
	}
	return nil, connect.NewError(code, errors.New(res.GetError()))
}

// actor is the acting person with their name, when their session may enter the request's channel and the channel
// has the task board switched on.
func (t *tasks) actor(a *foundationv1.Actor, channel uint32) (*foundationv1.Person, error) {
	hash, err := actorHash(a)
	if err != nil {
		return nil, err
	}
	if t.s.cfg.Sessions == nil || t.s.cfg.State == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	eq, err := t.s.cfg.State.Equipment()
	if err != nil {
		return nil, err
	}
	if !eq[channel].Taskboard {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("no task board in that channel"))
	}
	_, name, ok := t.s.cfg.Sessions.SessionAt(hash, a.GetSession())
	if !ok || !t.s.cfg.Sessions.SessionEnter(hash, a.GetSession(), channel) {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("the actor needs to be connected and may enter the channel"))
	}
	return &foundationv1.Person{CertHash: hash, Name: name}, nil
}

// channelOf is the channel of a stored request.
func (t *tasks) channelOf(id string) (uint32, error) {
	if t.s.cfg.State == nil {
		return 0, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	all, err := t.s.cfg.State.Tasks()
	if err != nil {
		return 0, err
	}
	for _, r := range all {
		if r.Id == id {
			return r.ChannelId, nil
		}
	}
	return 0, connect.NewError(connect.CodeNotFound, errors.New("no such request"))
}

func (t *tasks) Ask(ctx context.Context, req *connect.Request[foundationv1.AskRequest]) (*connect.Response[foundationv1.AskResponse], error) {
	m := req.Msg
	asker, err := t.actor(m.GetActor(), m.GetChannelId())
	if err != nil {
		return nil, err
	}
	if at, _, _ := t.s.cfg.Sessions.SessionAt(asker.CertHash, m.GetActor().GetSession()); at != m.GetChannelId() {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("only someone in the room asks"))
	}
	text := taskboard.OneLine(m.GetText(), taskboard.TextChars)
	if text == "" || (m.GetUntil() != "" && !clock.MatchString(m.GetUntil())) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("a request needs a text, and until is HH:MM"))
	}
	r := &foundationv1.TaskRequest{Id: newID(), ChannelId: m.GetChannelId(), Text: text, Until: m.GetUntil(), Talk: m.GetTalk(), Look: m.GetLook(), Asker: asker}
	if h := m.GetTargetCertHash(); h != "" {
		name, ok := t.s.cfg.Sessions.Connected(h)
		if h == asker.CertHash || !ok {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("the person asked is someone else who is connected"))
		}
		r.Target = &foundationv1.Person{CertHash: h, Name: name}
	}
	res, err := t.run(ctx, &storev1.Command{Actor: &storev1.Actor{CertHash: asker.CertHash, Session: m.GetActor().GetSession()},
		Command: &storev1.Command_TaskAsk{TaskAsk: &storev1.TaskAsk{Request: r}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.AskResponse{Position: t.s.position(), Request: res.TaskRequest}), nil
}

func (t *tasks) Act(ctx context.Context, req *connect.Request[foundationv1.ActRequest]) (*connect.Response[foundationv1.ActResponse], error) {
	m := req.Msg
	ch, err := t.channelOf(m.GetRequestId())
	if err != nil {
		return nil, err
	}
	who, err := t.actor(m.GetActor(), ch)
	if err != nil {
		return nil, err
	}
	res, err := t.run(ctx, &storev1.Command{Actor: &storev1.Actor{CertHash: who.CertHash, Session: m.GetActor().GetSession()},
		Command: &storev1.Command_TaskAct{TaskAct: &storev1.TaskAct{RequestId: m.GetRequestId(), Action: m.GetAction(), Actor: who}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ActResponse{Position: t.s.position(), Request: res.TaskRequest}), nil
}

func (t *tasks) Thank(ctx context.Context, req *connect.Request[foundationv1.ThankRequest]) (*connect.Response[foundationv1.ThankResponse], error) {
	m := req.Msg
	ch, err := t.channelOf(m.GetRequestId())
	if err != nil {
		return nil, err
	}
	who, err := t.actor(m.GetActor(), ch)
	if err != nil {
		return nil, err
	}
	res, err := t.run(ctx, &storev1.Command{Actor: &storev1.Actor{CertHash: who.CertHash, Session: m.GetActor().GetSession()},
		Command: &storev1.Command_TaskThank{TaskThank: &storev1.TaskThank{RequestId: m.GetRequestId(), Actor: who, Motif: m.GetMotif(),
			Text: taskboard.OneLine(m.GetText(), taskboard.ThanksChars)}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ThankResponse{Position: t.s.position(), Request: res.TaskRequest}), nil
}

func (t *tasks) ClearRequests(ctx context.Context, req *connect.Request[foundationv1.ClearRequestsRequest]) (*connect.Response[foundationv1.ClearRequestsResponse], error) {
	m := req.Msg
	hash, err := actorHash(m.GetActor())
	if err != nil {
		return nil, err
	}
	if t.s.cfg.Sessions == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node has no voice server to ask"))
	}
	if !store.RoomOrFloor(t.s.cfg.Sessions.Channels(), m.GetChannelId()) {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("the channel is neither a room nor a floor"))
	}
	if !t.s.cfg.Sessions.SessionWrite(hash, m.GetActor().GetSession(), m.GetChannelId()) {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("the actor needs to be connected and have Write on the channel"))
	}
	res, err := t.run(ctx, &storev1.Command{Actor: &storev1.Actor{CertHash: hash, Session: m.GetActor().GetSession()},
		Command: &storev1.Command_TaskClear{TaskClear: &storev1.TaskClear{ChannelId: m.GetChannelId()}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ClearRequestsResponse{Position: t.s.position(), Removed: res.Removed}), nil
}

func (t *tasks) MarkReminded(ctx context.Context, req *connect.Request[foundationv1.MarkRemindedRequest]) (*connect.Response[foundationv1.MarkRemindedResponse], error) {
	if _, err := t.run(ctx, &storev1.Command{Command: &storev1.Command_TaskMarkReminded{TaskMarkReminded: &storev1.TaskMarkReminded{RequestId: req.Msg.GetRequestId()}}}); err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.MarkRemindedResponse{Position: t.s.position()}), nil
}

func (t *tasks) ImportRequests(ctx context.Context, req *connect.Request[foundationv1.ImportRequestsRequest]) (*connect.Response[foundationv1.ImportRequestsResponse], error) {
	res, err := t.run(ctx, &storev1.Command{Command: &storev1.Command_TaskImport{TaskImport: &storev1.TaskImport{Requests: req.Msg.GetRequests()}}})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&foundationv1.ImportRequestsResponse{Position: t.s.position(), Imported: res.Imported}), nil
}
