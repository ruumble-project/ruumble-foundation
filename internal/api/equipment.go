package api

import (
	"context"
	"errors"
	"sort"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

type equipment struct{ s *Server }

func toStore(e *foundationv1.Equipment) *storev1.Equipment {
	return &storev1.Equipment{Binders: e.GetBinders(), Taskboard: e.GetTaskboard(), WaveMinutes: e.GetWaveMinutes(), ClearDays: e.GetClearDays()}
}

func fromStore(e store.Equipment) *foundationv1.Equipment {
	return &foundationv1.Equipment{Binders: e.Binders, Taskboard: e.Taskboard, WaveMinutes: e.WaveMinutes, ClearDays: e.ClearDays}
}

func (eq *equipment) all() (map[uint32]store.Equipment, error) {
	if eq.s.cfg.State == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	return eq.s.cfg.State.Equipment()
}

func (eq *equipment) ListEquipment(_ context.Context, _ *connect.Request[foundationv1.ListEquipmentRequest]) (*connect.Response[foundationv1.ListEquipmentResponse], error) {
	all, err := eq.all()
	if err != nil {
		return nil, err
	}
	out := &foundationv1.ListEquipmentResponse{Position: eq.s.position()}
	for id, e := range all {
		out.Channels = append(out.Channels, &foundationv1.ChannelEquipment{ChannelId: id, Equipment: fromStore(e)})
	}
	sort.Slice(out.Channels, func(i, j int) bool { return out.Channels[i].ChannelId < out.Channels[j].ChannelId })
	return connect.NewResponse(out), nil
}

// SetEquipment checks on this node what needs the live state: a room or floor, and the actor's Write permission
// there (ADR-0031); the store checks the values when it applies the command.
func (eq *equipment) SetEquipment(ctx context.Context, req *connect.Request[foundationv1.SetEquipmentRequest]) (*connect.Response[foundationv1.SetEquipmentResponse], error) {
	m := req.Msg
	hash, err := actorHash(m.GetActor())
	if err != nil {
		return nil, err
	}
	if eq.s.cfg.Sessions == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node has no voice server to ask"))
	}
	if !store.RoomOrFloor(eq.s.cfg.Sessions.Channels(), m.GetChannelId()) {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("the channel is neither a room nor a floor"))
	}
	if !eq.s.cfg.Sessions.SessionWrite(hash, m.GetActor().GetSession(), m.GetChannelId()) {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("the actor needs to be connected and have Write on the channel"))
	}
	if m.GetEquipment() == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("no equipment"))
	}
	cmd := &storev1.Command{Command: &storev1.Command_SetEquipment{SetEquipment: &storev1.SetEquipment{ChannelId: m.GetChannelId(), Equipment: toStore(m.GetEquipment())}}}
	if err := eq.s.propose(ctx, m.GetActor(), cmd); err != nil {
		return nil, err
	}
	all, err := eq.all()
	if err != nil {
		return nil, err
	}
	e, ok := all[m.GetChannelId()]
	if !ok {
		e = store.EquipmentDefaults
	}
	return connect.NewResponse(&foundationv1.SetEquipmentResponse{Position: eq.s.position(), Equipment: fromStore(e)}), nil
}

// ImportEquipment takes the service's equipment.json over once (ADR-0038).
func (eq *equipment) ImportEquipment(ctx context.Context, req *connect.Request[foundationv1.ImportEquipmentRequest]) (*connect.Response[foundationv1.ImportEquipmentResponse], error) {
	all, err := eq.all()
	if err != nil {
		return nil, err
	}
	if len(all) > 0 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("equipment is stored already"))
	}
	imp := &storev1.ImportEquipment{}
	for _, c := range req.Msg.GetChannels() {
		imp.Channels = append(imp.Channels, &storev1.ChannelEquipment{ChannelId: c.GetChannelId(), Equipment: toStore(c.GetEquipment())})
	}
	if eq.s.cfg.State == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("this node keeps no state"))
	}
	if eq.s.cfg.Live.Minority() {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("this node is outside the majority and takes no changes"))
	}
	res, err := eq.s.cfg.State.Propose(ctx, &storev1.Command{Command: &storev1.Command_ImportEquipment{ImportEquipment: imp}})
	if err != nil {
		return nil, err
	}
	if res.GetError() != "" {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(res.GetError()))
	}
	return connect.NewResponse(&foundationv1.ImportEquipmentResponse{Position: eq.s.position(), Imported: res.GetImported()}), nil
}
