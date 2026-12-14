package api

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1/foundationv1connect"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/consensus"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// fakeSessions: who is connected where (session → person), and what they may.
type fakeSessions struct {
	st     *store.Store
	people map[uint32]fakeSession
}

type fakeSession struct {
	hash, name string
	channel    uint32
	write      map[uint32]bool
	noEnter    map[uint32]bool
}

func (f *fakeSessions) of(hash string, session uint32) (fakeSession, bool) {
	p, ok := f.people[session]
	return p, ok && p.hash == hash
}

func (f *fakeSessions) SessionWrite(hash string, session, channel uint32) bool {
	p, ok := f.of(hash, session)
	return ok && p.write[channel]
}

func (f *fakeSessions) SessionEnter(hash string, session, channel uint32) bool {
	p, ok := f.of(hash, session)
	return ok && !p.noEnter[channel]
}

func (f *fakeSessions) SessionAt(hash string, session uint32) (uint32, string, bool) {
	p, ok := f.of(hash, session)
	return p.channel, p.name, ok
}

func (f *fakeSessions) Connected(hash string) (string, bool) {
	for _, p := range f.people {
		if p.hash == hash {
			return p.name, true
		}
	}
	return "", false
}

func (f *fakeSessions) Channels() map[uint32]store.Channel {
	chs, _ := f.st.Channels()
	out := map[uint32]store.Channel{}
	for _, c := range chs {
		out[c.ID] = c
	}
	return out
}

func equipmentClient(t *testing.T) (foundationv1connect.EquipmentServiceClient, *fakeSessions) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	local := &consensus.Local{Store: st}
	for _, c := range []*storev1.CreateChannel{{ParentId: 0, Name: "Floor"}, {ParentId: 1, Name: "Room"}} {
		if _, err := local.Propose(context.Background(), &storev1.Command{Command: &storev1.Command_CreateChannel{CreateChannel: c}}); err != nil {
			t.Fatal(err)
		}
	}
	sessions := &fakeSessions{st: st, people: map[uint32]fakeSession{7: {hash: anna.CertHash, name: "anna", channel: 2, write: map[uint32]bool{2: true}}}}
	hc := dial(t, Config{Live: &fakeLive{snap: &foundationv1.Snapshot{}}, State: local, Sessions: sessions})
	return foundationv1connect.NewEquipmentServiceClient(hc, "http://foundation"), sessions
}

func codeOf(err error) connect.Code {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return ce.Code()
	}
	return 0
}

func TestEquipmentService(t *testing.T) {
	c, _ := equipmentClient(t)
	ctx := context.Background()
	board := &foundationv1.Equipment{Binders: true, Taskboard: true, WaveMinutes: 60, ClearDays: 3}
	actor := &foundationv1.Actor{CertHash: anna.CertHash, Session: 7}

	set := func(ch uint32, a *foundationv1.Actor, e *foundationv1.Equipment) (*connect.Response[foundationv1.SetEquipmentResponse], error) {
		return c.SetEquipment(ctx, connect.NewRequest(&foundationv1.SetEquipmentRequest{Actor: a, ChannelId: ch, Equipment: e}))
	}
	if _, err := set(1, actor, board); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("floor without Write: %v", err)
	}
	if _, err := set(2, &foundationv1.Actor{CertHash: strings.Repeat("b", 40), Session: 7}, board); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("someone else's session: %v", err)
	}
	if _, err := set(0, actor, board); codeOf(err) != connect.CodeNotFound {
		t.Errorf("root: %v", err)
	}
	if _, err := set(2, actor, &foundationv1.Equipment{WaveMinutes: 45, ClearDays: 7}); codeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("45 minutes: %v", err)
	}
	r, err := set(2, actor, board)
	if err != nil || !r.Msg.Equipment.Taskboard || r.Msg.Equipment.WaveMinutes != 60 {
		t.Fatalf("set: %v %v", r, err)
	}
	l, _ := c.ListEquipment(ctx, connect.NewRequest(&foundationv1.ListEquipmentRequest{}))
	if len(l.Msg.Channels) != 1 || l.Msg.Channels[0].ChannelId != 2 {
		t.Errorf("list %v", l.Msg)
	}
	// An import goes only into a store without equipment.
	if _, err := c.ImportEquipment(ctx, connect.NewRequest(&foundationv1.ImportEquipmentRequest{})); codeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("import over equipment: %v", err)
	}
}

func TestImportEquipmentOnce(t *testing.T) {
	c, _ := equipmentClient(t)
	ctx := context.Background()
	req := &foundationv1.ImportEquipmentRequest{Channels: []*foundationv1.ChannelEquipment{
		{ChannelId: 2, Equipment: &foundationv1.Equipment{Taskboard: true, WaveMinutes: 15, ClearDays: 1}},
		{ChannelId: 99, Equipment: &foundationv1.Equipment{Taskboard: true, WaveMinutes: 15, ClearDays: 1}},
	}}
	r, err := c.ImportEquipment(ctx, connect.NewRequest(req))
	if err != nil || r.Msg.Imported != 1 {
		t.Fatalf("import %v %v", r, err)
	}
	if _, err := c.ImportEquipment(ctx, connect.NewRequest(req)); codeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("second import: %v", err)
	}
}
