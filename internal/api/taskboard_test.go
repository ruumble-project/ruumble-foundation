package api

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1/foundationv1connect"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/consensus"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

var (
	annaIn = &foundationv1.Actor{CertHash: strings.Repeat("a", 40), Session: 7}
	ben    = &foundationv1.Actor{CertHash: strings.Repeat("b", 40), Session: 8}
	cleo   = &foundationv1.Actor{CertHash: strings.Repeat("c", 40), Session: 9}
)

// A floor (1) with a room (2) whose task board is on: anna (7) is in the room with Write, ben (8) on the floor,
// cleo (9) may not enter the room.
func taskClient(t *testing.T) foundationv1connect.TaskBoardServiceClient {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	local := &consensus.Local{Store: st}
	ctx := context.Background()
	for _, c := range []*storev1.Command{
		{Command: &storev1.Command_CreateChannel{CreateChannel: &storev1.CreateChannel{ParentId: 0, Name: "Floor"}}},
		{Command: &storev1.Command_CreateChannel{CreateChannel: &storev1.CreateChannel{ParentId: 1, Name: "Room"}}},
		{Command: &storev1.Command_SetEquipment{SetEquipment: &storev1.SetEquipment{ChannelId: 2, Equipment: &storev1.Equipment{Binders: true, Taskboard: true, WaveMinutes: 30, ClearDays: 7}}}},
	} {
		if r, err := local.Propose(ctx, c); err != nil || r.Error != "" {
			t.Fatal(r, err)
		}
	}
	sessions := &fakeSessions{st: st, people: map[uint32]fakeSession{
		7: {hash: anna.CertHash, name: "Anna", channel: 2, write: map[uint32]bool{2: true}},
		8: {hash: ben.CertHash, name: "Ben", channel: 1},
		9: {hash: cleo.CertHash, name: "Cleo", channel: 1, noEnter: map[uint32]bool{2: true}},
	}}
	hc := dial(t, Config{Live: &fakeLive{snap: &foundationv1.Snapshot{}}, State: local, Sessions: sessions, Applied: st.Applied})
	return foundationv1connect.NewTaskBoardServiceClient(hc, "http://foundation")
}

func TestTaskBoardService(t *testing.T) {
	c := taskClient(t)
	ctx := context.Background()
	ask := func(a *foundationv1.Actor, ch uint32, text, target string) (*connect.Response[foundationv1.AskResponse], error) {
		return c.Ask(ctx, connect.NewRequest(&foundationv1.AskRequest{Actor: a, ChannelId: ch, Text: text, Until: "14:00", TargetCertHash: target}))
	}
	if _, err := ask(ben, 2, "x", ""); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("ben asks from outside the room: %v", err)
	}
	if _, err := ask(annaIn, 1, "x", ""); codeOf(err) != connect.CodeNotFound {
		t.Errorf("no task board on the floor: %v", err)
	}
	if _, err := ask(annaIn, 2, " \n ", ""); codeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("empty text: %v", err)
	}
	if _, err := ask(annaIn, 2, "x", annaIn.CertHash); codeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("asking herself: %v", err)
	}
	r, err := ask(annaIn, 2, "  Printer\n jammed ", ben.CertHash)
	if err != nil {
		t.Fatal(err)
	}
	req := r.Msg.Request
	if req.Text != "Printer jammed" || req.Asker.Name != "Anna" || req.Target.GetName() != "Ben" || req.Until != "14:00" || len(req.Id) != 36 || r.Msg.Position.AppliedIndex == 0 {
		t.Errorf("asked %v", r.Msg)
	}
	act := func(a *foundationv1.Actor, id string, action foundationv1.TaskAction) (*connect.Response[foundationv1.ActResponse], error) {
		return c.Act(ctx, connect.NewRequest(&foundationv1.ActRequest{Actor: a, RequestId: id, Action: action}))
	}
	if _, err := act(cleo, req.Id, foundationv1.TaskAction_TASK_ACTION_TAKE); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("cleo may not enter: %v", err)
	}
	if _, err := act(annaIn, req.Id, foundationv1.TaskAction_TASK_ACTION_TAKE); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("annaIn takes her own: %v", err)
	}
	if _, err := act(ben, "nope", foundationv1.TaskAction_TASK_ACTION_TAKE); codeOf(err) != connect.CodeNotFound {
		t.Errorf("no such request: %v", err)
	}
	if a, err := act(ben, req.Id, foundationv1.TaskAction_TASK_ACTION_TAKE); err != nil || a.Msg.Request.Helper.GetName() != "Ben" {
		t.Fatalf("ben takes it: %v %v", a, err)
	}
	if _, err := act(ben, req.Id, foundationv1.TaskAction_TASK_ACTION_TAKE); codeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("taken twice: %v", err)
	}
	if _, err := c.MarkReminded(ctx, connect.NewRequest(&foundationv1.MarkRemindedRequest{RequestId: req.Id})); err != nil {
		t.Error(err)
	}
	if _, err := c.MarkReminded(ctx, connect.NewRequest(&foundationv1.MarkRemindedRequest{RequestId: req.Id})); codeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("reminded twice: %v", err)
	}
	act(ben, req.Id, foundationv1.TaskAction_TASK_ACTION_DONE)
	th, err := c.Thank(ctx, connect.NewRequest(&foundationv1.ThankRequest{Actor: annaIn, RequestId: req.Id, Motif: foundationv1.ThanksMotif_THANKS_MOTIF_COFFEE, Text: "Danke\nBen"}))
	if err != nil || th.Msg.Request.Thanks.GetText() != "Danke Ben" {
		t.Errorf("thanks: %v %v", th, err)
	}
	if _, err := c.ClearRequests(ctx, connect.NewRequest(&foundationv1.ClearRequestsRequest{Actor: ben, ChannelId: 2})); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("ben clears without Write: %v", err)
	}
	if cl, err := c.ClearRequests(ctx, connect.NewRequest(&foundationv1.ClearRequestsRequest{Actor: annaIn, ChannelId: 2})); err != nil || cl.Msg.Removed != 1 {
		t.Errorf("clear: %v %v", cl, err)
	}
	imp := &foundationv1.ImportRequestsRequest{Requests: []*foundationv1.TaskRequest{{Id: "old", ChannelId: 2, Text: "x", Asker: &foundationv1.Person{CertHash: "a"}, State: foundationv1.TaskState_TASK_STATE_OPEN}}}
	if r, err := c.ImportRequests(ctx, connect.NewRequest(imp)); err != nil || r.Msg.Imported != 1 {
		t.Errorf("import: %v %v", r, err)
	}
	if _, err := c.ImportRequests(ctx, connect.NewRequest(imp)); codeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("import twice: %v", err)
	}
}

// The Watch passes task board events on as they happen.
func TestWatchSendsTaskEvents(t *testing.T) {
	live := &eventLive{fakeLive: fakeLive{snap: &foundationv1.Snapshot{Server: &foundationv1.ServerInfo{}}}, events: make(chan *foundationv1.TaskEvent, 1)}
	client := serve(t, live)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := client.Watch(ctx, connect.NewRequest(&foundationv1.WatchRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Receive() || stream.Msg().GetSnapshot() == nil {
		t.Fatal("no snapshot first")
	}
	live.events <- &foundationv1.TaskEvent{Kind: foundationv1.TaskEventKind_TASK_EVENT_KIND_ASKED, RequestId: "r1"}
	if !stream.Receive() || stream.Msg().GetTaskEvent().GetRequestId() != "r1" {
		t.Fatalf("event %v %v", stream.Msg(), stream.Err())
	}
}

type eventLive struct {
	fakeLive
	events chan *foundationv1.TaskEvent
}

func (e *eventLive) TaskEvents() (<-chan *foundationv1.TaskEvent, func()) { return e.events, func() {} }
