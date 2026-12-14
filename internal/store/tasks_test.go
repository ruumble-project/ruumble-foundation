package store

import (
	"fmt"
	"testing"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

func person(h string) *foundationv1.Person { return &foundationv1.Person{CertHash: h, Name: h} }

func ask(id string, channel uint32, at int64) *storev1.Command {
	return &storev1.Command{ProposedAtUnixMs: at, Command: &storev1.Command_TaskAsk{TaskAsk: &storev1.TaskAsk{Request: &foundationv1.TaskRequest{
		Id: id, ChannelId: channel, Text: "Printer jammed", Asker: person("anna")}}}}
}

func act(id string, a foundationv1.TaskAction, by string, at int64) *storev1.Command {
	return &storev1.Command{ProposedAtUnixMs: at, Command: &storev1.Command_TaskAct{TaskAct: &storev1.TaskAct{RequestId: id, Action: a, Actor: person(by)}}}
}

func TestTasks(t *testing.T) {
	s := building(t) // floor 1 > room 2
	var events []*foundationv1.TaskEvent
	s.Watch(func(c Change) { events = append(events, c.TaskEvents...) })
	i := uint64(10)
	do := func(c *storev1.Command) *storev1.Result { i++; return mustApply(t, s, i, c) }

	if r := do(ask("r1", 2, 1000)); r.Code != "not-found" {
		t.Fatalf("ask without a task board: %+v", r)
	}
	do(setEq(2, Equipment{Binders: true, Taskboard: true, WaveMinutes: 30, ClearDays: 3}))
	r := do(ask("r1", 2, 1000))
	if r.Error != "" || r.TaskRequest.State != foundationv1.TaskState_TASK_STATE_OPEN || r.TaskRequest.CreatedAtUnixMs != 1000 {
		t.Fatalf("ask: %+v", r)
	}
	if r := do(act("r1", foundationv1.TaskAction_TASK_ACTION_TAKE, "anna", 2000)); r.Code != "forbidden" {
		t.Errorf("the asker takes her own: %+v", r)
	}
	if r := do(act("nope", foundationv1.TaskAction_TASK_ACTION_TAKE, "ben", 2000)); r.Code != "not-found" {
		t.Errorf("no such request: %+v", r)
	}
	do(act("r1", foundationv1.TaskAction_TASK_ACTION_PLUS, "cleo", 2000))
	do(act("r1", foundationv1.TaskAction_TASK_ACTION_UNPLUS, "cleo", 2100)) // quiet
	do(act("r1", foundationv1.TaskAction_TASK_ACTION_TAKE, "ben", 3000))
	if r := do(&storev1.Command{Command: &storev1.Command_TaskMarkReminded{TaskMarkReminded: &storev1.TaskMarkReminded{RequestId: "r1"}}}); r.Error != "" || !r.TaskRequest.Reminded {
		t.Errorf("remind: %+v", r)
	}
	if r := do(&storev1.Command{Command: &storev1.Command_TaskMarkReminded{TaskMarkReminded: &storev1.TaskMarkReminded{RequestId: "r1"}}}); r.Code != "invalid" {
		t.Errorf("remind twice: %+v", r)
	}
	do(act("r1", foundationv1.TaskAction_TASK_ACTION_DONE, "ben", 4000))
	thank := func(by string, motif foundationv1.ThanksMotif) *storev1.Result {
		return do(&storev1.Command{ProposedAtUnixMs: 5000, Command: &storev1.Command_TaskThank{TaskThank: &storev1.TaskThank{RequestId: "r1", Actor: person(by), Motif: motif, Text: "Danke!"}}})
	}
	if r := thank("ben", foundationv1.ThanksMotif_THANKS_MOTIF_CAKE); r.Code != "forbidden" {
		t.Errorf("the helper thanks: %+v", r)
	}
	if r := thank("anna", foundationv1.ThanksMotif_THANKS_MOTIF_CAKE); r.Error != "" || r.TaskRequest.Thanks.AtUnixMs != 5000 {
		t.Errorf("thanks: %+v", r)
	}
	var kinds []string
	for _, e := range events {
		kinds = append(kinds, fmt.Sprintf("%s/%s", e.Kind, e.By.GetCertHash()))
	}
	want := "[TASK_EVENT_KIND_ASKED/anna TASK_EVENT_KIND_PLUS/cleo TASK_EVENT_KIND_TAKEN/ben TASK_EVENT_KIND_DONE/ben TASK_EVENT_KIND_THANKS/anna]"
	if fmt.Sprint(kinds) != want {
		t.Errorf("events %v", kinds)
	}
	if e := events[len(events)-1]; e.Thanks.GetMotif() != foundationv1.ThanksMotif_THANKS_MOTIF_CAKE || e.Helper.GetCertHash() != "ben" || e.Affected != 1 {
		t.Errorf("thanks event %v", e)
	}

	// Done on 4000; the room clears after 3 days.
	if r := do(&storev1.Command{ProposedAtUnixMs: 4000 + 3*dayMs - 1, Command: &storev1.Command_TaskPrune{TaskPrune: &storev1.TaskPrune{}}}); r.Removed != 0 {
		t.Errorf("pruned early: %+v", r)
	}
	do(ask("r2", 2, 6000))
	if r := do(&storev1.Command{ProposedAtUnixMs: 4000 + 3*dayMs, Command: &storev1.Command_TaskPrune{TaskPrune: &storev1.TaskPrune{}}}); r.Removed != 1 {
		t.Errorf("prune: %+v", r)
	}
	if all, _ := s.Tasks(); len(all) != 1 || all[0].Id != "r2" {
		t.Errorf("after prune %v", all)
	}
	// At most 50 open on a board.
	for n := 0; n < 49; n++ {
		do(ask(fmt.Sprintf("x%d", n), 2, 7000))
	}
	if r := do(ask("over", 2, 8000)); r.Code != "invalid" {
		t.Errorf("51st open request: %+v", r)
	}
	if r := do(&storev1.Command{Command: &storev1.Command_TaskClear{TaskClear: &storev1.TaskClear{ChannelId: 2}}}); r.Removed != 50 {
		t.Errorf("clear: %+v", r)
	}
	// A removed room takes its requests along.
	do(ask("r3", 2, 9000))
	do(remove(2))
	if all, _ := s.Tasks(); len(all) != 0 {
		t.Errorf("requests of a removed room %v", all)
	}
}

func TestTaskImport(t *testing.T) {
	s := building(t)
	imp := &storev1.Command{Command: &storev1.Command_TaskImport{TaskImport: &storev1.TaskImport{Requests: []*foundationv1.TaskRequest{
		{Id: "a", ChannelId: 2, Text: "x", Asker: person("anna"), State: foundationv1.TaskState_TASK_STATE_HELPING, Helper: person("ben")},
		{Id: "b", ChannelId: 77, Text: "gone", Asker: person("anna"), State: foundationv1.TaskState_TASK_STATE_OPEN},
	}}}}
	if r := mustApply(t, s, 10, imp); r.Error != "" || r.Imported != 1 {
		t.Fatalf("import %+v", r)
	}
	if r := mustApply(t, s, 11, imp); r.Error == "" {
		t.Error("second import applied")
	}
}
