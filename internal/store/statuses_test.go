package store

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

const day = 24 * 60 * 60_000

func statusCmd(hash string, at int64, c any) *storev1.Command {
	cmd := &storev1.Command{ProposedAtUnixMs: at, Actor: &storev1.Actor{CertHash: hash}}
	switch c := c.(type) {
	case *storev1.SetStatus:
		cmd.Command = &storev1.Command_SetStatus{SetStatus: c}
	case *storev1.ClearStatus:
		cmd.Command = &storev1.Command_ClearStatus{ClearStatus: c}
	case *storev1.PruneStatuses:
		cmd.Command = &storev1.Command_PruneStatuses{PruneStatuses: c}
	}
	return cmd
}

func TestStatusesSetClearPrune(t *testing.T) {
	s := open(t)
	var changes int
	s.Watch(func(c Change) {
		if c.Statuses {
			changes++
		}
	})
	a, b, c := "aa", "bb", "cc"
	mustApply(t, s, 1, statusCmd(a, 1000, &storev1.SetStatus{Text: "Lunch", Minutes: proto.Uint32(30)}))
	mustApply(t, s, 2, statusCmd(b, 1000, &storev1.SetStatus{Text: "Away"}))
	mustApply(t, s, 3, statusCmd(c, 1000, &storev1.SetStatus{Text: "Short", Minutes: proto.Uint32(1)}))
	e, err := s.StatusOf(a)
	if err != nil || e.Current != (Status{Text: "Lunch", UntilMs: 1000 + 30*60_000}) || !slices.Equal(e.Recent, []string{"Lunch"}) {
		t.Fatalf("a: %+v %v", e, err)
	}
	if r := mustApply(t, s, 4, statusCmd(a, 2000, &storev1.ClearStatus{})); r.Error != "" {
		t.Fatal(r.Error)
	}
	mustApply(t, s, 5, statusCmd(a, 2000, &storev1.ClearStatus{})) // nothing to clear: no change
	if changes != 4 {
		t.Errorf("%d changes, want 4", changes)
	}
	all, _ := s.Statuses()
	if len(all) != 2 || all[b].UntilMs != 0 || !all[c].LiveAt(1000) || all[c].LiveAt(1000+60_000) {
		t.Errorf("statuses %v", all)
	}
	// After 90 days: a (cleared) and c (expired) are forgotten, b (no expiry) stays.
	if r := mustApply(t, s, 6, statusCmd("", 2000+89*day, &storev1.PruneStatuses{})); r.Removed != 0 {
		t.Errorf("pruned %d after 89 days", r.Removed)
	}
	if r := mustApply(t, s, 7, statusCmd("", 2000+91*day, &storev1.PruneStatuses{})); r.Removed != 2 {
		t.Errorf("pruned %d after 91 days, want 2", r.Removed)
	}
	if e, _ := s.StatusOf(a); e.Current.Text != "" || len(e.Recent) != 0 {
		t.Errorf("a not forgotten: %+v", e)
	}
	if e, _ := s.StatusOf(b); e.Current.Text != "Away" {
		t.Errorf("b forgotten: %+v", e)
	}
}

func TestStatusRefusals(t *testing.T) {
	s := open(t)
	for i, cmd := range []*storev1.Command{
		statusCmd("", 0, &storev1.SetStatus{Text: "x"}),
		statusCmd("aa", 0, &storev1.SetStatus{Text: ""}),
		statusCmd("aa", 0, &storev1.SetStatus{Text: "two\nlines"}),
		statusCmd("aa", 0, &storev1.SetStatus{Text: string(make([]rune, StatusTextChars+1))}),
		statusCmd("aa", 0, &storev1.SetStatus{Text: "x", Minutes: proto.Uint32(0)}),
	} {
		if r := mustApply(t, s, uint64(i+1), cmd); r.Error == "" {
			t.Errorf("command %d applied", i)
		}
	}
}

func TestNormalizeStatus(t *testing.T) {
	for in, want := range map[string]string{
		"  In a\n meeting\t\u0007until 2  ": "In a meeting until 2",
		"\ufeffa\u00a0\u2003b":              "a b",
		"":                                  "",
	} {
		if got := NormalizeStatus(in); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}
