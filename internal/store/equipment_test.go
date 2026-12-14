package store

import (
	"testing"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

func setEq(id uint32, e Equipment) *storev1.Command {
	return &storev1.Command{Command: &storev1.Command_SetEquipment{SetEquipment: &storev1.SetEquipment{ChannelId: id,
		Equipment: &storev1.Equipment{Binders: e.Binders, Taskboard: e.Taskboard, WaveMinutes: e.WaveMinutes, ClearDays: e.ClearDays}}}}
}

// floor 1 > room 2, temporary 3; room 2 > 4 (too deep)
func building(t *testing.T) *Store {
	t.Helper()
	s := open(t)
	mustApply(t, s, 1, create(0, "Floor"))
	mustApply(t, s, 2, create(1, "Room"))
	mustApply(t, s, 3, &storev1.Command{Command: &storev1.Command_CreateChannel{CreateChannel: &storev1.CreateChannel{ParentId: 1, Name: "Temp", Temporary: true}}})
	mustApply(t, s, 4, create(2, "Deep"))
	return s
}

func TestEquipment(t *testing.T) {
	s := building(t)
	changes := 0
	s.Watch(func(c Change) {
		if c.Equipment {
			changes++
		}
	})
	board := Equipment{Binders: false, Taskboard: true, WaveMinutes: 60, ClearDays: 3}
	for i, c := range []struct {
		id uint32
		e  Equipment
		ok bool
	}{
		{1, board, true},
		{2, board, true},
		{0, board, false},
		{3, board, false},
		{4, board, false},
		{9, board, false},
		{2, Equipment{WaveMinutes: 45, ClearDays: 7}, false},
		{2, Equipment{WaveMinutes: 30, ClearDays: 2}, false},
	} {
		r := mustApply(t, s, uint64(10+i), setEq(c.id, c.e))
		if (r.Error == "") != c.ok {
			t.Errorf("channel %d %+v: %q", c.id, c.e, r.Error)
		}
	}
	all, _ := s.Equipment()
	if len(all) != 2 || all[2] != board {
		t.Fatalf("equipment %+v", all)
	}
	// Back to the defaults: no row.
	mustApply(t, s, 20, setEq(1, EquipmentDefaults))
	// The room goes, its equipment with it.
	mustApply(t, s, 21, remove(2))
	if all, _ := s.Equipment(); len(all) != 0 {
		t.Errorf("after reset and removal %+v", all)
	}
	if changes != 4 {
		t.Errorf("%d changes, want 4", changes)
	}
}

func TestImportEquipment(t *testing.T) {
	s := building(t)
	board := &storev1.Equipment{Taskboard: true, WaveMinutes: 15, ClearDays: 30}
	defaults := &storev1.Equipment{Binders: true, WaveMinutes: 30, ClearDays: 7}
	imp := &storev1.Command{Command: &storev1.Command_ImportEquipment{ImportEquipment: &storev1.ImportEquipment{Channels: []*storev1.ChannelEquipment{
		{ChannelId: 2, Equipment: board},
		{ChannelId: 1, Equipment: defaults},
		{ChannelId: 77, Equipment: board},
		{ChannelId: 4, Equipment: board},
	}}}}
	if r := mustApply(t, s, 10, imp); r.Error != "" || r.Imported != 1 {
		t.Fatalf("import %+v", r)
	}
	if all, _ := s.Equipment(); len(all) != 1 || !all[2].Taskboard || all[2].ClearDays != 30 {
		t.Errorf("imported %+v", all)
	}
	if r := mustApply(t, s, 11, imp); r.Error == "" {
		t.Error("second import applied")
	}
}
