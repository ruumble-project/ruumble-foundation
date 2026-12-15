package store

import (
	"database/sql"
	"errors"
	"slices"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// Equipment of rooms and floors (server ADR-0033, site office ADR-0038): binders, task board and its timings. Only
// channels that differ from the defaults have a row; a channel's row goes with the channel.

const equipmentSchema = `
CREATE TABLE IF NOT EXISTS equipment (
	channel_id INTEGER PRIMARY KEY,
	binders INTEGER NOT NULL,
	taskboard INTEGER NOT NULL,
	wave_minutes INTEGER NOT NULL,
	clear_days INTEGER NOT NULL
);
`

// Equipment is what a room or floor has besides its people.
type Equipment struct {
	Binders, Taskboard bool
	WaveMinutes        uint32
	ClearDays          uint32
}

// The allowed values and the defaults, as the server's WAVE_MINUTES, CLEAR_DAYS and EQUIPMENT_DEFAULTS.
var (
	WaveMinutes       = []uint32{15, 30, 60, 120, 240}
	ClearDays         = []uint32{1, 3, 7, 14, 30}
	EquipmentDefaults = Equipment{Binders: true, WaveMinutes: 30, ClearDays: 7}
)

func equipmentOf(e *storev1.Equipment) Equipment {
	return Equipment{Binders: e.GetBinders(), Taskboard: e.GetTaskboard(), WaveMinutes: e.GetWaveMinutes(), ClearDays: e.GetClearDays()}
}

func validEquipment(e Equipment) bool {
	return slices.Contains(WaveMinutes, e.WaveMinutes) && slices.Contains(ClearDays, e.ClearDays)
}

// RoomOrFloor says whether a channel can have equipment: a floor (a child of the root) or a room (not temporary,
// below a floor), as the server's isFloor and isBoardRoom.
func RoomOrFloor(chs map[uint32]Channel, id uint32) bool {
	c, ok := chs[id]
	if !ok || id == Root {
		return false
	}
	if c.Parent == Root {
		return true
	}
	p, ok := chs[c.Parent]
	return ok && !c.Temporary && p.ID != Root && p.Parent == Root
}

func roomOrFloor(tx *sql.Tx, id uint32) (bool, error) {
	c, err := channel(tx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	chs := map[uint32]Channel{c.ID: c}
	if c.ID != Root {
		p, err := channel(tx, c.Parent)
		if err != nil {
			return false, err
		}
		chs[p.ID] = p
	}
	return RoomOrFloor(chs, id), nil
}

func putEquipment(tx *sql.Tx, id uint32, e Equipment) error {
	if e == EquipmentDefaults {
		_, err := tx.Exec(`DELETE FROM equipment WHERE channel_id = ?`, id)
		return err
	}
	_, err := tx.Exec(`INSERT INTO equipment (channel_id, binders, taskboard, wave_minutes, clear_days) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (channel_id) DO UPDATE SET binders = excluded.binders, taskboard = excluded.taskboard,
		wave_minutes = excluded.wave_minutes, clear_days = excluded.clear_days`, id, e.Binders, e.Taskboard, e.WaveMinutes, e.ClearDays)
	return err
}

func setEquipment(tx *sql.Tx, c *storev1.SetEquipment) (*storev1.Result, Change, error) {
	ok, err := roomOrFloor(tx, c.ChannelId)
	if err != nil {
		return nil, Change{}, err
	}
	if !ok {
		return nil, Change{}, refuse("channel %d is neither a room nor a floor", c.ChannelId)
	}
	e := equipmentOf(c.Equipment)
	if !validEquipment(e) {
		return nil, Change{}, refuse("waving after %d minutes or clearing after %d days is not offered", e.WaveMinutes, e.ClearDays)
	}
	if err := putEquipment(tx, c.ChannelId, e); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{Equipment: true}, nil
}

func importEquipment(tx *sql.Tx, c *storev1.ImportEquipment) (*storev1.Result, Change, error) {
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM equipment`).Scan(&n); err != nil {
		return nil, Change{}, err
	}
	if n > 0 {
		return nil, Change{}, refuse("equipment is stored already; the import goes into a store without any")
	}
	var imported uint32
	for _, ch := range c.Channels {
		e := equipmentOf(ch.Equipment)
		ok, err := roomOrFloor(tx, ch.ChannelId)
		if err != nil {
			return nil, Change{}, err
		}
		if !ok || !validEquipment(e) || e == EquipmentDefaults {
			continue
		}
		if err := putEquipment(tx, ch.ChannelId, e); err != nil {
			return nil, Change{}, err
		}
		imported++
	}
	return &storev1.Result{Imported: imported}, Change{Equipment: imported > 0}, nil
}

// Equipment is every channel's equipment that differs from the defaults.
func (s *Store) Equipment() (map[uint32]Equipment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT channel_id, binders, taskboard, wave_minutes, clear_days FROM equipment`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[uint32]Equipment{}
	for rows.Next() {
		var id uint32
		var e Equipment
		if err := rows.Scan(&id, &e.Binders, &e.Taskboard, &e.WaveMinutes, &e.ClearDays); err != nil {
			return nil, err
		}
		out[id] = e
	}
	return out, rows.Err()
}

// IsRoom says whether a channel is a room with a board: not temporary, on a floor (the server's isBoardRoom).
func IsRoom(chs map[uint32]Channel, id uint32) bool {
	c, ok := chs[id]
	return ok && c.Parent != Root && RoomOrFloor(chs, id)
}
