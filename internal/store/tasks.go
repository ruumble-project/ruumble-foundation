package store

import (
	"database/sql"
	"errors"

	"google.golang.org/protobuf/proto"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/taskboard"
)

// The task board's requests (server ADR-0033, site office ADR-0038), each kept whole as a TaskRequest, in the order
// they were asked.

const tasksSchema = `
CREATE TABLE IF NOT EXISTS tasks (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	id TEXT NOT NULL UNIQUE,
	channel_id INTEGER NOT NULL,
	data BLOB NOT NULL
);
`

const dayMs = 24 * 60 * 60_000

func readTask(tx *sql.Tx, id string) (*foundationv1.TaskRequest, error) {
	var b []byte
	err := tx.QueryRow(`SELECT data FROM tasks WHERE id = ?`, id).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, refuseCode(string(taskboard.NotFound), "no request %q", id)
	}
	if err != nil {
		return nil, err
	}
	var r foundationv1.TaskRequest
	if err := proto.Unmarshal(b, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func writeTask(tx *sql.Tx, r *foundationv1.TaskRequest, insert bool) error {
	b, err := proto.Marshal(r)
	if err != nil {
		return err
	}
	if insert {
		_, err = tx.Exec(`INSERT INTO tasks (id, channel_id, data) VALUES (?, ?, ?)`, r.Id, r.ChannelId, b)
	} else {
		_, err = tx.Exec(`UPDATE tasks SET data = ? WHERE id = ?`, b, r.Id)
	}
	return err
}

func taskBoardOn(tx *sql.Tx, channel uint32) (bool, error) {
	var on bool
	err := tx.QueryRow(`SELECT taskboard FROM equipment WHERE channel_id = ?`, channel).Scan(&on)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return on, err
}

// event is what happened to r, for everyone who may enter its channel.
func event(kind foundationv1.TaskEventKind, r *foundationv1.TaskRequest, by *foundationv1.Person, at int64) *foundationv1.TaskEvent {
	e := &foundationv1.TaskEvent{Kind: kind, ChannelId: r.ChannelId, RequestId: r.Id, By: by, Text: r.Text, Asker: r.Asker,
		Target: r.Target, Helper: r.Helper, Affected: uint32(1 + len(r.Plus)), AtUnixMs: at}
	if kind == foundationv1.TaskEventKind_TASK_EVENT_KIND_THANKS {
		e.Thanks = r.Thanks
	}
	return proto.Clone(e).(*foundationv1.TaskEvent)
}

func taskAsk(tx *sql.Tx, cmd *storev1.Command, c *storev1.TaskAsk) (*storev1.Result, Change, error) {
	r := proto.Clone(c.GetRequest()).(*foundationv1.TaskRequest)
	if r.Id == "" || r.GetAsker().GetCertHash() == "" {
		return nil, Change{}, refuseCode(string(taskboard.Invalid), "a request needs an id and an asker")
	}
	if n := len([]rune(r.Text)); n == 0 || n > taskboard.TextChars {
		return nil, Change{}, refuseCode(string(taskboard.Invalid), "a request has 1 to %d characters", taskboard.TextChars)
	}
	on, err := taskBoardOn(tx, r.ChannelId)
	if err != nil {
		return nil, Change{}, err
	}
	if !on {
		return nil, Change{}, refuseCode(string(taskboard.NotFound), "channel %d has no task board", r.ChannelId)
	}
	var open int
	rows, err := tx.Query(`SELECT data FROM tasks WHERE channel_id = ?`, r.ChannelId)
	if err != nil {
		return nil, Change{}, err
	}
	for rows.Next() {
		var b []byte
		var o foundationv1.TaskRequest
		if rows.Scan(&b) == nil && proto.Unmarshal(b, &o) == nil && o.State != foundationv1.TaskState_TASK_STATE_DONE {
			open++
		}
	}
	rows.Close()
	if open >= taskboard.OpenPerBoard {
		return nil, Change{}, refuseCode(string(taskboard.Invalid), "the board holds %d open requests already", open)
	}
	r.State = foundationv1.TaskState_TASK_STATE_OPEN
	r.CreatedAtUnixMs, r.ChangedAtUnixMs = cmd.ProposedAtUnixMs, cmd.ProposedAtUnixMs
	if err := writeTask(tx, r, true); err != nil {
		return nil, Change{}, err
	}
	ev := event(foundationv1.TaskEventKind_TASK_EVENT_KIND_ASKED, r, r.Asker, cmd.ProposedAtUnixMs)
	return &storev1.Result{TaskRequest: r}, Change{Tasks: true, TaskEvents: []*foundationv1.TaskEvent{ev}}, nil
}

func taskAct(tx *sql.Tx, cmd *storev1.Command, c *storev1.TaskAct) (*storev1.Result, Change, error) {
	r, err := readTask(tx, c.RequestId)
	if err != nil {
		return nil, Change{}, err
	}
	out, kind, refusal := taskboard.Apply(r, c.Action, c.Actor, cmd.ProposedAtUnixMs)
	if refusal != "" {
		return nil, Change{}, refuseCode(string(refusal), "%s", refusal)
	}
	if err := writeTask(tx, out, false); err != nil {
		return nil, Change{}, err
	}
	ch := Change{Tasks: true}
	if kind != foundationv1.TaskEventKind_TASK_EVENT_KIND_UNSPECIFIED {
		ch.TaskEvents = []*foundationv1.TaskEvent{event(kind, out, c.Actor, cmd.ProposedAtUnixMs)}
	}
	return &storev1.Result{TaskRequest: out}, ch, nil
}

func taskThank(tx *sql.Tx, cmd *storev1.Command, c *storev1.TaskThank) (*storev1.Result, Change, error) {
	r, err := readTask(tx, c.RequestId)
	if err != nil {
		return nil, Change{}, err
	}
	if r.GetAsker().GetCertHash() != c.GetActor().GetCertHash() {
		return nil, Change{}, refuseCode(string(taskboard.Forbidden), "only the asker thanks")
	}
	if r.State != foundationv1.TaskState_TASK_STATE_DONE || r.Helper == nil {
		return nil, Change{}, refuseCode(string(taskboard.Invalid), "thanks go to a helper, once it is done")
	}
	if c.Motif == foundationv1.ThanksMotif_THANKS_MOTIF_UNSPECIFIED || len([]rune(c.Text)) > taskboard.ThanksChars {
		return nil, Change{}, refuseCode(string(taskboard.Invalid), "a thank-you card needs a motif and at most %d characters", taskboard.ThanksChars)
	}
	r.Thanks = &foundationv1.Thanks{Motif: c.Motif, Text: c.Text, AtUnixMs: cmd.ProposedAtUnixMs}
	if err := writeTask(tx, r, false); err != nil {
		return nil, Change{}, err
	}
	ev := event(foundationv1.TaskEventKind_TASK_EVENT_KIND_THANKS, r, c.Actor, cmd.ProposedAtUnixMs)
	return &storev1.Result{TaskRequest: r}, Change{Tasks: true, TaskEvents: []*foundationv1.TaskEvent{ev}}, nil
}

func taskClear(tx *sql.Tx, c *storev1.TaskClear) (*storev1.Result, Change, error) {
	res, err := tx.Exec(`DELETE FROM tasks WHERE channel_id = ?`, c.ChannelId)
	if err != nil {
		return nil, Change{}, err
	}
	n, _ := res.RowsAffected()
	return &storev1.Result{Removed: uint32(n)}, Change{Tasks: n > 0}, nil
}

// taskPrune removes done requests whose channel's clear_days (7 without equipment) have passed since they were done.
func taskPrune(tx *sql.Tx, cmd *storev1.Command) (*storev1.Result, Change, error) {
	rows, err := tx.Query(`SELECT t.id, t.data, coalesce(e.clear_days, ?) FROM tasks t LEFT JOIN equipment e ON e.channel_id = t.channel_id`, EquipmentDefaults.ClearDays)
	if err != nil {
		return nil, Change{}, err
	}
	var gone []string
	for rows.Next() {
		var id string
		var b []byte
		var days int64
		var r foundationv1.TaskRequest
		if rows.Scan(&id, &b, &days) != nil || proto.Unmarshal(b, &r) != nil || r.State != foundationv1.TaskState_TASK_STATE_DONE {
			continue
		}
		at := r.DoneAtUnixMs
		if at == 0 {
			at = r.ChangedAtUnixMs
		}
		if cmd.ProposedAtUnixMs-at >= days*dayMs {
			gone = append(gone, id)
		}
	}
	rows.Close()
	for _, id := range gone {
		if _, err := tx.Exec(`DELETE FROM tasks WHERE id = ?`, id); err != nil {
			return nil, Change{}, err
		}
	}
	return &storev1.Result{Removed: uint32(len(gone))}, Change{Tasks: len(gone) > 0}, nil
}

func taskMarkReminded(tx *sql.Tx, c *storev1.TaskMarkReminded) (*storev1.Result, Change, error) {
	r, err := readTask(tx, c.RequestId)
	if err != nil {
		return nil, Change{}, err
	}
	if r.Reminded || r.State != foundationv1.TaskState_TASK_STATE_HELPING {
		return nil, Change{}, refuseCode(string(taskboard.Invalid), "reminded already, or no longer being helped")
	}
	r.Reminded = true
	if err := writeTask(tx, r, false); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{TaskRequest: r}, Change{Tasks: true}, nil
}

func taskImport(tx *sql.Tx, c *storev1.TaskImport) (*storev1.Result, Change, error) {
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM tasks`).Scan(&n); err != nil {
		return nil, Change{}, err
	}
	if n > 0 {
		return nil, Change{}, refuseCode(string(taskboard.Invalid), "requests are stored already; the import goes into a store without any")
	}
	var imported uint32
	for _, r := range c.Requests {
		ok, err := exists(tx, r.ChannelId)
		if err != nil {
			return nil, Change{}, err
		}
		if !ok || r.Id == "" || r.GetAsker().GetCertHash() == "" || r.State == foundationv1.TaskState_TASK_STATE_UNSPECIFIED {
			continue
		}
		if err := writeTask(tx, r, true); err != nil {
			return nil, Change{}, err
		}
		imported++
	}
	return &storev1.Result{Imported: imported}, Change{Tasks: imported > 0}, nil
}

// Tasks are every request, in the order they were asked.
func (s *Store) Tasks() ([]*foundationv1.TaskRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT data FROM tasks ORDER BY seq`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*foundationv1.TaskRequest
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		var r foundationv1.TaskRequest
		if err := proto.Unmarshal(b, &r); err != nil {
			return nil, err
		}
		out = append(out, &r)
	}
	return out, rows.Err()
}
