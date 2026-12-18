// Package store is the state the Raft log is applied to (ADR-0035): one SQLite file per node, changed only by
// applying commands of ruumble.store.v1, each in one transaction together with its log index.
//
// Applying is deterministic: it reads nothing but the command and the store. Entries at or below the stored index
// are skipped, so a node that restarts and replays its log applies nothing twice.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// Root is the id of the root channel, which always exists.
const Root uint32 = 0

const maxName = 128

// keepCommands is how many entries back a repeated command is still recognised; a retry comes within seconds.
const keepCommands = 10000

// Channel is one channel of the tree.
type Channel struct {
	ID          uint32
	Parent      uint32 // meaningless for the root
	Name        string
	Description string
	Position    int32
	Links       []uint32
	Temporary   bool
	MaxUsers    uint32
}

// Change says what applying a command did to the channels, so the node can tell its clients.
type Change struct {
	// Channels created or changed, in their new state.
	Updated []Channel
	// Channels removed, children before their parents.
	Removed []uint32
	// For every removed channel, where its users go: the parent of the removed subtree.
	MoveTo map[uint32]uint32
	// Reset says the whole store was replaced by a snapshot: read the tree anew.
	Reset bool
	// Registered users created or changed, in their new state, and removed (ADR-0036).
	Users        []User
	UsersRemoved []uint32
	// ACL says permissions may have changed: ACLs or groups were set, or a channel was created with its creator's.
	ACL bool
	// Statuses says a status was set or cleared.
	Statuses bool
	// Equipment says a channel's equipment changed (or went with its channel).
	Equipment bool
	// Tasks says task board requests changed; TaskEvents is what happened, for the Watch.
	Tasks      bool
	TaskEvents []*foundationv1.TaskEvent
	// BoardEvents is what happened on boards, for the Watch.
	BoardEvents []*foundationv1.BoardEvent
	// Keys says keys of paired browsers were issued, touched, revoked or imported.
	Keys bool
	// Textures are the registered users whose avatar was set, removed or imported (ADR-0041).
	Textures []uint32
}

// Store is one node's store.
type Store struct {
	path string

	mu      sync.Mutex
	db      *sql.DB
	applied uint64
	waiters map[chan struct{}]uint64
	watch   func(Change)
}

const schema = `
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS channels (
	id INTEGER PRIMARY KEY,
	parent INTEGER NOT NULL,
	name TEXT NOT NULL,
	description TEXT NOT NULL DEFAULT '',
	position INTEGER NOT NULL DEFAULT 0,
	inherit_acls INTEGER NOT NULL DEFAULT 1,
	temporary INTEGER NOT NULL DEFAULT 0,
	max_users INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS links (a INTEGER NOT NULL, b INTEGER NOT NULL, PRIMARY KEY (a, b));
CREATE TABLE IF NOT EXISTS commands (id BLOB PRIMARY KEY, idx INTEGER NOT NULL, result BLOB NOT NULL);
INSERT OR IGNORE INTO meta (key, value) VALUES ('applied_index', 0);
INSERT OR IGNORE INTO channels (id, parent, name) VALUES (0, 0, 'Root');
`

// Open opens or creates the store at path.
func Open(path string) (*Store, error) {
	s := &Store{path: path, waiters: map[chan struct{}]uint64{}}
	if err := s.open(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) open() error {
	db, err := sql.Open("sqlite", "file:"+s.path+"?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema + usersSchema + bansSchema + aclSchema + statusesSchema + equipmentSchema + tasksSchema + boardSchema + keysSchema + texturesSchema); err != nil {
		db.Close()
		return fmt.Errorf("store %s: %w", s.path, err)
	}
	if err := seedACL(db); err != nil {
		db.Close()
		return fmt.Errorf("store %s: %w", s.path, err)
	}
	var applied uint64
	if err := db.QueryRow(`SELECT value FROM meta WHERE key = 'applied_index'`).Scan(&applied); err != nil {
		db.Close()
		return err
	}
	s.db, s.applied = db, applied
	return nil
}

// Close closes the store.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db.Close()
}

// Watch sets the function told about every change; it is called after the transaction, outside the store's lock.
func (s *Store) Watch(f func(Change)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.watch = f
}

// Applied is the index of the last entry applied.
func (s *Store) Applied() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

// WaitApplied returns once the entry at index is applied, or when ctx ends.
func (s *Store) WaitApplied(ctx context.Context, index uint64) error {
	s.mu.Lock()
	if s.applied >= index {
		s.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	s.waiters[ch] = index
	s.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.waiters, ch)
		s.mu.Unlock()
		return ctx.Err()
	}
}

// release wakes the waiters up to the applied index. Called with s.mu held.
func (s *Store) release() {
	for ch, idx := range s.waiters {
		if idx <= s.applied {
			close(ch)
			delete(s.waiters, ch)
		}
	}
}

// errRefused is a command the store does not carry out; the result says why, the log index is still consumed.
type errRefused struct{ msg, code string }

func (e errRefused) Error() string { return e.msg }

func refuse(format string, a ...any) error { return errRefused{msg: fmt.Sprintf(format, a...)} }

// refuseCode is a refusal with a code the API passes on (task board: not-found, forbidden, invalid).
func refuseCode(code, format string, a ...any) error {
	return errRefused{msg: fmt.Sprintf(format, a...), code: code}
}

// Apply applies the entry at index. An entry at or below the stored index is skipped and returns nil. A command the
// store refuses (an unknown parent, a name taken) is recorded as applied and returns its reason in the result; any
// other error means the store could not be written and the node must stop applying.
func (s *Store) Apply(index uint64, cmd *storev1.Command) (*storev1.Result, error) {
	s.mu.Lock()
	if index <= s.applied {
		s.mu.Unlock()
		return nil, nil
	}
	if c, ok := cmd.Command.(*storev1.Command_SeedStore); ok {
		if done, res, err := s.seed(index, cmd, c.SeedStore.Store); done {
			return res, err
		}
		// Not an empty store or not a store file: refused like any other command, below.
	}
	tx, err := s.db.Begin()
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	// A command that arrives twice (a follower asked again after the leader's answer was lost) is applied once; the
	// second copy gets the first one's result.
	var earlier []byte
	switch err = tx.QueryRow(`SELECT result FROM commands WHERE id = ?`, cmd.Id).Scan(&earlier); {
	case err == nil && len(cmd.Id) > 0:
		var res storev1.Result
		proto.Unmarshal(earlier, &res)
		if _, err = tx.Exec(`UPDATE meta SET value = ? WHERE key = 'applied_index'`, index); err == nil {
			err = tx.Commit()
		}
		if err != nil {
			tx.Rollback()
			s.mu.Unlock()
			return nil, err
		}
		s.applied = index
		s.release()
		s.mu.Unlock()
		return &res, nil
	case errors.Is(err, sql.ErrNoRows):
	default:
		tx.Rollback()
		s.mu.Unlock()
		return nil, err
	}
	res, change, err := apply(tx, cmd)
	var refused errRefused
	if errors.As(err, &refused) {
		tx.Rollback()
		if tx, err = s.db.Begin(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		res, change, err = &storev1.Result{Error: refused.msg, Code: refused.code}, Change{}, nil
	}
	if err == nil {
		_, err = tx.Exec(`UPDATE meta SET value = ? WHERE key = 'applied_index'`, index)
	}
	if err == nil && len(cmd.Id) > 0 {
		// Remember the command and its result; forget those older than keepCommands entries.
		b, _ := proto.Marshal(res)
		if _, err = tx.Exec(`INSERT INTO commands (id, idx, result) VALUES (?, ?, ?)`, cmd.Id, index, b); err == nil && index > keepCommands {
			_, err = tx.Exec(`DELETE FROM commands WHERE idx < ?`, index-keepCommands)
		}
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		tx.Rollback()
		s.mu.Unlock()
		return nil, err
	}
	s.applied = index
	watch := s.watch
	s.mu.Unlock()
	// The node hears of the change before anyone waiting for this entry goes on, so a command's caller finds its
	// effect already in place.
	if watch != nil && (len(change.Updated) > 0 || len(change.Removed) > 0 || len(change.Users) > 0 || len(change.UsersRemoved) > 0 || change.ACL || change.Statuses || change.Equipment || change.Tasks || len(change.BoardEvents) > 0 || change.Keys || len(change.Textures) > 0 || change.Reset) {
		watch(change)
	}
	s.mu.Lock()
	s.release()
	s.mu.Unlock()
	return res, nil
}

func apply(tx *sql.Tx, cmd *storev1.Command) (*storev1.Result, Change, error) {
	switch c := cmd.Command.(type) {
	case *storev1.Command_CreateChannel:
		return createChannel(tx, c.CreateChannel)
	case *storev1.Command_UpdateChannel:
		return updateChannel(tx, c.UpdateChannel)
	case *storev1.Command_RemoveChannel:
		return removeChannel(tx, cmd.ProposedAtUnixMs, c.RemoveChannel)
	case *storev1.Command_RegisterUser:
		return registerUser(tx, c.RegisterUser)
	case *storev1.Command_UpdateUser:
		return updateUser(tx, c.UpdateUser)
	case *storev1.Command_UnregisterUser:
		return unregisterUser(tx, c.UnregisterUser)
	case *storev1.Command_SetBans:
		return setBans(tx, c.SetBans)
	case *storev1.Command_AddBan:
		return addBan(tx, c.AddBan)
	case *storev1.Command_SetAcl:
		return setACL(tx, c.SetAcl)
	case *storev1.Command_ImportMurmur:
		return importMurmur(tx, c.ImportMurmur)
	case *storev1.Command_SetStatus:
		return setStatus(tx, cmd, c.SetStatus)
	case *storev1.Command_ClearStatus:
		return clearStatus(tx, cmd)
	case *storev1.Command_PruneStatuses:
		return pruneStatuses(tx, cmd)
	case *storev1.Command_SetEquipment:
		return setEquipment(tx, c.SetEquipment)
	case *storev1.Command_ImportEquipment:
		return importEquipment(tx, c.ImportEquipment)
	case *storev1.Command_TaskAsk:
		return taskAsk(tx, cmd, c.TaskAsk)
	case *storev1.Command_TaskAct:
		return taskAct(tx, cmd, c.TaskAct)
	case *storev1.Command_TaskThank:
		return taskThank(tx, cmd, c.TaskThank)
	case *storev1.Command_TaskClear:
		return taskClear(tx, c.TaskClear)
	case *storev1.Command_TaskPrune:
		return taskPrune(tx, cmd)
	case *storev1.Command_TaskMarkReminded:
		return taskMarkReminded(tx, c.TaskMarkReminded)
	case *storev1.Command_TaskImport:
		return taskImport(tx, c.TaskImport)
	case *storev1.Command_BoardPost:
		return boardPost(tx, cmd, c.BoardPost)
	case *storev1.Command_BoardUpdate:
		return boardUpdate(tx, cmd, c.BoardUpdate)
	case *storev1.Command_BoardDelete:
		return boardDelete(tx, cmd, c.BoardDelete)
	case *storev1.Command_BoardPin:
		return boardPin(tx, cmd, c.BoardPin)
	case *storev1.Command_BoardUnpin:
		return boardUnpin(tx, cmd, c.BoardUnpin)
	case *storev1.Command_BoardReact:
		return boardReact(tx, cmd, c.BoardReact)
	case *storev1.Command_BoardClear:
		return boardClear(tx, cmd, c.BoardClear)
	case *storev1.Command_BoardPrune:
		return boardPrune(tx, cmd, c.BoardPrune)
	case *storev1.Command_BoardMove:
		return boardMove(tx, cmd, c.BoardMove)
	case *storev1.Command_BoardRemoveRooms:
		return boardRemoveRooms(tx, cmd, c.BoardRemoveRooms)
	case *storev1.Command_BoardForgetTickets:
		return boardForgetTickets(tx, cmd, c.BoardForgetTickets)
	case *storev1.Command_SetBuildingSettings:
		return setBuildingSettings(tx, c.SetBuildingSettings)
	case *storev1.Command_BoardCleanup:
		return boardCleanup(tx, cmd)
	case *storev1.Command_BoardImport:
		return boardImport(tx, c.BoardImport)
	case *storev1.Command_KeyIssue:
		return keyIssue(tx, cmd, c.KeyIssue)
	case *storev1.Command_KeyTouch:
		return keyTouch(tx, cmd, c.KeyTouch)
	case *storev1.Command_KeyNotice:
		return keyNotice(tx, cmd, c.KeyNotice)
	case *storev1.Command_KeyRevoke:
		return keyRevoke(tx, c.KeyRevoke)
	case *storev1.Command_KeyImport:
		return keyImport(tx, c.KeyImport)
	case *storev1.Command_SetTexture:
		return setTexture(tx, c.SetTexture)
	case *storev1.Command_ImportTextures:
		return importTextures(tx, c.ImportTextures)
	case *storev1.Command_SeedStore:
		return nil, Change{}, refuse("the seed goes into an empty store only, and only as a store file")
	}
	// A command this version does not know: the node must not skip it (ADR-0035).
	return nil, Change{}, fmt.Errorf("unknown command %T; this node is older than the log", cmd.Command)
}

func exists(tx *sql.Tx, id uint32) (bool, error) {
	var n int
	err := tx.QueryRow(`SELECT count(*) FROM channels WHERE id = ?`, id).Scan(&n)
	return n > 0, err
}

func checkName(tx *sql.Tx, parent uint32, name string, self int64) error {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > maxName {
		return refuse("a channel name needs 1 to %d characters", maxName)
	}
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM channels WHERE parent = ? AND name = ? AND id != ? AND id != 0`, parent, name, self).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		return refuse("there is already a channel %q there", name)
	}
	return nil
}

func createChannel(tx *sql.Tx, c *storev1.CreateChannel) (*storev1.Result, Change, error) {
	ok, err := exists(tx, c.ParentId)
	if err != nil {
		return nil, Change{}, err
	}
	if !ok {
		return nil, Change{}, refuse("no channel %d to create a channel in", c.ParentId)
	}
	if err := checkName(tx, c.ParentId, c.Name, -1); err != nil {
		return nil, Change{}, err
	}
	// The next free number: the same on every node, since it depends on the store only.
	var id uint32
	if err := tx.QueryRow(`SELECT coalesce(max(id), 0) + 1 FROM channels`).Scan(&id); err != nil {
		return nil, Change{}, err
	}
	if c.Temporary {
		var temp bool
		if err := tx.QueryRow(`SELECT temporary FROM channels WHERE id = ?`, c.ParentId).Scan(&temp); err != nil {
			return nil, Change{}, err
		}
		if temp {
			return nil, Change{}, refuse("a temporary channel cannot have channels below it")
		}
	}
	if _, err := tx.Exec(`INSERT INTO channels (id, parent, name, description, position, temporary, max_users) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		id, c.ParentId, strings.TrimSpace(c.Name), c.Description, c.Position, c.Temporary, c.MaxUsers); err != nil {
		return nil, Change{}, err
	}
	if err := creatorACL(tx, id, c); err != nil {
		return nil, Change{}, err
	}
	ch, err := channel(tx, id)
	if err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{ChannelId: id}, Change{Updated: []Channel{ch}, ACL: true}, nil
}

func updateChannel(tx *sql.Tx, c *storev1.UpdateChannel) (*storev1.Result, Change, error) {
	ch, err := channel(tx, c.ChannelId)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, Change{}, refuse("no channel %d", c.ChannelId)
	}
	if err != nil {
		return nil, Change{}, err
	}
	parent, name := ch.Parent, ch.Name
	if c.ParentId != nil && c.GetParentId() != ch.Parent {
		if c.ChannelId == Root {
			return nil, Change{}, refuse("the root channel cannot move")
		}
		ok, err := exists(tx, c.GetParentId())
		if err != nil {
			return nil, Change{}, err
		}
		if !ok {
			return nil, Change{}, refuse("no channel %d to move into", c.GetParentId())
		}
		// No channel may move below itself.
		for p := c.GetParentId(); p != Root; {
			if p == c.ChannelId {
				return nil, Change{}, refuse("a channel cannot move below itself")
			}
			if err := tx.QueryRow(`SELECT parent FROM channels WHERE id = ?`, p).Scan(&p); err != nil {
				return nil, Change{}, err
			}
		}
		parent = c.GetParentId()
	}
	if c.Name != nil {
		if c.ChannelId == Root {
			return nil, Change{}, refuse("the root channel keeps its name")
		}
		name = c.GetName()
	}
	if c.ParentId != nil || c.Name != nil {
		if err := checkName(tx, parent, name, int64(c.ChannelId)); err != nil {
			return nil, Change{}, err
		}
	}
	desc, pos, maxUsers := ch.Description, ch.Position, ch.MaxUsers
	if c.MaxUsers != nil {
		maxUsers = c.GetMaxUsers()
	}
	if c.Description != nil {
		desc = c.GetDescription()
	}
	if c.Position != nil {
		pos = c.GetPosition()
	}
	if _, err := tx.Exec(`UPDATE channels SET parent = ?, name = ?, description = ?, position = ?, max_users = ? WHERE id = ?`,
		parent, strings.TrimSpace(name), desc, pos, maxUsers, c.ChannelId); err != nil {
		return nil, Change{}, err
	}
	touched := map[uint32]bool{c.ChannelId: true}
	for _, other := range c.LinkAdd {
		if other == c.ChannelId {
			continue
		}
		ok, err := exists(tx, other)
		if err != nil {
			return nil, Change{}, err
		}
		if !ok {
			return nil, Change{}, refuse("no channel %d to link to", other)
		}
		a, b := min(c.ChannelId, other), max(c.ChannelId, other)
		if _, err := tx.Exec(`INSERT OR IGNORE INTO links (a, b) VALUES (?, ?)`, a, b); err != nil {
			return nil, Change{}, err
		}
		touched[other] = true
	}
	for _, other := range c.LinkRemove {
		a, b := min(c.ChannelId, other), max(c.ChannelId, other)
		if _, err := tx.Exec(`DELETE FROM links WHERE a = ? AND b = ?`, a, b); err != nil {
			return nil, Change{}, err
		}
		touched[other] = true
	}
	var change Change
	for _, id := range sortedKeys(touched) {
		ch, err := channel(tx, id)
		if err != nil {
			return nil, Change{}, err
		}
		change.Updated = append(change.Updated, ch)
	}
	return &storev1.Result{}, change, nil
}

func removeChannel(tx *sql.Tx, at int64, c *storev1.RemoveChannel) (*storev1.Result, Change, error) {
	if c.ChannelId == Root {
		return nil, Change{}, refuse("the root channel cannot be removed")
	}
	top, err := channel(tx, c.ChannelId)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, Change{}, refuse("no channel %d", c.ChannelId)
	}
	if err != nil {
		return nil, Change{}, err
	}
	// The subtree, children before their parents.
	var order []uint32
	var walk func(id uint32) error
	walk = func(id uint32) error {
		rows, err := tx.Query(`SELECT id FROM channels WHERE parent = ? AND id != 0 ORDER BY id`, id)
		if err != nil {
			return err
		}
		var kids []uint32
		for rows.Next() {
			var k uint32
			rows.Scan(&k)
			kids = append(kids, k)
		}
		rows.Close()
		for _, k := range kids {
			if err := walk(k); err != nil {
				return err
			}
		}
		order = append(order, id)
		return nil
	}
	if err := walk(c.ChannelId); err != nil {
		return nil, Change{}, err
	}
	change := Change{MoveTo: map[uint32]uint32{}}
	linked := map[uint32]bool{}
	for _, id := range order {
		rows, err := tx.Query(`SELECT a, b FROM links WHERE a = ? OR b = ?`, id, id)
		if err != nil {
			return nil, Change{}, err
		}
		for rows.Next() {
			var a, b uint32
			rows.Scan(&a, &b)
			linked[a], linked[b] = true, true
		}
		rows.Close()
		if _, err := tx.Exec(`DELETE FROM links WHERE a = ? OR b = ?`, id, id); err != nil {
			return nil, Change{}, err
		}
		if gone, err := channel(tx, id); err != nil {
			return nil, Change{}, err
		} else if err := boardGone(tx, gone, at); err != nil {
			return nil, Change{}, err
		}
		if _, err := tx.Exec(`DELETE FROM channels WHERE id = ?`, id); err != nil {
			return nil, Change{}, err
		}
		if res, err := tx.Exec(`DELETE FROM equipment WHERE channel_id = ?`, id); err != nil {
			return nil, Change{}, err
		} else if n, _ := res.RowsAffected(); n > 0 {
			change.Equipment = true
		}
		if res, err := tx.Exec(`DELETE FROM tasks WHERE channel_id = ?`, id); err != nil {
			return nil, Change{}, err
		} else if n, _ := res.RowsAffected(); n > 0 {
			change.Tasks = true
		}
		if err := forgetChannel(tx, id); err != nil {
			return nil, Change{}, err
		}
		change.Removed = append(change.Removed, id)
		change.MoveTo[id] = top.Parent
	}
	// Channels outside the subtree that lost a link.
	for _, id := range order {
		delete(linked, id)
	}
	for _, id := range sortedKeys(linked) {
		ch, err := channel(tx, id)
		if err != nil {
			return nil, Change{}, err
		}
		change.Updated = append(change.Updated, ch)
	}
	return &storev1.Result{}, change, nil
}

func sortedKeys(m map[uint32]bool) []uint32 {
	out := make([]uint32, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

type querier interface {
	QueryRow(string, ...any) *sql.Row
	Query(string, ...any) (*sql.Rows, error)
}

func channel(q querier, id uint32) (Channel, error) {
	ch := Channel{ID: id}
	if err := q.QueryRow(`SELECT parent, name, description, position, temporary, max_users FROM channels WHERE id = ?`, id).
		Scan(&ch.Parent, &ch.Name, &ch.Description, &ch.Position, &ch.Temporary, &ch.MaxUsers); err != nil {
		return Channel{}, err
	}
	rows, err := q.Query(`SELECT CASE WHEN a = ? THEN b ELSE a END FROM links WHERE a = ? OR b = ? ORDER BY 1`, id, id, id)
	if err != nil {
		return Channel{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var l uint32
		rows.Scan(&l)
		ch.Links = append(ch.Links, l)
	}
	return ch, rows.Err()
}

// Channels returns the whole tree, parents before their children.
func (s *Store) Channels() ([]Channel, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT id FROM channels ORDER BY id`)
	if err != nil {
		return nil, err
	}
	var ids []uint32
	for rows.Next() {
		var id uint32
		rows.Scan(&id)
		ids = append(ids, id)
	}
	rows.Close()
	byID := map[uint32]Channel{}
	for _, id := range ids {
		ch, err := channel(s.db, id)
		if err != nil {
			return nil, err
		}
		byID[id] = ch
	}
	// Parents first: a client needs a channel's parent before the channel.
	var out []Channel
	done := map[uint32]bool{}
	var add func(id uint32)
	add = func(id uint32) {
		if done[id] {
			return
		}
		ch := byID[id]
		if id != Root {
			add(ch.Parent)
		}
		done[id] = true
		out = append(out, ch)
	}
	for _, id := range ids {
		add(id)
	}
	return out, nil
}

// Channel returns one channel; ok is false when there is none.
func (s *Store) Channel(id uint32) (Channel, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch, err := channel(s.db, id)
	return ch, err == nil
}

// SnapshotFile copies the whole store into a new file and returns its path. The copy is taken at once, so it holds
// exactly what is applied now; the caller removes the file when done.
func (s *Store) SnapshotFile() (string, error) {
	f, err := os.CreateTemp(filepath.Dir(s.path), ".snapshot-*.db")
	if err != nil {
		return "", err
	}
	name := f.Name()
	f.Close()
	os.Remove(name) // VACUUM INTO wants to create the file itself
	s.mu.Lock()
	_, err = s.db.Exec(`VACUUM INTO ?`, name)
	s.mu.Unlock()
	if err != nil {
		os.Remove(name)
		return "", err
	}
	return name, nil
}

// Snapshot writes a copy of the whole store to w.
func (s *Store) Snapshot(w io.Writer) error {
	name, err := s.SnapshotFile()
	if err != nil {
		return err
	}
	defer os.Remove(name)
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(w, f)
	return err
}

// Restore replaces the whole store with a snapshot read from r.
func (s *Store) Restore(r io.Reader) error {
	tmp := s.path + ".restore"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, r); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	s.mu.Lock()
	s.db.Close()
	for _, suffix := range []string{"-wal", "-shm"} {
		os.Remove(s.path + suffix)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		s.mu.Unlock()
		return err
	}
	if err := s.open(); err != nil {
		s.mu.Unlock()
		return err
	}
	s.release()
	watch := s.watch
	s.mu.Unlock()
	if watch != nil {
		watch(Change{Reset: true})
	}
	return nil
}
