package store

import (
	"database/sql"
	"errors"

	"google.golang.org/protobuf/proto"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// The board of each room (server ADR-0011) with its care (ADR-0014) and the building settings (ADR-0016), moved from
// the service's board.sqlite (site office ADR-0038). Files are not here: a post names one by hash (internal/blob).

const boardSchema = `
CREATE TABLE IF NOT EXISTS board_posts (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	id TEXT NOT NULL UNIQUE,
	channel_id INTEGER NOT NULL,
	kind INTEGER NOT NULL,
	text TEXT NOT NULL,
	language TEXT NOT NULL DEFAULT '',
	att_hash TEXT NOT NULL DEFAULT '',
	att_name TEXT NOT NULL DEFAULT '',
	att_mime TEXT NOT NULL DEFAULT '',
	att_size INTEGER NOT NULL DEFAULT 0,
	att_width INTEGER NOT NULL DEFAULT 0,
	att_height INTEGER NOT NULL DEFAULT 0,
	author_hash TEXT NOT NULL,
	author_name TEXT NOT NULL,
	created_ms INTEGER NOT NULL,
	updated_ms INTEGER NOT NULL,
	updated_by TEXT NOT NULL DEFAULT '',
	copied INTEGER NOT NULL DEFAULT 0,
	copied_room TEXT NOT NULL DEFAULT '',
	copied_author TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS board_posts_channel ON board_posts(channel_id, created_ms);
CREATE TABLE IF NOT EXISTS board_reactions (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	post_id TEXT NOT NULL,
	kind TEXT NOT NULL,
	author_hash TEXT NOT NULL,
	author_name TEXT NOT NULL,
	UNIQUE (post_id, kind, author_hash)
);
CREATE TABLE IF NOT EXISTS board_pins (
	channel_id INTEGER PRIMARY KEY,
	post_id TEXT NOT NULL,
	title TEXT NOT NULL,
	by_name TEXT NOT NULL,
	at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS board_gone (
	channel_id INTEGER PRIMARY KEY,
	parent INTEGER NOT NULL,
	name TEXT NOT NULL,
	gone_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS board_gone_floors (channel_id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS board_forgotten (project TEXT PRIMARY KEY, at_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS building_settings (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
`

// Limits of a post, as the server's.
const (
	postTextChars = 20_000
	titleChars    = 120
	reactionChars = 32
)

// SettingsDefaults are the building settings nobody changed (server ADR-0016).
func SettingsDefaults() *foundationv1.BuildingSettings {
	return &foundationv1.BuildingSettings{RetentionDays: 365, QuotaMb: 2048, MaxFileMb: 10, GraceDays: 7, NotifyNewPosts: true, TubeMailMbit: 16}
}

// ValidSettings checks the ranges of maintenance.proto.
func ValidSettings(s *foundationv1.BuildingSettings) bool {
	in := func(v, lo, hi uint32) bool { return v >= lo && v <= hi }
	return in(s.RetentionDays, 1, 3650) && in(s.QuotaMb, 10, 1<<20) && in(s.MaxFileMb, 1, 100) && in(s.GraceDays, 0, 90) && in(s.TubeMailMbit, 0, 10_000)
}

type settingField struct {
	get func(*foundationv1.BuildingSettings) uint32
	set func(*foundationv1.BuildingSettings, uint32)
}

func b2u(b bool) uint32 {
	if b {
		return 1
	}
	return 0
}

var settingFields = map[string]settingField{
	"retentionDays":  {func(s *foundationv1.BuildingSettings) uint32 { return s.RetentionDays }, func(s *foundationv1.BuildingSettings, v uint32) { s.RetentionDays = v }},
	"quotaMB":        {func(s *foundationv1.BuildingSettings) uint32 { return s.QuotaMb }, func(s *foundationv1.BuildingSettings, v uint32) { s.QuotaMb = v }},
	"maxFileMB":      {func(s *foundationv1.BuildingSettings) uint32 { return s.MaxFileMb }, func(s *foundationv1.BuildingSettings, v uint32) { s.MaxFileMb = v }},
	"graceDays":      {func(s *foundationv1.BuildingSettings) uint32 { return s.GraceDays }, func(s *foundationv1.BuildingSettings, v uint32) { s.GraceDays = v }},
	"notifyNewPosts": {func(s *foundationv1.BuildingSettings) uint32 { return b2u(s.NotifyNewPosts) }, func(s *foundationv1.BuildingSettings, v uint32) { s.NotifyNewPosts = v != 0 }},
	"tubeMailMbit":   {func(s *foundationv1.BuildingSettings) uint32 { return s.TubeMailMbit }, func(s *foundationv1.BuildingSettings, v uint32) { s.TubeMailMbit = v }},
}

func readSettings(q querier) (*foundationv1.BuildingSettings, error) {
	out := SettingsDefaults()
	rows, err := q.Query(`SELECT key, value FROM building_settings`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var v uint32
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		if f, ok := settingFields[k]; ok {
			f.set(out, v)
		}
	}
	return out, rows.Err()
}

func writeSettings(tx *sql.Tx, s *foundationv1.BuildingSettings) error {
	if _, err := tx.Exec(`DELETE FROM building_settings`); err != nil {
		return err
	}
	d := SettingsDefaults()
	for k, f := range settingFields {
		if f.get(s) != f.get(d) {
			if _, err := tx.Exec(`INSERT INTO building_settings (key, value) VALUES (?, ?)`, k, f.get(s)); err != nil {
				return err
			}
		}
	}
	return nil
}

const postColumns = `id, channel_id, kind, text, language, att_hash, att_name, att_mime, att_size, att_width, att_height,
	author_hash, author_name, created_ms, updated_ms, updated_by, copied, copied_room, copied_author`

func scanPost(rows interface{ Scan(...any) error }) (*foundationv1.Post, error) {
	var p foundationv1.Post
	var a foundationv1.Attachment
	var author foundationv1.Person
	var kind int32
	var copied bool
	var room, cauthor string
	if err := rows.Scan(&p.Id, &p.ChannelId, &kind, &p.Text, &p.Language, &a.BlobHash, &a.Name, &a.Mime, &a.Size, &a.Width, &a.Height,
		&author.CertHash, &author.Name, &p.CreatedAtUnixMs, &p.UpdatedAtUnixMs, &p.UpdatedByName, &copied, &room, &cauthor); err != nil {
		return nil, err
	}
	p.Kind = foundationv1.PostKind(kind)
	p.Author = &author
	if a.BlobHash != "" {
		p.Attachment = &a
	}
	if copied {
		p.CopiedFrom = &foundationv1.CopiedFrom{RoomName: room, AuthorName: cauthor}
	}
	return &p, nil
}

// withReactions fills in the reactions of the posts, oldest first.
func withReactions(q querier, posts []*foundationv1.Post) error {
	if len(posts) == 0 {
		return nil
	}
	byID := map[string]*foundationv1.Post{}
	for _, p := range posts {
		byID[p.Id] = p
	}
	query := `SELECT post_id, kind, author_hash, author_name FROM board_reactions ORDER BY seq`
	var args []any
	if len(posts) == 1 {
		query = `SELECT post_id, kind, author_hash, author_name FROM board_reactions WHERE post_id = ? ORDER BY seq`
		args = []any{posts[0].Id}
	}
	rows, err := q.Query(query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, kind, hash, name string
		if err := rows.Scan(&id, &kind, &hash, &name); err != nil {
			return err
		}
		if p := byID[id]; p != nil {
			p.Reactions = append(p.Reactions, &foundationv1.Reaction{Kind: kind, Person: &foundationv1.Person{CertHash: hash, Name: name}})
		}
	}
	return rows.Err()
}

func readPost(q querier, id string) (*foundationv1.Post, error) {
	p, err := scanPost(q.QueryRow(`SELECT `+postColumns+` FROM board_posts WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, refuseCode("not-found", "no post %q", id)
	}
	if err != nil {
		return nil, err
	}
	return p, withReactions(q, []*foundationv1.Post{p})
}

func insertPost(tx *sql.Tx, p *foundationv1.Post) error {
	a := p.GetAttachment()
	_, err := tx.Exec(`INSERT INTO board_posts (`+postColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		p.Id, p.ChannelId, int32(p.Kind), p.Text, p.Language, a.GetBlobHash(), a.GetName(), a.GetMime(), a.GetSize(), a.GetWidth(), a.GetHeight(),
		p.GetAuthor().GetCertHash(), p.GetAuthor().GetName(), p.CreatedAtUnixMs, p.UpdatedAtUnixMs, p.UpdatedByName,
		p.CopiedFrom != nil, p.GetCopiedFrom().GetRoomName(), p.GetCopiedFrom().GetAuthorName())
	return err
}

// deletePosts removes the posts matching where, with their reactions and pins; it returns the channels and the count.
func deletePosts(tx *sql.Tx, where string, args ...any) (map[uint32]int, error) {
	rows, err := tx.Query(`SELECT id, channel_id FROM board_posts WHERE `+where, args...)
	if err != nil {
		return nil, err
	}
	var ids []string
	channels := map[uint32]int{}
	for rows.Next() {
		var id string
		var ch uint32
		if err := rows.Scan(&id, &ch); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
		channels[ch]++
	}
	rows.Close()
	for _, id := range ids {
		for _, q := range []string{`DELETE FROM board_reactions WHERE post_id = ?`, `DELETE FROM board_pins WHERE post_id = ?`, `DELETE FROM board_posts WHERE id = ?`} {
			if _, err := tx.Exec(q, id); err != nil {
				return nil, err
			}
		}
	}
	return channels, nil
}

func boardEvent(kind foundationv1.BoardEvent_Kind, channel uint32, by *foundationv1.Person) *foundationv1.BoardEvent {
	return &foundationv1.BoardEvent{Kind: kind, ChannelId: channel, By: by}
}

func changed(channels map[uint32]int, by *foundationv1.Person) []*foundationv1.BoardEvent {
	var out []*foundationv1.BoardEvent
	for ch := range channels {
		out = append(out, boardEvent(foundationv1.BoardEvent_KIND_CHANGED, ch, by))
	}
	return out
}

func actorPerson(cmd *storev1.Command) *foundationv1.Person {
	return &foundationv1.Person{CertHash: cmd.GetActor().GetCertHash(), Name: cmd.GetActor().GetName()}
}

func validPost(p *foundationv1.Post) error {
	switch {
	case p.Id == "" || p.GetAuthor().GetCertHash() == "":
		return refuse("a post needs an id and an author")
	case p.Kind < foundationv1.PostKind_POST_KIND_TEXT || p.Kind > foundationv1.PostKind_POST_KIND_FILE:
		return refuse("unknown kind of post")
	case len([]rune(p.Text)) > postTextChars:
		return refuse("a post has at most %d characters", postTextChars)
	case (p.Kind == foundationv1.PostKind_POST_KIND_IMAGE || p.Kind == foundationv1.PostKind_POST_KIND_FILE) != (p.Attachment != nil):
		return refuse("image and file posts have a file, text and code posts none")
	case p.Attachment != nil && (len(p.Attachment.BlobHash) != 64 || p.Attachment.Size == 0):
		return refuse("a file needs its hash and size")
	}
	return nil
}

func boardPost(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardPost) (*storev1.Result, Change, error) {
	p := proto.Clone(c.GetPost()).(*foundationv1.Post)
	if err := validPost(p); err != nil {
		return nil, Change{}, err
	}
	p.CreatedAtUnixMs, p.UpdatedAtUnixMs, p.UpdatedByName, p.Reactions = cmd.ProposedAtUnixMs, cmd.ProposedAtUnixMs, "", nil
	if err := insertPost(tx, p); err != nil {
		return nil, Change{}, err
	}
	ev := boardEvent(foundationv1.BoardEvent_KIND_POSTED, p.ChannelId, p.Author)
	ev.PostId, ev.PostKind = p.Id, p.Kind
	if c.Copy {
		ev.CopiedFromRoom = p.GetCopiedFrom().GetRoomName()
	}
	return &storev1.Result{Post: p}, Change{BoardEvents: []*foundationv1.BoardEvent{ev}}, nil
}

func boardUpdate(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardUpdate) (*storev1.Result, Change, error) {
	p, err := readPost(tx, c.Id)
	if err != nil {
		return nil, Change{}, err
	}
	if p.UpdatedAtUnixMs != c.Version {
		return nil, Change{}, refuseCode("invalid", "the post changed meanwhile")
	}
	if len([]rune(c.Text)) > postTextChars {
		return nil, Change{}, refuse("a post has at most %d characters", postTextChars)
	}
	// The version must move on even when two edits come in the same millisecond.
	at := max(cmd.ProposedAtUnixMs, p.UpdatedAtUnixMs+1)
	if _, err := tx.Exec(`UPDATE board_posts SET text = ?, language = ?, updated_ms = ?, updated_by = ? WHERE id = ?`, c.Text, c.Language, at, c.EditorName, c.Id); err != nil {
		return nil, Change{}, err
	}
	p, err = readPost(tx, c.Id)
	if err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{Post: p}, Change{BoardEvents: []*foundationv1.BoardEvent{boardEvent(foundationv1.BoardEvent_KIND_CHANGED, p.ChannelId, actorPerson(cmd))}}, nil
}

func boardDelete(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardDelete) (*storev1.Result, Change, error) {
	if _, err := readPost(tx, c.Id); err != nil {
		return nil, Change{}, err
	}
	channels, err := deletePosts(tx, `id = ?`, c.Id)
	if err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{Posts: 1}, Change{BoardEvents: changed(channels, actorPerson(cmd))}, nil
}

func boardPin(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardPin) (*storev1.Result, Change, error) {
	p, err := readPost(tx, c.PostId)
	if err != nil {
		return nil, Change{}, err
	}
	if p.ChannelId != c.ChannelId {
		return nil, Change{}, refuseCode("not-found", "the post is not in that room")
	}
	if len([]rune(c.Title)) > titleChars {
		return nil, Change{}, refuse("a title has at most %d characters", titleChars)
	}
	if _, err := tx.Exec(`INSERT INTO board_pins (channel_id, post_id, title, by_name, at_ms) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (channel_id) DO UPDATE SET post_id = excluded.post_id, title = excluded.title, by_name = excluded.by_name, at_ms = excluded.at_ms`,
		c.ChannelId, c.PostId, c.Title, c.ByName, cmd.ProposedAtUnixMs); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{BoardEvents: []*foundationv1.BoardEvent{boardEvent(foundationv1.BoardEvent_KIND_CHANGED, c.ChannelId, actorPerson(cmd))}}, nil
}

func boardUnpin(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardUnpin) (*storev1.Result, Change, error) {
	if _, err := tx.Exec(`DELETE FROM board_pins WHERE channel_id = ?`, c.ChannelId); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{BoardEvents: []*foundationv1.BoardEvent{boardEvent(foundationv1.BoardEvent_KIND_CHANGED, c.ChannelId, actorPerson(cmd))}}, nil
}

func boardReact(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardReact) (*storev1.Result, Change, error) {
	p, err := readPost(tx, c.PostId)
	if err != nil {
		return nil, Change{}, err
	}
	if c.Kind == "" || len(c.Kind) > reactionChars || c.GetPerson().GetCertHash() == "" {
		return nil, Change{}, refuse("a reaction needs a kind and a person")
	}
	if c.On {
		_, err = tx.Exec(`INSERT INTO board_reactions (post_id, kind, author_hash, author_name) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`, c.PostId, c.Kind, c.Person.CertHash, c.Person.Name)
	} else {
		_, err = tx.Exec(`DELETE FROM board_reactions WHERE post_id = ? AND kind = ? AND author_hash = ?`, c.PostId, c.Kind, c.Person.CertHash)
	}
	if err != nil {
		return nil, Change{}, err
	}
	p, err = readPost(tx, c.PostId)
	if err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{Post: p}, Change{BoardEvents: []*foundationv1.BoardEvent{boardEvent(foundationv1.BoardEvent_KIND_CHANGED, p.ChannelId, c.Person)}}, nil
}

func boardClear(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardClear) (*storev1.Result, Change, error) {
	channels, err := deletePosts(tx, `channel_id = ?`, c.ChannelId)
	if err != nil {
		return nil, Change{}, err
	}
	n := channels[c.ChannelId]
	if _, err := tx.Exec(`DELETE FROM board_gone WHERE channel_id = ?`, c.ChannelId); err != nil {
		return nil, Change{}, err
	}
	if n == 0 {
		return &storev1.Result{}, Change{}, nil
	}
	return &storev1.Result{Posts: uint32(n)}, Change{BoardEvents: []*foundationv1.BoardEvent{boardEvent(foundationv1.BoardEvent_KIND_CLEARED, c.ChannelId, actorPerson(cmd))}}, nil
}

func boardPrune(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardPrune) (*storev1.Result, Change, error) {
	channels, err := deletePosts(tx, `channel_id = ? AND created_ms < ?`, c.ChannelId, cmd.ProposedAtUnixMs-int64(c.Days)*dayMs)
	if err != nil {
		return nil, Change{}, err
	}
	if channels[c.ChannelId] == 0 {
		return &storev1.Result{}, Change{}, nil
	}
	ev := boardEvent(foundationv1.BoardEvent_KIND_PRUNED, c.ChannelId, actorPerson(cmd))
	ev.Days = c.Days
	return &storev1.Result{Posts: uint32(channels[c.ChannelId])}, Change{BoardEvents: []*foundationv1.BoardEvent{ev}}, nil
}

// boardMove moves every post of one room to another; the target keeps its own pin, else the source's comes along.
func boardMove(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardMove) (*storev1.Result, Change, error) {
	if c.FromChannelId == c.ToChannelId {
		return &storev1.Result{}, Change{}, nil
	}
	res, err := tx.Exec(`UPDATE board_posts SET channel_id = ? WHERE channel_id = ?`, c.ToChannelId, c.FromChannelId)
	if err != nil {
		return nil, Change{}, err
	}
	n, _ := res.RowsAffected()
	var has int
	if err := tx.QueryRow(`SELECT count(*) FROM board_pins WHERE channel_id = ?`, c.ToChannelId).Scan(&has); err != nil {
		return nil, Change{}, err
	}
	q := `UPDATE board_pins SET channel_id = ? WHERE channel_id = ?`
	args := []any{c.ToChannelId, c.FromChannelId}
	if has > 0 {
		q, args = `DELETE FROM board_pins WHERE channel_id = ?`, []any{c.FromChannelId}
	}
	if _, err := tx.Exec(q, args...); err != nil {
		return nil, Change{}, err
	}
	if _, err := tx.Exec(`DELETE FROM board_gone WHERE channel_id = ?`, c.FromChannelId); err != nil {
		return nil, Change{}, err
	}
	ev := boardEvent(foundationv1.BoardEvent_KIND_MOVED, c.ToChannelId, actorPerson(cmd))
	ev.Posts, ev.FromRoom = uint32(n), c.FromName
	return &storev1.Result{Posts: uint32(n)}, Change{BoardEvents: []*foundationv1.BoardEvent{ev, boardEvent(foundationv1.BoardEvent_KIND_CHANGED, c.FromChannelId, actorPerson(cmd))}}, nil
}

func boardRemoveRooms(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardRemoveRooms) (*storev1.Result, Change, error) {
	total := 0
	all := map[uint32]int{}
	for _, id := range c.ChannelIds {
		channels, err := deletePosts(tx, `channel_id = ?`, id)
		if err != nil {
			return nil, Change{}, err
		}
		for ch, n := range channels {
			all[ch] += n
			total += n
		}
		if _, err := tx.Exec(`DELETE FROM board_gone WHERE channel_id = ?`, id); err != nil {
			return nil, Change{}, err
		}
	}
	return &storev1.Result{Posts: uint32(total)}, Change{BoardEvents: changed(all, actorPerson(cmd))}, nil
}

func boardForgetTickets(tx *sql.Tx, cmd *storev1.Command, c *storev1.BoardForgetTickets) (*storev1.Result, Change, error) {
	for _, p := range c.Projects {
		if _, err := tx.Exec(`INSERT INTO board_forgotten (project, at_ms) VALUES (?, ?) ON CONFLICT (project) DO UPDATE SET at_ms = excluded.at_ms`, p, cmd.ProposedAtUnixMs); err != nil {
			return nil, Change{}, err
		}
	}
	return &storev1.Result{}, Change{}, nil
}

func setBuildingSettings(tx *sql.Tx, c *storev1.SetBuildingSettings) (*storev1.Result, Change, error) {
	if c.Settings == nil || !ValidSettings(c.Settings) {
		return nil, Change{}, refuse("a setting is outside its range")
	}
	if err := writeSettings(tx, c.Settings); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{}, nil
}

// boardCleanup runs the building's cleanup at proposed_at_unix_ms: posts past the retention, the data of rooms removed
// longer than the grace ago, forgotten ticket projects whose posts have all expired, and the quota (the oldest posts
// with a file first, until the distinct files fit), as the server's cleanup did.
func boardCleanup(tx *sql.Tx, cmd *storev1.Command) (*storev1.Result, Change, error) {
	now := cmd.ProposedAtUnixMs
	set, err := readSettings(tx)
	if err != nil {
		return nil, Change{}, err
	}
	all := map[uint32]int{}
	add := func(channels map[uint32]int) {
		for ch, n := range channels {
			all[ch] += n
		}
	}
	retention := now - int64(set.RetentionDays)*dayMs
	channels, err := deletePosts(tx, `created_ms < ?`, retention)
	if err != nil {
		return nil, Change{}, err
	}
	add(channels)
	grace := now - int64(set.GraceDays)*dayMs
	if channels, err = deletePosts(tx, `channel_id IN (SELECT channel_id FROM board_gone WHERE gone_ms < ?)`, grace); err != nil {
		return nil, Change{}, err
	}
	add(channels)
	for _, q := range []string{
		`DELETE FROM board_gone WHERE channel_id NOT IN (SELECT DISTINCT channel_id FROM board_posts)`,
		`DELETE FROM board_gone_floors WHERE channel_id NOT IN (SELECT parent FROM board_gone)`,
		`DELETE FROM board_forgotten WHERE at_ms < ?`,
	} {
		if _, err := tx.Exec(q, retention); err != nil {
			return nil, Change{}, err
		}
	}
	quota := uint64(set.QuotaMb) << 20
	for {
		var used uint64
		if err := tx.QueryRow(`SELECT coalesce(sum(att_size), 0) FROM (SELECT att_hash, max(att_size) AS att_size FROM board_posts WHERE att_hash != '' GROUP BY att_hash)`).Scan(&used); err != nil {
			return nil, Change{}, err
		}
		if used <= quota {
			break
		}
		var id string
		err := tx.QueryRow(`SELECT id FROM board_posts WHERE att_hash != '' ORDER BY created_ms, seq LIMIT 1`).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return nil, Change{}, err
		}
		if channels, err = deletePosts(tx, `id = ?`, id); err != nil {
			return nil, Change{}, err
		}
		add(channels)
	}
	total := 0
	for _, n := range all {
		total += n
	}
	return &storev1.Result{Posts: uint32(total)}, Change{BoardEvents: changed(all, nil)}, nil
}

// boardImport takes the service's board.sqlite over, once, into a store without posts (ADR-0038). Ids, authors,
// times, reactions, pins and origins stay as they were; posts of channels that no longer exist keep their place as gone
// rooms when the service knew it.
func boardImport(tx *sql.Tx, c *storev1.BoardImport) (*storev1.Result, Change, error) {
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM board_posts`).Scan(&n); err != nil {
		return nil, Change{}, err
	}
	if n > 0 {
		return nil, Change{}, refuseCode("invalid", "posts are stored already; the import goes into a store without any")
	}
	imported := map[string]bool{}
	for _, p := range c.Posts {
		if err := validPost(p); err != nil {
			continue
		}
		if err := insertPost(tx, p); err != nil {
			return nil, Change{}, err
		}
		imported[p.Id] = true
		for _, r := range p.Reactions {
			if _, err := tx.Exec(`INSERT INTO board_reactions (post_id, kind, author_hash, author_name) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`,
				p.Id, r.Kind, r.GetPerson().GetCertHash(), r.GetPerson().GetName()); err != nil {
				return nil, Change{}, err
			}
		}
	}
	for _, pin := range c.Pins {
		if !imported[pin.PostId] {
			continue
		}
		if _, err := tx.Exec(`INSERT INTO board_pins (channel_id, post_id, title, by_name, at_ms) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
			pin.ChannelId, pin.PostId, pin.Title, pin.ByName, pin.AtUnixMs); err != nil {
			return nil, Change{}, err
		}
	}
	for _, g := range c.Gone {
		if _, err := tx.Exec(`INSERT INTO board_gone (channel_id, parent, name, gone_ms) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`, g.ChannelId, g.LastParent, g.LastName, g.GoneAtUnixMs); err != nil {
			return nil, Change{}, err
		}
	}
	for _, f := range c.Forgotten {
		if _, err := tx.Exec(`INSERT INTO board_forgotten (project, at_ms) VALUES (?, ?) ON CONFLICT DO NOTHING`, f.Project, f.ForgottenAtUnixMs); err != nil {
			return nil, Change{}, err
		}
	}
	if c.Settings != nil && ValidSettings(c.Settings) {
		if err := writeSettings(tx, c.Settings); err != nil {
			return nil, Change{}, err
		}
	}
	channels := map[uint32]int{}
	for _, p := range c.Posts {
		if imported[p.Id] {
			channels[p.ChannelId]++
		}
	}
	return &storev1.Result{Imported: uint32(len(imported))}, Change{BoardEvents: changed(channels, nil)}, nil
}

// boardGone remembers where a removed channel with posts was, so care finds its data from its floor and the cleanup
// removes it after the grace. Called by removeChannel before the channel row goes.
func boardGone(tx *sql.Tx, ch Channel, at int64) error {
	var n int
	// A floor goes after its rooms: remember its name when one of them left posts behind.
	if ch.Parent == Root && ch.ID != Root {
		if err := tx.QueryRow(`SELECT count(*) FROM board_gone WHERE parent = ?`, ch.ID).Scan(&n); err != nil {
			return err
		}
		if n > 0 {
			if _, err := tx.Exec(`INSERT INTO board_gone_floors (channel_id, name) VALUES (?, ?) ON CONFLICT DO NOTHING`, ch.ID, ch.Name); err != nil {
				return err
			}
		}
	}
	if err := tx.QueryRow(`SELECT count(*) FROM board_posts WHERE channel_id = ?`, ch.ID).Scan(&n); err != nil || n == 0 {
		return err
	}
	_, err := tx.Exec(`INSERT INTO board_gone (channel_id, parent, name, gone_ms) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`, ch.ID, ch.Parent, ch.Name, at)
	return err
}

// ---------------------------------------------------------------- Reads

// Posts are a room's posts, newest first, and its pin.
func (s *Store) Posts(channel uint32) ([]*foundationv1.Post, *foundationv1.Pin, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT `+postColumns+` FROM board_posts WHERE channel_id = ? ORDER BY created_ms DESC, seq DESC`, channel)
	if err != nil {
		return nil, nil, err
	}
	var posts []*foundationv1.Post
	for rows.Next() {
		p, err := scanPost(rows)
		if err != nil {
			rows.Close()
			return nil, nil, err
		}
		posts = append(posts, p)
	}
	rows.Close()
	if err := withReactions(s.db, posts); err != nil {
		return nil, nil, err
	}
	var pin foundationv1.Pin
	err = s.db.QueryRow(`SELECT post_id, title, by_name, at_ms FROM board_pins WHERE channel_id = ?`, channel).Scan(&pin.PostId, &pin.Title, &pin.PinnedByName, &pin.PinnedAtUnixMs)
	if errors.Is(err, sql.ErrNoRows) {
		return posts, nil, nil
	}
	return posts, &pin, err
}

// Post is one post; ok false when there is none.
func (s *Store) Post(id string) (*foundationv1.Post, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := readPost(s.db, id)
	var refused errRefused
	if errors.As(err, &refused) {
		return nil, false, nil
	}
	return p, err == nil, err
}

// TicketSources are the texts that teach ticket links, oldest first, and the forgotten projects.
func (s *Store) TicketSources() ([]*foundationv1.TicketSource, []*foundationv1.ForgottenProject, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT text, created_ms FROM board_posts WHERE text LIKE '%/browse/%' ORDER BY created_ms, seq`)
	if err != nil {
		return nil, nil, err
	}
	var src []*foundationv1.TicketSource
	for rows.Next() {
		var t foundationv1.TicketSource
		if err := rows.Scan(&t.Text, &t.CreatedAtUnixMs); err != nil {
			rows.Close()
			return nil, nil, err
		}
		src = append(src, &t)
	}
	rows.Close()
	rows, err = s.db.Query(`SELECT project, at_ms FROM board_forgotten ORDER BY project`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var forgotten []*foundationv1.ForgottenProject
	for rows.Next() {
		var f foundationv1.ForgottenProject
		if err := rows.Scan(&f.Project, &f.ForgottenAtUnixMs); err != nil {
			return nil, nil, err
		}
		forgotten = append(forgotten, &f)
	}
	return src, forgotten, rows.Err()
}

// GoneFloors are the removed floors whose rooms left posts behind.
func (s *Store) GoneFloors() ([]*foundationv1.GoneFloor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT channel_id, name FROM board_gone_floors WHERE channel_id IN (SELECT parent FROM board_gone) ORDER BY channel_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*foundationv1.GoneFloor
	for rows.Next() {
		var f foundationv1.GoneFloor
		if err := rows.Scan(&f.ChannelId, &f.Name); err != nil {
			return nil, err
		}
		out = append(out, &f)
	}
	return out, rows.Err()
}

// BoardStats are the counts, sizes and times per channel with posts, the places of gone rooms, and the storage used.
func (s *Store) BoardStats() ([]*foundationv1.ChannelStats, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT channel_id, created_ms, att_hash, att_size FROM board_posts ORDER BY channel_id, created_ms`)
	if err != nil {
		return nil, 0, err
	}
	stats := map[uint32]*foundationv1.ChannelStats{}
	var order []uint32
	files := map[uint32]map[string]bool{}
	all := map[string]uint64{}
	for rows.Next() {
		var ch uint32
		var at int64
		var hash string
		var size uint64
		if err := rows.Scan(&ch, &at, &hash, &size); err != nil {
			rows.Close()
			return nil, 0, err
		}
		st := stats[ch]
		if st == nil {
			st = &foundationv1.ChannelStats{ChannelId: ch, OldestUnixMs: at}
			stats[ch], files[ch] = st, map[string]bool{}
			order = append(order, ch)
		}
		st.Posts++
		st.NewestUnixMs = at
		st.PostTimesUnixMs = append(st.PostTimesUnixMs, at)
		if hash != "" && !files[ch][hash] {
			files[ch][hash] = true
			st.Bytes += size
		}
		if hash != "" {
			all[hash] = size
		}
	}
	rows.Close()
	gone, err := s.db.Query(`SELECT channel_id, parent, name, gone_ms FROM board_gone`)
	if err != nil {
		return nil, 0, err
	}
	defer gone.Close()
	for gone.Next() {
		var ch, parent uint32
		var name string
		var at int64
		if err := gone.Scan(&ch, &parent, &name, &at); err != nil {
			return nil, 0, err
		}
		if st := stats[ch]; st != nil {
			st.Gone, st.LastParent, st.LastName, st.GoneAtUnixMs = true, parent, name, at
		}
	}
	var out []*foundationv1.ChannelStats
	for _, ch := range order {
		out = append(out, stats[ch])
	}
	var used uint64
	for _, size := range all {
		used += size
	}
	return out, used, gone.Err()
}

// BlobRefs are the files posts refer to.
func (s *Store) BlobRefs() (map[string]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT DISTINCT att_hash FROM board_posts WHERE att_hash != ''`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		out[h] = true
	}
	return out, rows.Err()
}

// Settings are the building settings in effect.
func (s *Store) Settings() (*foundationv1.BuildingSettings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return readSettings(s.db)
}

// HasPosts says whether any channel has posts (the import goes only into a store without).
func (s *Store) HasPosts() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	err := s.db.QueryRow(`SELECT count(*) FROM board_posts`).Scan(&n)
	return n > 0, err
}
