package store

import (
	"strings"
	"testing"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

var annaP = &foundationv1.Person{CertHash: "anna", Name: "Anna"}

func post(id string, ch uint32, text string, file string) *storev1.Command {
	p := &foundationv1.Post{Id: id, ChannelId: ch, Kind: foundationv1.PostKind_POST_KIND_TEXT, Text: text, Author: annaP}
	if file != "" {
		p.Kind, p.Attachment = foundationv1.PostKind_POST_KIND_FILE, &foundationv1.Attachment{BlobHash: strings.Repeat(file, 64), Name: "a.pdf", Mime: "application/pdf", Size: 1000}
	}
	return &storev1.Command{ProposedAtUnixMs: 1000, Command: &storev1.Command_BoardPost{BoardPost: &storev1.BoardPost{Post: p}}}
}

func by(c *storev1.Command, at int64) *storev1.Command {
	c.ProposedAtUnixMs, c.Actor = at, &storev1.Actor{CertHash: "ben", Name: "Ben"}
	return c
}

func TestBoard(t *testing.T) {
	s := building(t) // floor 1 > room 2, temporary 3, 2 > 4
	var events []*foundationv1.BoardEvent
	s.Watch(func(c Change) { events = append(events, c.BoardEvents...) })
	i := uint64(10)
	do := func(c *storev1.Command) *storev1.Result { i++; return mustApply(t, s, i, c) }

	if r := do(post("p1", 2, "See https://jira.example/browse/ABC-1", "a")); r.Error != "" || r.Post.CreatedAtUnixMs != 1000 {
		t.Fatalf("post: %+v", r)
	}
	do(post("p2", 2, "same file", "a"))
	do(post("p3", 1, "on the floor", "b"))
	if r := do(post("bad", 2, "", "")); r.Error != "" {
		t.Errorf("an empty text post is the service's to refuse, not the store's: %+v", r)
	}
	if r := do(&storev1.Command{Command: &storev1.Command_BoardPost{BoardPost: &storev1.BoardPost{Post: &foundationv1.Post{Id: "x", ChannelId: 2, Kind: foundationv1.PostKind_POST_KIND_IMAGE, Author: annaP}}}}); r.Error == "" {
		t.Error("an image post without a file")
	}
	// Edit with the version it was made on; an edit of an old version is refused.
	upd := func(version int64, at int64) *storev1.Result {
		return do(by(&storev1.Command{Command: &storev1.Command_BoardUpdate{BoardUpdate: &storev1.BoardUpdate{Id: "p1", Text: "edited", Version: version, EditorName: "Ben"}}}, at))
	}
	r := upd(1000, 1000) // same millisecond: the version still moves on
	if r.Error != "" || r.Post.UpdatedAtUnixMs != 1001 || r.Post.UpdatedByName != "Ben" {
		t.Fatalf("edit: %+v", r)
	}
	if r := upd(1000, 3000); r.Code != "invalid" {
		t.Errorf("edit of an old version: %+v", r)
	}
	react := func(kind string, on bool) *storev1.Result {
		return do(&storev1.Command{Command: &storev1.Command_BoardReact{BoardReact: &storev1.BoardReact{PostId: "p1", Kind: kind, On: on, Person: annaP}}})
	}
	react("agree", true)
	react("agree", true) // once
	if r := react("idea", true); len(r.Post.Reactions) != 2 || r.Post.Reactions[0].Kind != "agree" {
		t.Errorf("reactions %v", r.Post.Reactions)
	}
	react("idea", false)
	if r := do(&storev1.Command{Command: &storev1.Command_BoardPin{BoardPin: &storev1.BoardPin{ChannelId: 1, PostId: "p1", Title: "x"}}}); r.Code != "not-found" {
		t.Errorf("pin from another room: %+v", r)
	}
	do(&storev1.Command{ProposedAtUnixMs: 4000, Command: &storev1.Command_BoardPin{BoardPin: &storev1.BoardPin{ChannelId: 2, PostId: "p1", Title: "Read me", ByName: "Ben"}}})
	posts, pin, _ := s.Posts(2)
	if len(posts) != 3 || pin.GetTitle() != "Read me" || pin.PinnedAtUnixMs != 4000 || len(posts[2].Reactions) != 1 {
		t.Fatalf("board of room 2: %v %v", posts, pin)
	}
	stats, used, _ := s.BoardStats()
	if len(stats) != 2 || used != 2000 || stats[1].ChannelId != 2 || stats[1].Bytes != 1000 || stats[1].Posts != 3 {
		t.Errorf("stats %v, used %d", stats, used)
	}
	src, _, _ := s.TicketSources()
	if len(src) != 0 {
		t.Errorf("the edited post no longer teaches: %v", src)
	}
	// Deleting the pinned post takes pin and reactions along.
	do(by(&storev1.Command{Command: &storev1.Command_BoardDelete{BoardDelete: &storev1.BoardDelete{Id: "p1"}}}, 5000))
	if _, pin, _ := s.Posts(2); pin != nil {
		t.Errorf("pin of a deleted post %v", pin)
	}
	// Move room 2 into room 3 (a target with its own pin keeps it), prune, clear.
	moved := do(by(&storev1.Command{Command: &storev1.Command_BoardMove{BoardMove: &storev1.BoardMove{FromChannelId: 2, ToChannelId: 4, FromName: "Room"}}}, 6000))
	if moved.Posts != 2 {
		t.Errorf("moved %+v", moved)
	}
	if r := do(by(&storev1.Command{Command: &storev1.Command_BoardPrune{BoardPrune: &storev1.BoardPrune{ChannelId: 4, Days: 1}}}, 1000+dayMs-1)); r.Posts != 0 {
		t.Errorf("pruned too early %+v", r)
	}
	if r := do(by(&storev1.Command{Command: &storev1.Command_BoardPrune{BoardPrune: &storev1.BoardPrune{ChannelId: 4, Days: 1}}}, 1001+dayMs)); r.Posts != 2 {
		t.Errorf("prune %+v", r)
	}
	var kinds []string
	for _, e := range events {
		kinds = append(kinds, e.Kind.String())
	}
	if !strings.HasPrefix(strings.Join(kinds, " "), "KIND_POSTED KIND_POSTED KIND_POSTED KIND_POSTED KIND_CHANGED") || !strings.Contains(strings.Join(kinds, " "), "KIND_MOVED") {
		t.Errorf("events %v", kinds)
	}
}

func TestBoardGoneAndSettings(t *testing.T) {
	s := building(t)
	mustApply(t, s, 10, post("p1", 4, "deep", ""))
	mustApply(t, s, 11, &storev1.Command{ProposedAtUnixMs: 7000, Command: &storev1.Command_RemoveChannel{RemoveChannel: &storev1.RemoveChannel{ChannelId: 4}}})
	stats, _, _ := s.BoardStats()
	if len(stats) != 1 || !stats[0].Gone || stats[0].LastParent != 2 || stats[0].LastName != "Deep" || stats[0].GoneAtUnixMs != 7000 {
		t.Fatalf("a removed room's posts stay with its place: %v", stats)
	}
	// The floor goes too, with room 2 that has a post: the floor's name stays known while the post is there.
	mustApply(t, s, 110, post("p2", 2, "in the room", ""))
	mustApply(t, s, 111, &storev1.Command{ProposedAtUnixMs: 7000, Command: &storev1.Command_RemoveChannel{RemoveChannel: &storev1.RemoveChannel{ChannelId: 1}}})
	if floors, _ := s.GoneFloors(); len(floors) != 1 || floors[0].ChannelId != 1 || floors[0].Name != "Floor" {
		t.Errorf("gone floors %v", floors)
	}
	if r := mustApply(t, s, 112, &storev1.Command{Command: &storev1.Command_BoardRemoveRooms{BoardRemoveRooms: &storev1.BoardRemoveRooms{ChannelIds: []uint32{4}}}}); r.Posts != 1 {
		t.Errorf("remove rooms %+v", r)
	}
	if st, _ := s.Settings(); !st.NotifyNewPosts || st.RetentionDays != 365 {
		t.Errorf("defaults %v", st)
	}
	set := SettingsDefaults()
	set.RetentionDays, set.NotifyNewPosts = 30, false
	mustApply(t, s, 113, &storev1.Command{Command: &storev1.Command_SetBuildingSettings{SetBuildingSettings: &storev1.SetBuildingSettings{Settings: set}}})
	if st, _ := s.Settings(); st.RetentionDays != 30 || st.NotifyNewPosts || st.QuotaMb != 2048 {
		t.Errorf("settings %v", st)
	}
	set.GraceDays = 91
	if r := mustApply(t, s, 114, &storev1.Command{Command: &storev1.Command_SetBuildingSettings{SetBuildingSettings: &storev1.SetBuildingSettings{Settings: set}}}); r.Error == "" {
		t.Error("grace of 91 days accepted")
	}
}

func TestBoardCleanup(t *testing.T) {
	s := building(t)
	set := SettingsDefaults()
	set.RetentionDays, set.GraceDays, set.QuotaMb = 30, 2, 10
	mustApply(t, s, 10, &storev1.Command{Command: &storev1.Command_SetBuildingSettings{SetBuildingSettings: &storev1.SetBuildingSettings{Settings: set}}})
	at := func(c *storev1.Command, ms int64) *storev1.Command { c.ProposedAtUnixMs = ms; return c }
	big := func(id string, hash string, ms int64) *storev1.Command {
		c := post(id, 2, "", hash)
		c.GetBoardPost().Post.Attachment.Size = 6 << 20
		return at(c, ms)
	}
	mustApply(t, s, 11, at(post("old", 2, "old", ""), 0))
	mustApply(t, s, 12, big("f1", "a", 1*dayMs))
	mustApply(t, s, 13, big("f2", "b", 2*dayMs)) // 12 MB of files: over the quota of 10
	mustApply(t, s, 14, big("f3", "b", 3*dayMs)) // the same file again counts once
	mustApply(t, s, 15, at(post("deep", 4, "deep", ""), 3*dayMs))
	mustApply(t, s, 16, at(&storev1.Command{Command: &storev1.Command_RemoveChannel{RemoveChannel: &storev1.RemoveChannel{ChannelId: 4}}}, 5*dayMs))
	cleanup := func(ms int64) uint32 {
		return mustApply(t, s, uint64(17+ms/dayMs), at(&storev1.Command{Command: &storev1.Command_BoardCleanup{BoardCleanup: &storev1.BoardCleanup{}}}, ms)).Posts
	}
	// Day 6: within retention and grace; the quota takes the oldest file post (f1), then the files fit.
	if n := cleanup(6 * dayMs); n != 1 {
		t.Errorf("day 6 removed %d", n)
	}
	// Day 8: the removed room's grace (2 days) is over.
	if n := cleanup(8 * dayMs); n != 1 {
		t.Errorf("day 8 removed %d", n)
	}
	// Day 31: "old" (day 0) is past the retention of 30 days.
	if n := cleanup(31 * dayMs); n != 1 {
		t.Errorf("day 31 removed %d", n)
	}
	posts, _, _ := s.Posts(2)
	var ids []string
	for _, p := range posts {
		ids = append(ids, p.Id)
	}
	if strings.Join(ids, ",") != "f3,f2" {
		t.Errorf("left %v", ids)
	}
	if stats, _, _ := s.BoardStats(); len(stats) != 1 {
		t.Errorf("stats %v", stats)
	}
}
