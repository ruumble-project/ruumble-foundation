package api

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1/foundationv1connect"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/blob"
	"github.com/ruumble-project/ruumble-foundation/internal/consensus"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// Floor 1 with rooms 2 and 3. anna (7) is in room 2, an admin with Write on the root; ben (8) in room 2; cleo (9) in
// room 3 and may not enter room 2.
func boardClients(t *testing.T) (foundationv1connect.BoardServiceClient, foundationv1connect.MaintenanceServiceClient, foundationv1connect.BlobServiceClient) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	blobs, _ := blob.Open(filepath.Join(dir, "blobs"))
	local := &consensus.Local{Store: st}
	for _, c := range []*storev1.CreateChannel{{ParentId: 0, Name: "Floor"}, {ParentId: 1, Name: "Room A"}, {ParentId: 1, Name: "Room B"}} {
		if _, err := local.Propose(context.Background(), &storev1.Command{Command: &storev1.Command_CreateChannel{CreateChannel: c}}); err != nil {
			t.Fatal(err)
		}
	}
	sessions := &fakeSessions{st: st, people: map[uint32]fakeSession{
		7: {hash: annaIn.CertHash, name: "Anna", channel: 2, write: map[uint32]bool{0: true, 2: true}},
		8: {hash: ben.CertHash, name: "Ben", channel: 2},
		9: {hash: cleo.CertHash, name: "Cleo", channel: 3, noEnter: map[uint32]bool{2: true}},
	}}
	hc := dial(t, Config{Live: &fakeLive{snap: &foundationv1.Snapshot{}}, State: local, Sessions: sessions, Board: st, Blobs: blobs, Applied: st.Applied})
	return foundationv1connect.NewBoardServiceClient(hc, "http://foundation"), foundationv1connect.NewMaintenanceServiceClient(hc, "http://foundation"), foundationv1connect.NewBlobServiceClient(hc, "http://foundation")
}

func TestBoardService(t *testing.T) {
	c, m, bc := boardClients(t)
	ctx := context.Background()
	text := func(a *foundationv1.Actor, ch uint32, s string) (*connect.Response[foundationv1.CreatePostResponse], error) {
		return c.CreatePost(ctx, connect.NewRequest(&foundationv1.CreatePostRequest{Actor: a, ChannelId: ch, Kind: foundationv1.PostKind_POST_KIND_TEXT, Text: s}))
	}
	if _, err := text(cleo, 2, "x"); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("posting into another room: %v", err)
	}
	p, err := text(ben, 2, "Hello [ ] task")
	if err != nil || p.Msg.Post.Author.GetName() != "Ben" || p.Msg.Position.AppliedIndex == 0 {
		t.Fatalf("post: %v %v", p, err)
	}
	id := p.Msg.Post.Id
	// A file post needs the file on the node first.
	att := &foundationv1.Attachment{BlobHash: strings.Repeat("a", 64), Name: "x.pdf", Mime: "application/pdf", Size: 3}
	if _, err := c.CreatePost(ctx, connect.NewRequest(&foundationv1.CreatePostRequest{Actor: ben, ChannelId: 2, Kind: foundationv1.PostKind_POST_KIND_FILE, Attachment: att})); codeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("file not uploaded: %v", err)
	}
	up, _ := put(t, bc, 3, []byte("pdf"))
	att.BlobHash = up.Msg.Hash
	if _, err := c.CreatePost(ctx, connect.NewRequest(&foundationv1.CreatePostRequest{Actor: ben, ChannelId: 2, Kind: foundationv1.PostKind_POST_KIND_FILE, Attachment: att})); err != nil {
		t.Errorf("file post: %v", err)
	}
	// Edit: anyone present, on the current version.
	e, err := c.UpdatePost(ctx, connect.NewRequest(&foundationv1.UpdatePostRequest{Actor: annaIn, Id: id, Text: "Hello [x] task", Version: p.Msg.Post.UpdatedAtUnixMs}))
	if err != nil || e.Msg.Post.UpdatedByName != "Anna" {
		t.Fatalf("edit: %v %v", e, err)
	}
	if _, err := c.UpdatePost(ctx, connect.NewRequest(&foundationv1.UpdatePostRequest{Actor: ben, Id: id, Text: "lost", Version: p.Msg.Post.UpdatedAtUnixMs})); codeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("edit of an old version: %v", err)
	}
	if _, err := c.UpdatePost(ctx, connect.NewRequest(&foundationv1.UpdatePostRequest{Actor: cleo, Id: id, Text: "x", Version: e.Msg.Post.UpdatedAtUnixMs})); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("edit from another room: %v", err)
	}
	if r, err := c.React(ctx, connect.NewRequest(&foundationv1.ReactRequest{Actor: annaIn, PostId: id, Kind: "agree", On: true})); err != nil || len(r.Msg.Post.Reactions) != 1 {
		t.Errorf("react: %v %v", r, err)
	}
	if pin, err := c.PinPost(ctx, connect.NewRequest(&foundationv1.PinPostRequest{Actor: ben, PostId: id, Title: "Top"})); err != nil || pin.Msg.Pin.GetPinnedByName() != "Ben" {
		t.Errorf("pin: %v %v", pin, err)
	}
	// Copy: to a room the actor may enter.
	cp, err := c.CopyPost(ctx, connect.NewRequest(&foundationv1.CopyPostRequest{Actor: annaIn, PostId: id, TargetChannelId: 3}))
	if err != nil || cp.Msg.Post.ChannelId != 3 || cp.Msg.Post.CopiedFrom.GetRoomName() != "Room A" || cp.Msg.Post.CopiedFrom.GetAuthorName() != "Ben" || cp.Msg.Post.Author.GetName() != "Anna" {
		t.Fatalf("copy: %v %v", cp, err)
	}
	if len(cp.Msg.Post.Reactions) != 0 {
		t.Errorf("reactions stay behind: %v", cp.Msg.Post.Reactions)
	}
	if _, err := c.CopyPost(ctx, connect.NewRequest(&foundationv1.CopyPostRequest{Actor: cleo, PostId: cp.Msg.Post.Id, TargetChannelId: 2})); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("copy into a room cleo may not enter: %v", err)
	}
	if _, err := c.CopyPost(ctx, connect.NewRequest(&foundationv1.CopyPostRequest{Actor: annaIn, PostId: id, TargetChannelId: 1})); codeOf(err) != connect.CodeNotFound {
		t.Errorf("copy onto the floor: %v", err)
	}
	// Delete: the author, or Write on the room.
	mine, _ := text(annaIn, 2, "anna's")
	if _, err := c.DeletePost(ctx, connect.NewRequest(&foundationv1.DeletePostRequest{Actor: ben, Id: mine.Msg.Post.Id})); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("ben deletes anna's post: %v", err)
	}
	if _, err := c.DeletePost(ctx, connect.NewRequest(&foundationv1.DeletePostRequest{Actor: annaIn, Id: id})); err != nil {
		t.Errorf("anna deletes ben's post with Write: %v", err)
	}
	list, _ := c.ListPosts(ctx, connect.NewRequest(&foundationv1.ListPostsRequest{ChannelId: 2}))
	if len(list.Msg.Posts) != 2 || list.Msg.Pin != nil {
		t.Errorf("room 2 after the deletion: %v", list.Msg)
	}
	// Care: Write on the root.
	if _, err := c.ClearRoom(ctx, connect.NewRequest(&foundationv1.ClearRoomRequest{Actor: ben, ChannelId: 2})); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("ben clears: %v", err)
	}
	if mv, err := c.MoveRoom(ctx, connect.NewRequest(&foundationv1.MoveRoomRequest{Actor: annaIn, FromChannelId: 3, ToChannelId: 2})); err != nil || mv.Msg.Posts != 1 {
		t.Errorf("move: %v %v", mv, err)
	}
	if rm, err := c.RemoveRooms(ctx, connect.NewRequest(&foundationv1.RemoveRoomsRequest{Actor: annaIn, ChannelIds: []uint32{2}})); err != nil || rm.Msg.Posts != 0 {
		t.Errorf("a room that is still a room keeps its posts: %v %v", rm, err)
	}
	if cl, err := c.ClearRoom(ctx, connect.NewRequest(&foundationv1.ClearRoomRequest{Actor: annaIn, ChannelId: 2})); err != nil || cl.Msg.Posts != 3 {
		t.Errorf("clear: %v %v", cl, err)
	}
	stats, _ := c.BoardStats(ctx, connect.NewRequest(&foundationv1.BoardStatsRequest{}))
	if len(stats.Msg.Channels) != 0 || stats.Msg.UsedBytes != 0 {
		t.Errorf("stats after clearing %v", stats.Msg)
	}
	// Maintenance: Write on the root; the largest file follows the setting.
	set := store.SettingsDefaults()
	set.MaxFileMb = 1
	if _, err := m.SetSettings(ctx, connect.NewRequest(&foundationv1.SetSettingsRequest{Actor: ben, Settings: set})); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("ben changes settings: %v", err)
	}
	if r, err := m.SetSettings(ctx, connect.NewRequest(&foundationv1.SetSettingsRequest{Actor: annaIn, Settings: set})); err != nil || r.Msg.Settings.MaxFileMb != 1 {
		t.Errorf("settings: %v %v", r, err)
	}
	set.MaxFileMb = 101
	if _, err := m.SetSettings(ctx, connect.NewRequest(&foundationv1.SetSettingsRequest{Actor: annaIn, Settings: set})); codeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("101 MB: %v", err)
	}
	g, _ := m.GetSettings(ctx, connect.NewRequest(&foundationv1.GetSettingsRequest{}))
	if g.Msg.Settings.MaxFileMb != 1 || g.Msg.Defaults.MaxFileMb != 10 {
		t.Errorf("get settings %v", g.Msg)
	}
}

func TestImportBoard(t *testing.T) {
	c, m, _ := boardClients(t)
	ctx := context.Background()
	set := store.SettingsDefaults()
	set.RetentionDays = 90
	req := &foundationv1.ImportBoardRequest{
		Posts: []*foundationv1.Post{
			{Id: "old-1", ChannelId: 2, Kind: foundationv1.PostKind_POST_KIND_TEXT, Text: "kept", Author: &foundationv1.Person{CertHash: "x", Name: "Xaver"},
				CreatedAtUnixMs: 100, UpdatedAtUnixMs: 200, UpdatedByName: "Yvonne", CopiedFrom: &foundationv1.CopiedFrom{RoomName: "Lab", AuthorName: "Zoe"},
				Reactions: []*foundationv1.Reaction{{Kind: "agree", Person: &foundationv1.Person{CertHash: "y", Name: "Yvonne"}}}},
			{Id: "old-2", ChannelId: 9, Kind: foundationv1.PostKind_POST_KIND_TEXT, Text: "in a gone room", Author: &foundationv1.Person{CertHash: "x", Name: "Xaver"}, CreatedAtUnixMs: 50, UpdatedAtUnixMs: 50},
		},
		Pins:           []*foundationv1.Pin{{PostId: "old-1", Title: "Top", PinnedByName: "Xaver", PinnedAtUnixMs: 300}},
		PinsChannelIds: []uint32{2},
		Gone:           []*foundationv1.ChannelStats{{ChannelId: 9, Gone: true, LastParent: 1, LastName: "Gone room", GoneAtUnixMs: 400}},
		Forgotten:      []*foundationv1.ForgottenProject{{Project: "ABC", ForgottenAtUnixMs: 500}},
		Settings:       set,
	}
	r, err := c.ImportBoard(ctx, connect.NewRequest(req))
	if err != nil || r.Msg.Posts != 2 {
		t.Fatalf("import: %v %v", r, err)
	}
	list, _ := c.ListPosts(ctx, connect.NewRequest(&foundationv1.ListPostsRequest{ChannelId: 2}))
	p := list.Msg.Posts[0]
	if p.CreatedAtUnixMs != 100 || p.UpdatedAtUnixMs != 200 || p.UpdatedByName != "Yvonne" || p.CopiedFrom.GetAuthorName() != "Zoe" || len(p.Reactions) != 1 || list.Msg.Pin.GetPinnedAtUnixMs() != 300 {
		t.Errorf("imported post %v, pin %v", p, list.Msg.Pin)
	}
	stats, _ := c.BoardStats(ctx, connect.NewRequest(&foundationv1.BoardStatsRequest{}))
	if len(stats.Msg.Channels) != 2 || !stats.Msg.Channels[1].Gone || stats.Msg.Channels[1].LastName != "Gone room" {
		t.Errorf("stats %v", stats.Msg.Channels)
	}
	src, _ := c.TicketSources(ctx, connect.NewRequest(&foundationv1.TicketSourcesRequest{}))
	if len(src.Msg.Forgotten) != 1 {
		t.Errorf("forgotten %v", src.Msg.Forgotten)
	}
	if g, _ := m.GetSettings(ctx, connect.NewRequest(&foundationv1.GetSettingsRequest{})); g.Msg.Settings.RetentionDays != 90 {
		t.Errorf("settings %v", g.Msg.Settings)
	}
	if _, err := c.ImportBoard(ctx, connect.NewRequest(req)); codeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("second import: %v", err)
	}
}
