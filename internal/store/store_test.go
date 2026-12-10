package store

import (
	"bytes"
	"net"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
)

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func create(parent uint32, name string) *storev1.Command {
	return &storev1.Command{Command: &storev1.Command_CreateChannel{CreateChannel: &storev1.CreateChannel{ParentId: parent, Name: name}}}
}

func update(u *storev1.UpdateChannel) *storev1.Command {
	return &storev1.Command{Command: &storev1.Command_UpdateChannel{UpdateChannel: u}}
}

func remove(id uint32) *storev1.Command {
	return &storev1.Command{Command: &storev1.Command_RemoveChannel{RemoveChannel: &storev1.RemoveChannel{ChannelId: id}}}
}

func mustApply(t *testing.T, s *Store, index uint64, c *storev1.Command) *storev1.Result {
	t.Helper()
	r, err := s.Apply(index, c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func names(t *testing.T, s *Store) []string {
	t.Helper()
	chs, err := s.Channels()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, c := range chs {
		out = append(out, c.Name)
	}
	return out
}

func TestRootAlwaysThere(t *testing.T) {
	s := open(t)
	if got := names(t, s); len(got) != 1 || got[0] != "Root" {
		t.Fatalf("channels %v", got)
	}
	if r := mustApply(t, s, 1, remove(Root)); r.Error == "" {
		t.Error("the root was removed")
	}
}

func TestCreateGivesTheNextNumberAndChecksNames(t *testing.T) {
	s := open(t)
	if r := mustApply(t, s, 1, create(Root, "Floor 1")); r.ChannelId != 1 || r.Error != "" {
		t.Fatalf("got %+v", r)
	}
	if r := mustApply(t, s, 2, create(1, "Kitchen")); r.ChannelId != 2 {
		t.Fatalf("got %+v", r)
	}
	if r := mustApply(t, s, 3, create(1, "Kitchen")); r.Error == "" {
		t.Error("a second Kitchen in the same place")
	}
	if r := mustApply(t, s, 4, create(9, "Nowhere")); r.Error == "" {
		t.Error("a channel in a channel that does not exist")
	}
	if r := mustApply(t, s, 5, create(Root, "  ")); r.Error == "" {
		t.Error("an empty name")
	}
	// Refused commands still consume their index.
	if s.Applied() != 5 {
		t.Errorf("applied %d", s.Applied())
	}
}

func TestAppliedEntriesAreSkipped(t *testing.T) {
	s := open(t)
	mustApply(t, s, 1, create(Root, "A"))
	if r := mustApply(t, s, 1, create(Root, "B")); r != nil {
		t.Errorf("index 1 applied twice: %+v", r)
	}
	if got := names(t, s); len(got) != 2 {
		t.Errorf("channels %v", got)
	}
}

func TestMoveRenameLinkAndNoCycles(t *testing.T) {
	s := open(t)
	mustApply(t, s, 1, create(Root, "A")) // 1
	mustApply(t, s, 2, create(1, "B"))    // 2
	mustApply(t, s, 3, create(Root, "C")) // 3
	if r := mustApply(t, s, 4, update(&storev1.UpdateChannel{ChannelId: 1, ParentId: proto.Uint32(2)})); r.Error == "" {
		t.Error("A moved below its own child")
	}
	mustApply(t, s, 5, update(&storev1.UpdateChannel{ChannelId: 2, ParentId: proto.Uint32(3), Name: proto.String("B2"), LinkAdd: []uint32{1}}))
	b, _ := s.Channel(2)
	a, _ := s.Channel(1)
	if b.Parent != 3 || b.Name != "B2" || len(b.Links) != 1 || b.Links[0] != 1 || len(a.Links) != 1 {
		t.Errorf("B %+v, A %+v", b, a)
	}
}

func TestRemoveTakesTheSubtreeAndItsLinks(t *testing.T) {
	s := open(t)
	mustApply(t, s, 1, create(Root, "A")) // 1
	mustApply(t, s, 2, create(1, "B"))    // 2
	mustApply(t, s, 3, create(Root, "C")) // 3
	mustApply(t, s, 4, update(&storev1.UpdateChannel{ChannelId: 2, LinkAdd: []uint32{3}}))
	var got Change
	s.Watch(func(c Change) { got = c })
	mustApply(t, s, 5, remove(1))
	if len(got.Removed) != 2 || got.Removed[0] != 2 || got.Removed[1] != 1 || got.MoveTo[2] != Root {
		t.Errorf("change %+v", got)
	}
	if len(got.Updated) != 1 || got.Updated[0].ID != 3 || len(got.Updated[0].Links) != 0 {
		t.Errorf("C after losing its link: %+v", got.Updated)
	}
	if n := names(t, s); len(n) != 2 {
		t.Errorf("channels %v", n)
	}
}

func TestSnapshotAndRestore(t *testing.T) {
	a := open(t)
	mustApply(t, a, 1, create(Root, "A"))
	mustApply(t, a, 2, create(1, "B"))
	var buf bytes.Buffer
	if err := a.Snapshot(&buf); err != nil {
		t.Fatal(err)
	}
	b := open(t)
	mustApply(t, b, 1, create(Root, "Other"))
	reset := false
	b.Watch(func(c Change) { reset = c.Reset })
	if err := b.Restore(&buf); err != nil {
		t.Fatal(err)
	}
	if got := names(t, b); len(got) != 3 || got[1] != "A" || got[2] != "B" || b.Applied() != 2 || !reset {
		t.Errorf("after restore: %v, applied %d, reset %v", got, b.Applied(), reset)
	}
}

func TestUnknownCommandStopsApplying(t *testing.T) {
	s := open(t)
	if _, err := s.Apply(1, &storev1.Command{}); err == nil {
		t.Fatal("an unknown command was applied")
	}
	if s.Applied() != 0 {
		t.Errorf("applied %d", s.Applied())
	}
}

func TestRepeatedCommandAppliedOnce(t *testing.T) {
	s := open(t)
	c := create(Root, "Kitchen")
	c.Id = []byte("0123456789abcdef")
	first := mustApply(t, s, 1, c)
	again := mustApply(t, s, 2, c)
	if again.ChannelId != first.ChannelId || again.Error != "" {
		t.Errorf("repeat got %+v, first %+v", again, first)
	}
	if got := names(t, s); len(got) != 2 || s.Applied() != 2 {
		t.Errorf("channels %v, applied %d", got, s.Applied())
	}
}

func reg(hash, name string) *storev1.Command {
	return &storev1.Command{Command: &storev1.Command_RegisterUser{RegisterUser: &storev1.RegisterUser{CertHash: hash, Name: name}}}
}

func TestRegisteredUsers(t *testing.T) {
	s := open(t)
	if r := mustApply(t, s, 1, reg("aa", "Alice")); r.UserId != 1 || r.Error != "" {
		t.Fatalf("got %+v", r)
	}
	if r := mustApply(t, s, 2, reg("bb", "alice")); r.Error == "" {
		t.Error("the same name in another case was registered twice")
	}
	if r := mustApply(t, s, 3, reg("aa", "Other")); r.Error == "" {
		t.Error("a certificate was registered twice")
	}
	if r := mustApply(t, s, 4, reg("", "Nobody")); r.Error == "" {
		t.Error("a client without certificate was registered")
	}
	mustApply(t, s, 5, &storev1.Command{Command: &storev1.Command_UpdateUser{UpdateUser: &storev1.UpdateUser{UserId: 1, Comment: proto.String("hi"), LastChannel: proto.Uint32(3)}}})
	if u, ok := s.UserByName("ALICE"); !ok || u.CertHash != "aa" || u.Comment != "hi" || u.LastChannel != 3 {
		t.Errorf("by name: %+v, %v", u, ok)
	}
	if u, ok := s.UserByCert("aa"); !ok || u.ID != 1 {
		t.Errorf("by cert: %+v", u)
	}
	var got Change
	s.Watch(func(c Change) { got = c })
	mustApply(t, s, 6, &storev1.Command{Command: &storev1.Command_UnregisterUser{UnregisterUser: &storev1.UnregisterUser{UserId: 1}}})
	if _, ok := s.UserByID(1); ok || len(got.UsersRemoved) != 1 {
		t.Errorf("still registered, change %+v", got)
	}
}

func TestBans(t *testing.T) {
	s := open(t)
	net10 := net.ParseIP("10.1.0.0").To16()
	mustApply(t, s, 1, &storev1.Command{Command: &storev1.Command_SetBans{SetBans: &storev1.SetBans{Bans: []*storev1.Ban{
		{Address: net10, Mask: 96 + 16, Reason: "the 10.1 net", StartUnixMs: 1000},
		{CertHash: "cc", Reason: "for a minute", StartUnixMs: 1000, Duration: 60},
	}}}})
	if r := mustApply(t, s, 2, &storev1.Command{Command: &storev1.Command_AddBan{AddBan: &storev1.AddBan{Ban: &storev1.Ban{Reason: "nothing"}}}}); r.Error == "" {
		t.Error("a ban without address or certificate")
	}
	bans, _ := s.Bans()
	if len(bans) != 2 {
		t.Fatalf("%d bans", len(bans))
	}
	if b, ok := Banned(bans, "", net.ParseIP("10.1.200.3"), 5000); !ok || b.Reason != "the 10.1 net" {
		t.Errorf("10.1.200.3: %v %v", b, ok)
	}
	if _, ok := Banned(bans, "", net.ParseIP("10.2.0.1"), 5000); ok {
		t.Error("10.2.0.1 banned")
	}
	if _, ok := Banned(bans, "cc", net.ParseIP("192.0.2.1"), 30000); !ok {
		t.Error("certificate not banned within the minute")
	}
	if _, ok := Banned(bans, "cc", net.ParseIP("192.0.2.1"), 62000); ok {
		t.Error("certificate still banned after the minute")
	}
}

func TestACLInTheStore(t *testing.T) {
	s := open(t)
	// A fresh store has the default root (spec/rules/mumble-acl.md 10.1).
	tr, err := s.Tree()
	if err != nil {
		t.Fatal(err)
	}
	if got := tr.Effective(acl.User{ID: acl.NoUser}, 0); got != 0x80B0E {
		t.Errorf("unregistered on a fresh root: %#x", got)
	}
	mustApply(t, s, 1, reg("aa", "Alice")) // user 1
	// A channel made by alice gets her admin group: with the default root she has Write there.
	mustApply(t, s, 2, &storev1.Command{Command: &storev1.Command_CreateChannel{CreateChannel: &storev1.CreateChannel{ParentId: 0, Name: "Kitchen", AdminUserId: proto.Uint32(1)}}})
	tr, _ = s.Tree()
	if got := tr.Effective(acl.User{ID: 1}, 1); got != 0xFFF {
		t.Errorf("alice in her kitchen: %#x", got)
	}
	// SetACL drops ids that are not registered users, keeps the rest in order.
	mustApply(t, s, 3, &storev1.Command{Command: &storev1.Command_SetAcl{SetAcl: &storev1.SetACL{
		ChannelId: 1, InheritAcls: true,
		Groups: []*storev1.ACLGroup{{Name: "cooks", Inherit: true, Inheritable: true, Add: []uint32{1, 99}}},
		Acls: []*storev1.ACLEntry{
			{ApplyHere: true, ApplySubs: true, UserId: -1, Group: "all", Deny: acl.Speak},
			{ApplyHere: true, ApplySubs: true, UserId: -1, Group: "cooks", Grant: acl.Speak},
			{ApplyHere: true, UserId: 99, Grant: acl.Write},
		},
	}}})
	tr, _ = s.Tree()
	if n := len(tr[1].ACL); n != 2 {
		t.Errorf("%d entries, want the one for user 99 dropped", n)
	}
	if g := tr[1].Groups["cooks"]; len(g.Add) != 1 || g.Add[0] != 1 {
		t.Errorf("cooks %+v", g)
	}
	if tr.Effective(acl.User{ID: acl.NoUser}, 1)&acl.Speak != 0 || tr.Effective(acl.User{ID: 1}, 1)&acl.Speak == 0 {
		t.Error("speak in the kitchen should be for cooks only")
	}
	// Unregistering takes the user out of every group and entry.
	mustApply(t, s, 4, &storev1.Command{Command: &storev1.Command_UnregisterUser{UnregisterUser: &storev1.UnregisterUser{UserId: 1}}})
	tr, _ = s.Tree()
	if g := tr[1].Groups["cooks"]; len(g.Add) != 0 || len(tr[1].Groups["admin"].Add) != 0 {
		t.Errorf("after unregistering: cooks %+v, admin %+v", g, tr[1].Groups["admin"])
	}
}
