package voice

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
)

// liveUntil waits until the live state satisfies ok, waking on every change signal.
func liveUntil(t *testing.T, s *Server, ok func(*foundationv1.Snapshot) bool) *foundationv1.Snapshot {
	t.Helper()
	changes, stop := s.LiveChanges()
	defer stop()
	deadline := time.After(3 * time.Second)
	for {
		snap := s.Live()
		if ok(snap) {
			return snap
		}
		select {
		case <-changes:
		case <-time.After(100 * time.Millisecond):
		case <-deadline:
			t.Fatalf("live state never got there: %v", snap)
		}
	}
}

func liveUser(snap *foundationv1.Snapshot, session uint32) *foundationv1.User {
	for _, u := range snap.Users {
		if u.Session == session {
			return u
		}
	}
	return nil
}

func TestLiveStateWithPermissions(t *testing.T) {
	s, addr := start(t)
	a, sa := join(t, addr, "admin", adminCert(t))
	b, sb := join(t, addr, "bob")
	createAs(a, 0, "Office")
	b.channelState("Office", 0)
	a.send(&mumbleproto.ACL{ChannelId: proto.Uint32(1), InheritAcls: proto.Bool(true), Acls: []*mumbleproto.ACL_ChanACL{entry("all", 0, acl.Enter|acl.Listen)}})
	b.send(&mumbleproto.UserState{SelfMute: proto.Bool(true)})

	snap := liveUntil(t, s, func(snap *foundationv1.Snapshot) bool {
		bob := liveUser(snap, sb)
		return bob != nil && bob.SelfMute && slices.Contains(bob.Permissions.EnterDenied, 1)
	})
	if snap.Server.Name != "Root" || len(snap.Channels) != 2 || snap.Channels[0].Parent != nil || snap.Channels[1].GetParent() != 0 || snap.Channels[1].Name != "Office" {
		t.Errorf("channels %v, server %v", snap.Channels, snap.Server)
	}
	bob := liveUser(snap, sb)
	if bob.Name != "bob" || bob.ChannelId != 0 || bob.UserId != nil || len(bob.Address) != 16 || bob.Node != 1 || bob.IdleMinutes != 0 {
		t.Errorf("bob %v", bob)
	}
	if !slices.Equal(bob.Permissions.EnterDenied, []uint32{1}) || !slices.Equal(bob.Permissions.ListenDenied, []uint32{1}) || bob.Permissions.WriteRoot || len(bob.Permissions.WriteGranted) != 0 {
		t.Errorf("bob's permissions %v", bob.Permissions)
	}
	admin := liveUser(snap, sa)
	if admin.CertHash != adminHash(t) || !admin.Permissions.WriteRoot || !slices.Equal(admin.Permissions.WriteGranted, []uint32{0, 1}) || len(admin.Permissions.EnterDenied) != 0 {
		t.Errorf("admin %v", admin)
	}

	// Leaving is seen.
	b.conn.Close()
	liveUntil(t, s, func(snap *foundationv1.Snapshot) bool { return liveUser(snap, sb) == nil })
}

func TestLiveStateOfOtherNodes(t *testing.T) {
	nodes := cluster(t, 2)
	_, sb := join(t, nodes[1].addr, "bob")
	snap := liveUntil(t, nodes[0].srv, func(snap *foundationv1.Snapshot) bool { return liveUser(snap, sb) != nil })
	if bob := liveUser(snap, sb); bob.Node != 2 || bob.Name != "bob" || bob.Permissions == nil {
		t.Errorf("bob from node 2: %v", bob)
	}
}

func TestLiveStatusAndItsExpiry(t *testing.T) {
	s, addr := start(t)
	_, sa := join(t, addr, "admin", adminCert(t))
	_, sb := join(t, addr, "bob")
	// Set a minute before less 300 ms: it expires 300 ms from now, and the snapshot follows without being asked.
	cmd := &storev1.Command{
		ProposedAtUnixMs: time.Now().Add(-time.Minute + 300*time.Millisecond).UnixMilli(),
		Actor:            &storev1.Actor{CertHash: adminHash(t)},
		Command:          &storev1.Command_SetStatus{SetStatus: &storev1.SetStatus{Text: "Lunch", Minutes: proto.Uint32(1)}},
	}
	if res, err := s.cfg.State.Propose(context.Background(), cmd); err != nil || res.Error != "" {
		t.Fatal(res, err)
	}
	snap := liveUntil(t, s, func(snap *foundationv1.Snapshot) bool { return liveUser(snap, sa).GetStatus() != nil })
	if st := liveUser(snap, sa).Status; st.Text != "Lunch" || st.GetUntilUnixMs() != cmd.ProposedAtUnixMs+60_000 {
		t.Errorf("status %v", st)
	}
	if liveUser(snap, sb).Status != nil {
		t.Errorf("bob has no status, got %v", liveUser(snap, sb).Status)
	}
	start := time.Now()
	changes, stop := s.LiveChanges()
	defer stop()
	select {
	case <-changes:
	case <-time.After(2 * time.Second):
		t.Fatal("no change signal when the status expired")
	}
	if liveUser(s.Live(), sa).Status != nil || time.Since(start) > time.Second {
		t.Errorf("after expiry %v, %v", liveUser(s.Live(), sa).Status, time.Since(start))
	}
}

// Equipment comes with the snapshot, and SessionWrite answers the API's permission check from the live state.
func TestLiveEquipmentAndSessionWrite(t *testing.T) {
	s, addr := start(t)
	a, sa := join(t, addr, "admin", adminCert(t))
	_, sb := join(t, addr, "bob")
	createAs(a, 0, "Floor")
	a.channelState("Floor", 0)
	cmd := &storev1.Command{Command: &storev1.Command_SetEquipment{SetEquipment: &storev1.SetEquipment{ChannelId: 1,
		Equipment: &storev1.Equipment{Taskboard: true, WaveMinutes: 15, ClearDays: 1}}}}
	if res, err := s.cfg.State.Propose(context.Background(), cmd); err != nil || res.Error != "" {
		t.Fatal(res, err)
	}
	snap := liveUntil(t, s, func(snap *foundationv1.Snapshot) bool { return len(snap.Equipment) == 1 })
	if e := snap.Equipment[0]; e.ChannelId != 1 || !e.Equipment.Taskboard || e.Equipment.Binders || e.Equipment.WaveMinutes != 15 {
		t.Errorf("equipment %v", e)
	}
	if !s.SessionWrite(adminHash(t), sa, 1) {
		t.Error("the admin has Write")
	}
	if s.SessionWrite(adminHash(t), sb, 1) || s.SessionWrite("", sb, 1) {
		t.Error("bob's session is not the admin's, and bob has no Write")
	}
}

// Keys of paired browsers come with the snapshot, and a revoked key leaves it.
func TestLiveKeys(t *testing.T) {
	s, _ := start(t)
	hash := strings.Repeat("ab", 32)
	propose := func(cmd *storev1.Command) {
		t.Helper()
		if res, err := s.cfg.State.Propose(context.Background(), cmd); err != nil || res.Error != "" {
			t.Fatal(res, err)
		}
	}
	propose(&storev1.Command{Command: &storev1.Command_KeyIssue{KeyIssue: &storev1.KeyIssue{TokenSha256: hash, CertHash: strings.Repeat("c", 40), Name: "carla"}}})
	snap := liveUntil(t, s, func(snap *foundationv1.Snapshot) bool { return len(snap.Keys) == 1 })
	if k := snap.Keys[0]; k.TokenSha256 != hash || k.Name != "carla" {
		t.Errorf("key %v", k)
	}
	propose(&storev1.Command{Command: &storev1.Command_KeyRevoke{KeyRevoke: &storev1.KeyRevoke{TokenSha256: hash}}})
	liveUntil(t, s, func(snap *foundationv1.Snapshot) bool { return len(snap.Keys) == 0 })
}

// Task board requests come with the snapshot; their events go to the event watchers right away.
func TestLiveTasksAndEvents(t *testing.T) {
	s, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	createAs(a, 0, "Floor")
	a.channelState("Floor", 0)
	events, stop := s.TaskEvents()
	defer stop()
	for _, cmd := range []*storev1.Command{
		{Command: &storev1.Command_SetEquipment{SetEquipment: &storev1.SetEquipment{ChannelId: 1, Equipment: &storev1.Equipment{Taskboard: true, WaveMinutes: 30, ClearDays: 7}}}},
		{Command: &storev1.Command_TaskAsk{TaskAsk: &storev1.TaskAsk{Request: &foundationv1.TaskRequest{Id: "r1", ChannelId: 1, Text: "Help", Asker: &foundationv1.Person{CertHash: adminHash(t), Name: "admin"}}}}},
	} {
		if res, err := s.cfg.State.Propose(context.Background(), cmd); err != nil || res.Error != "" {
			t.Fatal(res, err)
		}
	}
	select {
	case e := <-events:
		if e.Kind != foundationv1.TaskEventKind_TASK_EVENT_KIND_ASKED || e.RequestId != "r1" || e.By.GetName() != "admin" {
			t.Errorf("event %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no event")
	}
	snap := liveUntil(t, s, func(snap *foundationv1.Snapshot) bool { return len(snap.TaskRequests) == 1 })
	if r := snap.TaskRequests[0]; r.Id != "r1" || r.State != foundationv1.TaskState_TASK_STATE_OPEN {
		t.Errorf("request %v", r)
	}
}
