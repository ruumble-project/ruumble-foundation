package voice

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

func aclOf(c *client, ch uint32) *mumbleproto.ACL {
	c.t.Helper()
	c.send(&mumbleproto.ACL{ChannelId: proto.Uint32(ch), Query: proto.Bool(true)})
	var m mumbleproto.ACL
	if err := proto.Unmarshal(c.until(wire.TypeACL), &m); err != nil {
		c.t.Fatal(err)
	}
	return &m
}

func entry(group string, grant, deny uint32) *mumbleproto.ACL_ChanACL {
	return &mumbleproto.ACL_ChanACL{ApplyHere: proto.Bool(true), ApplySubs: proto.Bool(true), Group: proto.String(group), Grant: proto.Uint32(grant), Deny: proto.Uint32(deny)}
}

// perm asks for c's permissions in a channel and waits for the answer.
func (c *client) perm(ch uint32) uint32 {
	c.t.Helper()
	c.send(&mumbleproto.PermissionQuery{ChannelId: proto.Uint32(ch)})
	for {
		var q mumbleproto.PermissionQuery
		proto.Unmarshal(c.until(wire.TypePermissionQuery), &q)
		if q.GetChannelId() == ch && !q.GetFlush() {
			return q.GetPermissions()
		}
	}
}

func TestDefaultACLAndTheDialog(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	b, _ := join(t, addr, "bob")
	// An unregistered user gets the default set and SelfRegister on the root, with the Cached bit (8.1).
	if got := b.perm(0); got != 0x80B0E|acl.Cached {
		t.Errorf("bob on the root: %#x", got)
	}
	b.send(&mumbleproto.ACL{ChannelId: proto.Uint32(0), Query: proto.Bool(true)})
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(b.until(wire.TypePermissionDenied), &pd)
	if pd.GetPermission() != permWrite {
		t.Errorf("bob asking for the ACL: %v", &pd)
	}
	m := aclOf(a, 0)
	if len(m.Acls) != 3 || m.Acls[0].GetGroup() != "admin" || m.Acls[0].GetGrant() != acl.Write || len(m.Groups) != 1 || m.Groups[0].GetName() != "admin" {
		t.Errorf("root ACL %v", m)
	}
}

func TestEnterDeniedAndSpeakDenied(t *testing.T) {
	_, addr := start(t)
	a, sa := join(t, addr, "admin", adminCert(t))
	b, sb := join(t, addr, "bob")
	createAs(a, 0, "Office")
	createAs(a, 0, "Quiet")
	if office, quiet := b.channelState("Office", 0).GetChannelId(), b.channelState("Quiet", 0).GetChannelId(); office != 1 || quiet != 2 {
		t.Fatalf("office %d, quiet %d: a client's commands must keep their order", office, quiet)
	}
	a.send(&mumbleproto.ACL{ChannelId: proto.Uint32(1), InheritAcls: proto.Bool(true), Acls: []*mumbleproto.ACL_ChanACL{entry("all", 0, acl.Enter)}})
	a.send(&mumbleproto.ACL{ChannelId: proto.Uint32(2), InheritAcls: proto.Bool(true), Acls: []*mumbleproto.ACL_ChanACL{entry("all", 0, acl.Speak)}})
	// Bob learns he may not enter the office.
	for {
		var st mumbleproto.ChannelState
		proto.Unmarshal(b.until(wire.TypeChannelState), &st)
		if st.GetChannelId() == 1 && st.CanEnter != nil && !st.GetCanEnter() && st.GetIsEnterRestricted() {
			break
		}
	}
	moveTo(b, 1)
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(b.until(wire.TypePermissionDenied), &pd)
	if pd.GetPermission() != permEnter || pd.GetChannelId() != 1 {
		t.Errorf("moving into the office: %v", &pd)
	}
	// In the quiet room bob is suppressed and nobody hears him.
	moveTo(b, 2)
	for {
		if st := a.userState(sb); st.GetSuppress() {
			break
		}
	}
	moveTo(a, 2)
	for a.userState(sa).GetChannelId() != 2 {
	}
	b.sendRaw(wire.TypeUDPTunnel, audio(1, targetNormal))
	if !a.silent(300 * time.Millisecond) {
		t.Error("a suppressed user was heard")
	}
}

func TestCreatorOwnsItsChannelAndCannotLockItselfOut(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	ownerCert, otherCert := certFor(t, "owner"), certFor(t, "other")
	o, so := join(t, addr, "owner", ownerCert)
	registerSelf(o, so)
	p, sp := join(t, addr, "other", otherCert)
	registerSelf(p, sp)
	// Registered users may make channels once the root allows it.
	m := aclOf(a, 0)
	m.Query = proto.Bool(false)
	m.Acls = append(m.Acls, entry("auth", acl.MakeChannel, 0))
	a.send(m)
	for o.perm(0)&acl.MakeChannel == 0 {
	}
	createAs(o, 0, "Owners room")
	st := o.channelState("Owners room", 0)
	room := st.GetChannelId()
	// The owner has Write there through its admin group; the other user has not.
	if got := o.perm(room); got&acl.Write == 0 {
		t.Errorf("owner in its room: %#x", got)
	}
	if got := p.perm(room); got&acl.Write != 0 {
		t.Errorf("other in the owner's room: %#x", got)
	}
	// Setting an ACL without the admin group would take the owner's Write away: an entry keeps it (7.2, step 7).
	o.send(&mumbleproto.ACL{ChannelId: proto.Uint32(room), InheritAcls: proto.Bool(true)})
	deadline := time.Now().Add(2 * time.Second)
	for {
		m := aclOf(o, room)
		if len(m.Groups) == 1 && len(m.Groups[0].Add) == 0 && len(m.Acls) >= 1 {
			last := m.Acls[len(m.Acls)-1]
			if last.GetUserId() != 0 && last.GetGrant() == acl.Write|acl.Traverse && !last.GetApplySubs() {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no lock-out entry: %v", m)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := o.perm(room); got&acl.Write == 0 {
		t.Errorf("owner locked out: %#x", got)
	}
}

func TestMovingOthersNeedsMove(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	b, _ := join(t, addr, "bob")
	_, sc := join(t, addr, "carol")
	createAs(a, 0, "Office")
	b.channelState("Office", 0)
	b.send(&mumbleproto.UserState{Session: proto.Uint32(sc), ChannelId: proto.Uint32(1)})
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(b.until(wire.TypePermissionDenied), &pd)
	if pd.GetPermission() != permMove || pd.GetChannelId() != 0 {
		t.Errorf("bob moving carol: %v", &pd)
	}
}

func TestACLChangeReachesOtherNodes(t *testing.T) {
	nodes := cluster(t, 3)
	a, _ := join(t, nodes[0].addr, "admin", adminCert(t))
	b, _ := join(t, nodes[1].addr, "bob")
	createAs(a, 0, "Office")
	a.channelState("Office", 0)
	b.channelState("Office", 0)
	if got := b.perm(1); got&acl.Enter == 0 {
		t.Fatalf("bob before: %#x", got)
	}
	a.send(&mumbleproto.ACL{ChannelId: proto.Uint32(1), InheritAcls: proto.Bool(true), Acls: []*mumbleproto.ACL_ChanACL{entry("all", 0, acl.Enter)}})
	eventually(t, "bob on node 2 to lose Enter", func() bool { return b.perm(1)&acl.Enter == 0 })
}
