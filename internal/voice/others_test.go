package voice

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

func TestAdminMovesAndMutesOthersOthersMayNot(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	b, sb := join(t, addr, "bob")
	c, sc := join(t, addr, "carol")
	// Carol may not mute bob.
	c.send(&mumbleproto.UserState{Session: proto.Uint32(sb), Mute: proto.Bool(true)})
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(c.until(wire.TypePermissionDenied), &pd)
	if pd.GetPermission() != permMuteDeafen {
		t.Errorf("carol got %v", &pd)
	}
	a.send(&mumbleproto.UserState{Session: proto.Uint32(sb), Mute: proto.Bool(true)})
	for {
		if st := c.userState(sb); st.GetMute() {
			break
		}
	}
	b.sendRaw(wire.TypeUDPTunnel, audio(1, targetNormal))
	if !c.silent(300 * time.Millisecond) {
		t.Error("a muted user was heard")
	}
	// Deafened, carol hears nobody.
	a.send(&mumbleproto.UserState{Session: proto.Uint32(sc), Deaf: proto.Bool(true)})
	for {
		if st := b.userState(sc); st.GetDeaf() && st.GetMute() {
			break
		}
	}
	a.sendRaw(wire.TypeUDPTunnel, audio(2, targetNormal))
	if !c.silent(300 * time.Millisecond) {
		t.Error("a deafened user heard voice")
	}
	createAs(a, 0, "Kitchen")
	b.channelState("Kitchen", 0)
	a.send(&mumbleproto.UserState{Session: proto.Uint32(sb), ChannelId: proto.Uint32(1)})
	for {
		if st := b.userState(sb); st.GetChannelId() == 1 {
			break
		}
	}
}

func TestKickAndBan(t *testing.T) {
	_, addr := start(t)
	a, sa := join(t, addr, "admin", adminCert(t))
	bobCert := certFor(t, "bob")
	b, sb := join(t, addr, "bob", bobCert)
	c, _ := join(t, addr, "carol")
	a.send(&mumbleproto.UserRemove{Session: proto.Uint32(sb), Reason: proto.String("too loud")})
	var rm mumbleproto.UserRemove
	proto.Unmarshal(b.until(wire.TypeUserRemove), &rm)
	if rm.GetSession() != sb || rm.GetReason() != "too loud" || rm.GetActor() != sa {
		t.Errorf("bob was told %v", &rm)
	}
	proto.Unmarshal(c.until(wire.TypeUserRemove), &rm)
	if rm.GetSession() != sb || rm.GetActor() != sa {
		t.Errorf("carol was told %v", &rm)
	}
	// Kicked, not banned: bob comes back.
	_, sb = join(t, addr, "bob", bobCert)
	a.send(&mumbleproto.UserRemove{Session: proto.Uint32(sb), Reason: proto.String("enough"), Ban: proto.Bool(true)})
	eventually(t, "the ban to be stored", func() bool {
		a.send(&mumbleproto.BanList{Query: proto.Bool(true)})
		var l mumbleproto.BanList
		proto.Unmarshal(a.until(wire.TypeBanList), &l)
		return len(l.Bans) == 1 && l.Bans[0].GetHash() != "" && l.Bans[0].GetReason() == "enough"
	})
	if r := rejected(t, addr, "bob", bobCert); r.GetType() != mumbleproto.Reject_None {
		t.Errorf("banned bob got %v", r.GetType())
	}
	// Carol connects from the same address (localhost) and is banned too: Mumble bans the address with the
	// certificate. Clearing the list lets both in again.
	a.send(&mumbleproto.BanList{})
	eventually(t, "the list to be empty", func() bool {
		a.send(&mumbleproto.BanList{Query: proto.Bool(true)})
		var l mumbleproto.BanList
		proto.Unmarshal(a.until(wire.TypeBanList), &l)
		return len(l.Bans) == 0
	})
	join(t, addr, "bob", bobCert)
}

func TestMoveAndKickAcrossNodes(t *testing.T) {
	nodes := cluster(t, 3)
	a, sa := join(t, nodes[0].addr, "admin", adminCert(t))
	b, sb := join(t, nodes[1].addr, "bob")
	c, _ := join(t, nodes[2].addr, "carol")
	eventually(t, "every node to know everyone", func() bool {
		return nodes[0].srv.Remote() == 2 && nodes[1].srv.Remote() == 2 && nodes[2].srv.Remote() == 2
	})
	createAs(a, 0, "Kitchen")
	a.channelState("Kitchen", 0)
	b.channelState("Kitchen", 0)
	c.channelState("Kitchen", 0)
	a.send(&mumbleproto.UserState{Session: proto.Uint32(sb), ChannelId: proto.Uint32(1)})
	for {
		if st := c.userState(sb); st.GetChannelId() == 1 {
			if st.GetActor() != sa {
				t.Errorf("actor %d, want the admin %d", st.GetActor(), sa)
			}
			break
		}
	}
	a.send(&mumbleproto.UserRemove{Session: proto.Uint32(sb), Reason: proto.String("bye")})
	var rm mumbleproto.UserRemove
	proto.Unmarshal(b.until(wire.TypeUserRemove), &rm)
	if rm.GetReason() != "bye" {
		t.Errorf("bob was told %v", &rm)
	}
	eventually(t, "bob gone on node 3", func() bool { return nodes[2].srv.Remote() == 1 })
}
