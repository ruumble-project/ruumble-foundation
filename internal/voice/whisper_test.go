package voice

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

func setTarget(c *client, id uint32, targets ...*mumbleproto.VoiceTarget_Target) {
	c.send(&mumbleproto.VoiceTarget{Id: proto.Uint32(id), Targets: targets})
}

func TestWhisperToAUserAndShoutToAChannel(t *testing.T) {
	_, addr := start(t)
	a, sa := join(t, addr, "admin", adminCert(t))
	b, sb := join(t, addr, "bob")
	c, sc := join(t, addr, "carol")
	createAs(a, 0, "Kitchen") // 1
	c.channelState("Kitchen", 0)
	moveTo(c, 1)
	for a.userState(sc).GetChannelId() != 1 {
	}
	// Bob whispers to carol only.
	setTarget(b, 1, &mumbleproto.VoiceTarget_Target{Session: []uint32{sc}})
	b.sendRaw(wire.TypeUDPTunnel, audio(1, 1))
	if got := readAudio(t, c); got.FrameNumber != 1 || got.GetContext() != contextWhisper || got.SenderSession != sb {
		t.Errorf("carol got %+v", got)
	}
	if !a.silent(300 * time.Millisecond) {
		t.Error("alice heard a whisper to carol")
	}
	// Alice shouts into the kitchen from the root.
	setTarget(a, 2, &mumbleproto.VoiceTarget_Target{ChannelId: proto.Uint32(1)})
	a.sendRaw(wire.TypeUDPTunnel, audio(2, 2))
	if got := readAudio(t, c); got.FrameNumber != 2 || got.GetContext() != contextShout || got.SenderSession != sa {
		t.Errorf("carol got %+v", got)
	}
	if !b.silent(300 * time.Millisecond) {
		t.Error("bob in the root heard a shout into the kitchen")
	}
}

func TestWhisperNeedsWhisperInTheChannel(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	b, _ := join(t, addr, "bob")
	c, sc := join(t, addr, "carol")
	createAs(a, 0, "Library") // 1
	c.channelState("Library", 0)
	a.send(&mumbleproto.ACL{ChannelId: proto.Uint32(1), InheritAcls: proto.Bool(true), Acls: []*mumbleproto.ACL_ChanACL{entry("all", 0, acl.Whisper)}})
	moveTo(c, 1)
	for a.userState(sc).GetChannelId() != 1 {
	}
	eventually(t, "the library's ACL", func() bool { return b.perm(1)&acl.Whisper == 0 })
	setTarget(b, 1, &mumbleproto.VoiceTarget_Target{Session: []uint32{sc}}, &mumbleproto.VoiceTarget_Target{ChannelId: proto.Uint32(1)})
	b.sendRaw(wire.TypeUDPTunnel, audio(3, 1))
	if !c.silent(300 * time.Millisecond) {
		t.Error("carol heard a whisper into a channel without Whisper")
	}
}

func TestShoutWithAGroupAcrossNodes(t *testing.T) {
	nodes := cluster(t, 3)
	a, _ := join(t, nodes[0].addr, "admin", adminCert(t))
	bobCert := certFor(t, "bob")
	b, sb := join(t, nodes[1].addr, "bob", bobCert)
	registerSelf(b, sb)
	c, sc := join(t, nodes[2].addr, "carol")
	eventually(t, "every node to know everyone", func() bool {
		return nodes[0].srv.Remote() == 2 && nodes[1].srv.Remote() == 2 && nodes[2].srv.Remote() == 2
	})
	// A shout to the root for registered users only: bob (registered, node 2) hears it, carol (not, node 3) does not.
	setTarget(a, 5, &mumbleproto.VoiceTarget_Target{ChannelId: proto.Uint32(0), Group: proto.String("auth")})
	a.sendRaw(wire.TypeUDPTunnel, audio(7, 5))
	if got := readAudio(t, b); got.FrameNumber != 7 || got.GetContext() != contextShout {
		t.Errorf("bob got %+v", got)
	}
	if !c.silent(300 * time.Millisecond) {
		t.Error("carol, not registered, heard a shout to auth")
	}
	// And a whisper to carol on node 3.
	setTarget(a, 6, &mumbleproto.VoiceTarget_Target{Session: []uint32{sc}})
	a.sendRaw(wire.TypeUDPTunnel, audio(8, 6))
	if got := readAudio(t, c); got.FrameNumber != 8 || got.GetContext() != contextWhisper {
		t.Errorf("carol got %+v", got)
	}
}
