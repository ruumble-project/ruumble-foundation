package voice

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

func createTemp(c *client, parent uint32, name string) {
	c.send(&mumbleproto.ChannelState{Parent: proto.Uint32(parent), Name: proto.String(name), Temporary: proto.Bool(true)})
}

// removed waits for a ChannelRemove of ch.
func (c *client) removed(ch uint32, within time.Duration) bool {
	c.conn.SetReadDeadline(time.Now().Add(within))
	for {
		typ, body, err := wire.Read(c.conn)
		if err != nil {
			return false
		}
		if typ == wire.TypeChannelRemove {
			var rm mumbleproto.ChannelRemove
			proto.Unmarshal(body, &rm)
			if rm.GetChannelId() == ch {
				return true
			}
		}
	}
}

func TestTemporaryChannelTakesItsCreatorAndGoesWhenEmpty(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	rc := certFor(t, "rita")
	r, sr := join(t, addr, "rita", rc)
	registerSelf(r, sr)
	// Registered users may make temporary channels with the default ACL.
	createTemp(r, 0, "Huddle")
	st := a.channelState("Huddle", 0)
	if !st.GetTemporary() {
		t.Fatalf("not temporary: %v", st)
	}
	huddle := st.GetChannelId()
	for a.userState(sr).GetChannelId() != huddle {
	}
	// No channels below a temporary one.
	createTemp(r, huddle, "Inner")
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(r.until(wire.TypePermissionDenied), &pd)
	if pd.GetType() != mumbleproto.PermissionDenied_TemporaryChannel {
		t.Errorf("a channel below a temporary one: %v", &pd)
	}
	moveTo(r, 0)
	if !a.removed(huddle, 4*time.Second) {
		t.Error("the empty temporary channel stayed")
	}
}

func TestUserLimit(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	b, sb := join(t, addr, "bob")
	c, _ := join(t, addr, "carol")
	a.send(&mumbleproto.ChannelState{Parent: proto.Uint32(0), Name: proto.String("Booth"), MaxUsers: proto.Uint32(1)})
	booth := c.channelState("Booth", 0).GetChannelId()
	moveTo(b, booth)
	for c.userState(sb).GetChannelId() != booth {
	}
	moveTo(c, booth)
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(c.until(wire.TypePermissionDenied), &pd)
	if pd.GetType() != mumbleproto.PermissionDenied_ChannelFull {
		t.Errorf("carol into the full booth: %v", &pd)
	}
	// Write lifts the limit.
	moveTo(a, booth)
	for {
		var st mumbleproto.UserState
		proto.Unmarshal(a.until(wire.TypeUserState), &st)
		if st.GetChannelId() == booth && st.GetSession() != sb {
			break
		}
	}
}

func TestTemporaryChannelAcrossNodes(t *testing.T) {
	nodes := cluster(t, 3)
	rc := certFor(t, "rita")
	r, sr := join(t, nodes[0].addr, "rita", rc)
	registerSelf(r, sr)
	b, sb := join(t, nodes[1].addr, "bob")
	createTemp(r, 0, "Huddle")
	huddle := b.channelState("Huddle", 0).GetChannelId()
	for b.userState(sr).GetChannelId() != huddle {
	}
	moveTo(b, huddle)
	for r.userState(sb).GetChannelId() != huddle {
	}
	// Rita leaves; bob on another node is still in it, so it stays.
	moveTo(r, 0)
	if b.removed(huddle, 3*time.Second) {
		t.Fatal("removed while bob was in it")
	}
	moveTo(b, 0)
	if !b.removed(huddle, 4*time.Second) {
		t.Error("the empty temporary channel stayed")
	}
}
