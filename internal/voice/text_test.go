package voice

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

func (c *client) text() *mumbleproto.TextMessage {
	c.t.Helper()
	var m mumbleproto.TextMessage
	if err := proto.Unmarshal(c.until(wire.TypeTextMessage), &m); err != nil {
		c.t.Fatal(err)
	}
	return &m
}

// noText says whether c receives no text for a moment.
func (c *client) noText(d time.Duration) bool {
	c.conn.SetReadDeadline(time.Now().Add(d))
	for {
		typ, _, err := wire.Read(c.conn)
		if err != nil {
			return true
		}
		if typ == wire.TypeTextMessage {
			return false
		}
	}
}

func TestTextToChannelAndPrivate(t *testing.T) {
	_, addr := start(t)
	a, sa := join(t, addr, "admin", adminCert(t))
	b, sb := join(t, addr, "bob")
	c, sc := join(t, addr, "carol")
	createAs(a, 0, "Kitchen")
	c.channelState("Kitchen", 0)
	moveTo(c, 1)
	for a.userState(sc).GetChannelId() != 1 {
	}

	a.send(&mumbleproto.TextMessage{ChannelId: []uint32{0}, Message: proto.String("hello root")})
	if m := b.text(); m.GetActor() != sa || m.GetMessage() != "hello root" || len(m.ChannelId) != 1 || m.ChannelId[0] != 0 {
		t.Errorf("bob got %v", m)
	}
	if !c.noText(300 * time.Millisecond) {
		t.Error("carol in the kitchen got a message to the root")
	}
	// A tree reaches the channels below too.
	a.send(&mumbleproto.TextMessage{TreeId: []uint32{0}, Message: proto.String("everyone")})
	if m := c.text(); m.GetMessage() != "everyone" || m.ChannelId[0] != 1 {
		t.Errorf("carol got %v", m)
	}
	a.send(&mumbleproto.TextMessage{Session: []uint32{sb}, Message: proto.String("just you")})
	for {
		if m := b.text(); m.GetMessage() == "just you" {
			if len(m.Session) != 1 || m.Session[0] != sb {
				t.Errorf("private message %v", m)
			}
			break
		}
	}
	a.send(&mumbleproto.TextMessage{ChannelId: []uint32{0}, Message: proto.String(strings.Repeat("x", maxText+1))})
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(a.until(wire.TypePermissionDenied), &pd)
	if pd.GetType() != mumbleproto.PermissionDenied_TextTooLong {
		t.Errorf("too long: %v", &pd)
	}
}

func TestTextCrossesNodes(t *testing.T) {
	nodes := cluster(t, 3)
	a, sa := join(t, nodes[0].addr, "alice")
	b, sb := join(t, nodes[1].addr, "bob")
	c, _ := join(t, nodes[2].addr, "carol")
	eventually(t, "every node to know everyone", func() bool {
		return nodes[0].srv.Remote() == 2 && nodes[1].srv.Remote() == 2 && nodes[2].srv.Remote() == 2
	})
	a.send(&mumbleproto.TextMessage{ChannelId: []uint32{0}, Message: proto.String("hi all")})
	for _, l := range []*client{b, c} {
		if m := l.text(); m.GetActor() != sa || m.GetMessage() != "hi all" {
			t.Errorf("got %v", m)
		}
	}
	a.send(&mumbleproto.TextMessage{Session: []uint32{sb}, Message: proto.String("psst")})
	if m := b.text(); m.GetMessage() != "psst" || len(m.Session) != 1 {
		t.Errorf("bob got %v", m)
	}
	if !c.noText(300 * time.Millisecond) {
		t.Error("carol got bob's private message")
	}
}
