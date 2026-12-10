package voice

import (
	"testing"
	"time"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

func TestListeningHearsAChannelWithTheListenContext(t *testing.T) {
	_, addr := start(t)
	a, sa := join(t, addr, "admin", adminCert(t))
	b, sb := join(t, addr, "bob")
	createAs(a, 0, "Kitchen") // 1
	b.channelState("Kitchen", 0)
	moveTo(a, 1)
	for b.userState(sa).GetChannelId() != 1 {
	}
	b.send(&mumbleproto.UserState{ListeningChannelAdd: []uint32{1}})
	for {
		if st := a.userState(sb); len(st.ListeningChannelAdd) == 1 && st.ListeningChannelAdd[0] == 1 {
			break
		}
	}
	a.sendRaw(wire.TypeUDPTunnel, audio(3, targetNormal))
	if got := readAudio(t, b); got.FrameNumber != 3 || got.GetContext() != contextListen {
		t.Errorf("bob got frame %d with context %d", got.FrameNumber, got.GetContext())
	}
	b.send(&mumbleproto.UserState{ListeningChannelRemove: []uint32{1}})
	for {
		if st := a.userState(sb); len(st.ListeningChannelRemove) == 1 {
			break
		}
	}
	a.sendRaw(wire.TypeUDPTunnel, audio(4, targetNormal))
	if !b.silent(300 * time.Millisecond) {
		t.Error("bob still hears the kitchen")
	}
}

func TestListeningAcrossNodes(t *testing.T) {
	nodes := cluster(t, 3)
	a, sa := join(t, nodes[0].addr, "admin", adminCert(t))
	b, sb := join(t, nodes[1].addr, "bob")
	c, _ := join(t, nodes[2].addr, "carol")
	createAs(a, 0, "Kitchen")
	a.channelState("Kitchen", 0)
	b.channelState("Kitchen", 0)
	c.channelState("Kitchen", 0)
	moveTo(a, 1)
	for b.userState(sa).GetChannelId() != 1 {
	}
	b.send(&mumbleproto.UserState{ListeningChannelAdd: []uint32{1}})
	for {
		if st := c.userState(sb); len(st.ListeningChannelAdd) == 1 {
			break
		}
	}
	a.sendRaw(wire.TypeUDPTunnel, audio(9, targetNormal))
	if got := readAudio(t, b); got.FrameNumber != 9 || got.GetContext() != contextListen {
		t.Errorf("bob on node 2 got frame %d with context %d", got.FrameNumber, got.GetContext())
	}
	if !c.silent(300 * time.Millisecond) {
		t.Error("carol, neither in nor listening, heard the kitchen")
	}
	b.send(&mumbleproto.UserState{ListeningChannelRemove: []uint32{1}})
	for {
		if st := c.userState(sb); len(st.ListeningChannelRemove) == 1 && st.ListeningChannelRemove[0] == 1 {
			break
		}
	}
}
