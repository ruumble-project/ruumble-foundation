package voice

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

// channelState waits for a ChannelState about a channel named name, or with id when name is empty.
func (c *client) channelState(name string, id uint32) *mumbleproto.ChannelState {
	c.t.Helper()
	for {
		var st mumbleproto.ChannelState
		if err := proto.Unmarshal(c.until(wire.TypeChannelState), &st); err != nil {
			c.t.Fatal(err)
		}
		if (name != "" && st.GetName() == name) || (name == "" && st.GetChannelId() == id) {
			return &st
		}
	}
}

func createAs(c *client, parent uint32, name string) {
	c.send(&mumbleproto.ChannelState{Parent: proto.Uint32(parent), Name: proto.String(name)})
}

func moveTo(c *client, channel uint32) {
	c.send(&mumbleproto.UserState{ChannelId: proto.Uint32(channel)})
}

// silent says whether c receives no voice for a moment.
func (c *client) silent(d time.Duration) bool {
	c.conn.SetReadDeadline(time.Now().Add(d))
	for {
		typ, _, err := wire.Read(c.conn)
		if err != nil {
			return true
		}
		if typ == wire.TypeUDPTunnel {
			return false
		}
	}
}

func TestAdminCreatesChannelOthersMayNot(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	b, _ := join(t, addr, "bob")
	createAs(b, 0, "Bobs room")
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(b.until(wire.TypePermissionDenied), &pd)
	if pd.GetType() != mumbleproto.PermissionDenied_Permission || pd.GetPermission() != permMakeChannel {
		t.Errorf("bob got %v", &pd)
	}
	createAs(a, 0, "Kitchen")
	for _, c := range []*client{a, b} {
		if st := c.channelState("Kitchen", 0); st.GetChannelId() != 1 || st.GetParent() != 0 {
			t.Errorf("got %v", st)
		}
	}
	// A refused command comes back with its reason.
	createAs(a, 0, "Kitchen")
	proto.Unmarshal(a.until(wire.TypePermissionDenied), &pd)
	if pd.GetType() != mumbleproto.PermissionDenied_Text || pd.GetReason() == "" {
		t.Errorf("second Kitchen: %v", &pd)
	}
}

func TestVoiceStaysInTheChannelAndReachesLinkedOnes(t *testing.T) {
	_, addr := start(t)
	a, sa := join(t, addr, "admin", adminCert(t))
	b, _ := join(t, addr, "bob")
	c, _ := join(t, addr, "carol")
	createAs(a, 0, "Kitchen") // 1
	b.channelState("Kitchen", 0)
	createAs(a, 0, "Hall") // 2
	b.channelState("Hall", 0)
	moveTo(a, 1)
	moveTo(c, 2)
	for {
		if st := b.userState(sa); st.GetChannelId() == 1 {
			break
		}
	}
	// bob in the root, carol in the hall: neither hears the kitchen.
	a.sendRaw(wire.TypeUDPTunnel, audio(1, targetNormal))
	if !b.silent(300*time.Millisecond) || !c.silent(300*time.Millisecond) {
		t.Fatal("voice left the kitchen")
	}
	// Linked to the hall, the kitchen reaches carol.
	a.send(&mumbleproto.ChannelState{ChannelId: proto.Uint32(1), LinksAdd: []uint32{2}})
	if st := c.channelState("", 1); len(st.Links) != 1 || st.Links[0] != 2 {
		t.Fatalf("links %v", st.Links)
	}
	a.sendRaw(wire.TypeUDPTunnel, audio(2, targetNormal))
	if got := readAudio(t, c); got.FrameNumber != 2 || got.SenderSession != sa {
		t.Errorf("carol got %+v", got)
	}
}

func TestRemovedChannelSendsItsUsersUp(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	b, sb := join(t, addr, "bob")
	createAs(a, 0, "Floor") // 1
	b.channelState("Floor", 0)
	createAs(a, 1, "Room") // 2
	b.channelState("Room", 0)
	moveTo(b, 2)
	for a.userState(sb).GetChannelId() != 2 {
	}
	a.send(&mumbleproto.ChannelRemove{ChannelId: proto.Uint32(1)})
	if st := a.userState(sb); st.GetChannelId() != 0 {
		t.Errorf("bob moved to %d, want the root", st.GetChannelId())
	}
	var rm mumbleproto.ChannelRemove
	proto.Unmarshal(a.until(wire.TypeChannelRemove), &rm)
	if rm.GetChannelId() != 2 {
		t.Errorf("first removed %d, want the room before its floor", rm.GetChannelId())
	}
}

func TestChannelsCrossNodesAndSurviveForNewClients(t *testing.T) {
	nodes := cluster(t, 3)
	a, sa := join(t, nodes[0].addr, "admin", adminCert(t))
	b, _ := join(t, nodes[1].addr, "bob")
	createAs(a, 0, "Kitchen")
	if st := b.channelState("Kitchen", 0); st.GetChannelId() != 1 {
		t.Fatalf("bob on node 2 got %v", st)
	}
	// Clients move only into channels they see; alice's node may apply the entry a moment after bob's.
	a.channelState("Kitchen", 0)
	moveTo(a, 1)
	for {
		if st := b.userState(sa); st.GetChannelId() == 1 {
			break
		}
	}
	// A client joining node 3 later gets the tree with the server's state.
	c, _ := join(t, nodes[2].addr, "carol")
	_ = c
	moveTo(b, 1)
	eventually(t, "bob in the kitchen on node 1", func() bool {
		nodes[0].srv.mu.Lock()
		defer nodes[0].srv.mu.Unlock()
		for _, r := range nodes[0].srv.remote {
			if r.s.Name == "bob" {
				return r.s.ChannelId == 1
			}
		}
		return false
	})
	a.sendRaw(wire.TypeUDPTunnel, audio(5, targetNormal))
	if got := readAudio(t, b); got.FrameNumber != 5 {
		t.Errorf("bob got frame %d", got.FrameNumber)
	}
}
