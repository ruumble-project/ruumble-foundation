package voice

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

// Murmur's settings a node takes over: registerName, defaultchannel, users.

func TestServerNameDefaultChannelAndLimit(t *testing.T) {
	s, addr := startWith(t, func(c *Config) { c.Name = "TSO BSS"; c.DefaultChannel = 1; c.MaxUsers = 2 })
	a, _ := join(t, addr, "admin", adminCert(t))
	createAs(a, 0, "Lobby")
	a.channelState("Lobby", 0)

	// Bob arrives in the default channel and sees the server's name on the root.
	b := dial(t, addr)
	b.hello(1<<48|6<<32, "bob")
	var root mumbleproto.ChannelState
	proto.Unmarshal(b.until(wire.TypeChannelState), &root)
	if root.GetChannelId() != 0 || root.GetName() != "TSO BSS" {
		t.Errorf("root %v", &root)
	}
	var sync mumbleproto.ServerSync
	proto.Unmarshal(b.until(wire.TypeServerSync), &sync)
	var cfg mumbleproto.ServerConfig
	proto.Unmarshal(b.until(wire.TypeServerConfig), &cfg)
	if cfg.GetMaxUsers() != 2 {
		t.Errorf("server config %v", &cfg)
	}
	snap := liveUntil(t, s, func(snap *foundationv1.Snapshot) bool { return liveUser(snap, sync.GetSession()) != nil })
	if u := liveUser(snap, sync.GetSession()); u.ChannelId != 1 {
		t.Errorf("bob arrived in %d, want the default channel 1", u.ChannelId)
	}
	if snap.Server.Name != "TSO BSS" || snap.Channels[0].Name != "TSO BSS" {
		t.Errorf("name in the snapshot %v / %v", snap.Server, snap.Channels[0])
	}

	// A third person finds the server full.
	c := dial(t, addr)
	c.hello(1<<48|6<<32, "carol")
	var rej mumbleproto.Reject
	proto.Unmarshal(c.until(wire.TypeReject), &rej)
	if rej.GetType() != mumbleproto.Reject_ServerFull {
		t.Errorf("reject %v", &rej)
	}
}
