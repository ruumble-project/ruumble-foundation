package voice

import (
	"crypto/tls"
	"testing"
	"time"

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

// The server password: only people who are not registered give it (spec/rules/mumble-server-password.md).
func TestServerPassword(t *testing.T) {
	_, addr := startWith(t, func(c *Config) { c.Password = "s3cret" })
	var session uint32
	try := func(name, password string, cert ...tls.Certificate) (*mumbleproto.Reject, *client) {
		t.Helper()
		c := dial(t, addr, cert...)
		c.send(&mumbleproto.Version{VersionV2: proto.Uint64(1<<48 | 6<<32)})
		c.send(&mumbleproto.Authenticate{Username: proto.String(name), Password: proto.String(password), Opus: proto.Bool(true)})
		c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		for {
			typ, body, err := wire.Read(c.conn)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			switch typ {
			case wire.TypeReject:
				var r mumbleproto.Reject
				proto.Unmarshal(body, &r)
				return &r, c
			case wire.TypeServerSync:
				var s mumbleproto.ServerSync
				proto.Unmarshal(body, &s)
				session = s.GetSession()
				return nil, c
			}
		}
	}
	for _, pw := range []string{"", "S3CRET", "s3cret "} {
		if r, _ := try("guest", pw); r.GetType() != mumbleproto.Reject_WrongServerPW || r.GetReason() != "Invalid server password" {
			t.Errorf("password %q: %v", pw, r)
		}
	}
	// With the password a person gets in, and can register their certificate.
	cert := certFor(t, "anna")
	r, anna := try("anna", "s3cret", cert)
	if r != nil {
		t.Fatalf("anna with the password: %v", r)
	}
	registerSelf(anna, session)
	anna.conn.Close()
	// Registered by certificate: no password needed, also when the client still sends a wrong one.
	for _, pw := range []string{"", "wrong"} {
		if r, c := try("anna", pw, cert); r != nil {
			t.Errorf("registered anna with %q: %v", pw, r)
		} else {
			c.conn.Close()
		}
	}
	// A registered name without its certificate is WrongUserPW, before the server password.
	if r, _ := try("anna", "s3cret"); r.GetType() != mumbleproto.Reject_WrongUserPW {
		t.Errorf("anna's name without her certificate: %v", r)
	}
}
