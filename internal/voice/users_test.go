package voice

import (
	"crypto/tls"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/internal/certs"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

func certFor(t *testing.T, name string) tls.Certificate {
	t.Helper()
	c, err := certs.SelfSigned(name)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// registerSelf registers c and returns its user id from the server's answer.
func registerSelf(c *client, session uint32) uint32 {
	c.t.Helper()
	c.send(&mumbleproto.UserState{Session: proto.Uint32(session), UserId: proto.Uint32(0)})
	for {
		if st := c.userState(session); st.UserId != nil {
			return st.GetUserId()
		}
	}
}

// joinSeen connects like join and also returns the UserState the server sent about the client itself before
// ServerSync.
func joinSeen(t *testing.T, addr, name string, cert ...tls.Certificate) (*client, uint32, *mumbleproto.UserState) {
	t.Helper()
	c := dial(t, addr, cert...)
	c.hello(1<<48|6<<32, name)
	var states []*mumbleproto.UserState
	c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		typ, body, err := wire.Read(c.conn)
		if err != nil {
			t.Fatal(err)
		}
		switch typ {
		case wire.TypeUserState:
			var st mumbleproto.UserState
			proto.Unmarshal(body, &st)
			states = append(states, &st)
		case wire.TypeServerSync:
			var sync mumbleproto.ServerSync
			proto.Unmarshal(body, &sync)
			for _, st := range states {
				if st.GetSession() == sync.GetSession() {
					return c, sync.GetSession(), st
				}
			}
			t.Fatal("no UserState about the client itself before ServerSync")
		}
	}
}

func rejected(t *testing.T, addr, name string, cert ...tls.Certificate) *mumbleproto.Reject {
	t.Helper()
	c := dial(t, addr, cert...)
	c.hello(1<<48|6<<32, name)
	var r mumbleproto.Reject
	proto.Unmarshal(c.until(wire.TypeReject), &r)
	return &r
}

func TestRegisteredNameBelongsToItsCertificate(t *testing.T) {
	_, addr := start(t)
	bobCert := certFor(t, "bob")
	b, sb := join(t, addr, "bob", bobCert)
	if id := registerSelf(b, sb); id != 1 {
		t.Fatalf("user id %d", id)
	}
	b.conn.Close()
	// Another certificate cannot take the name.
	if r := rejected(t, addr, "bob", certFor(t, "mallory")); r.GetType() != mumbleproto.Reject_WrongUserPW {
		t.Errorf("reject %v", r.GetType())
	}
	// Bob's certificate gets his registered name and number, whatever name it asks for.
	_, _, st := joinSeen(t, addr, "robert", bobCert)
	if st.GetName() != "bob" || st.GetUserId() != 1 {
		t.Errorf("bob came back as %q, user %d", st.GetName(), st.GetUserId())
	}
}

func TestRegisteringNeedsACertificate(t *testing.T) {
	_, addr := start(t)
	c, sc := join(t, addr, "carol")
	c.send(&mumbleproto.UserState{Session: proto.Uint32(sc), UserId: proto.Uint32(0)})
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(c.until(wire.TypePermissionDenied), &pd)
	if pd.GetType() != mumbleproto.PermissionDenied_MissingCertificate {
		t.Errorf("got %v", &pd)
	}
}

func TestCommentAndUserList(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	bobCert := certFor(t, "bob")
	b, sb := join(t, addr, "bob", bobCert)
	registerSelf(b, sb)
	b.send(&mumbleproto.UserState{Comment: proto.String("on the 3rd floor")})
	for {
		if st := a.userState(sb); st.GetComment() == "on the 3rd floor" {
			break
		}
	}
	// A non-admin may not read the list.
	b.send(&mumbleproto.UserList{})
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(b.until(wire.TypePermissionDenied), &pd)
	if pd.GetPermission() != permRegister {
		t.Errorf("bob got %v", &pd)
	}
	a.send(&mumbleproto.UserList{})
	var l mumbleproto.UserList
	proto.Unmarshal(a.until(wire.TypeUserList), &l)
	if len(l.Users) != 1 || l.Users[0].GetName() != "bob" || l.Users[0].GetUserId() != 1 {
		t.Fatalf("list %v", &l)
	}
	// Renamed through the list: bob sees his new name at once.
	a.send(&mumbleproto.UserList{Users: []*mumbleproto.UserList_User{{UserId: proto.Uint32(1), Name: proto.String("Bob B.")}}})
	for {
		if st := b.userState(sb); st.GetName() == "Bob B." {
			break
		}
	}
	a.send(&mumbleproto.QueryUsers{Ids: []uint32{1}, Names: []string{"nobody"}})
	var q mumbleproto.QueryUsers
	proto.Unmarshal(a.until(wire.TypeQueryUsers), &q)
	if len(q.Ids) != 1 || q.Names[0] != "Bob B." {
		t.Errorf("query %v", &q)
	}
	// The comment is stored with the registration.
	b.conn.Close()
	if _, _, st := joinSeen(t, addr, "x", bobCert); st.GetComment() != "on the 3rd floor" {
		t.Errorf("comment after reconnect %q", st.GetComment())
	}
}

func TestRegistrationCrossesNodes(t *testing.T) {
	nodes := cluster(t, 3)
	bobCert := certFor(t, "bob")
	b, sb := join(t, nodes[0].addr, "bob", bobCert)
	registerSelf(b, sb)
	b.conn.Close()
	eventually(t, "bob gone everywhere", func() bool { return nodes[2].srv.Remote() == 0 })
	if r := rejected(t, nodes[2].addr, "bob", certFor(t, "mallory")); r.GetType() != mumbleproto.Reject_WrongUserPW {
		t.Errorf("node 3 let another certificate take bob's name: %v", r.GetType())
	}
	if _, _, st := joinSeen(t, nodes[1].addr, "bobby", bobCert); st.GetName() != "bob" || st.GetUserId() != 1 {
		t.Errorf("on node 2 bob is %q, user %d", st.GetName(), st.GetUserId())
	}
}
