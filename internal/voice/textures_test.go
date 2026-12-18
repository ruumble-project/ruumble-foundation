package voice

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

// Avatars follow spec/rules/mumble-textures.md (ADR-0041).

func image(n int, b byte) []byte { return bytes.Repeat([]byte{b}, n) }

func hashOf(b []byte) []byte {
	s := sha1.Sum(b)
	return s[:]
}

// avatarOf waits for a UserState about session that carries avatar fields.
func (c *client) avatarOf(session uint32) *mumbleproto.UserState {
	c.t.Helper()
	for {
		if st := c.userState(session); st.Texture != nil || st.TextureHash != nil {
			return st
		}
	}
}

// statesUntilSync connects and returns every UserState sent before ServerSync, by session.
func statesUntilSync(t *testing.T, addr, name string) map[uint32]*mumbleproto.UserState {
	t.Helper()
	c := dial(t, addr)
	c.hello(1<<48|6<<32, name)
	out := map[uint32]*mumbleproto.UserState{}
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
			out[st.GetSession()] = &st
		case wire.TypeServerSync:
			return out
		}
	}
}

func TestAvatarOfARegisteredUser(t *testing.T) {
	srv, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	bobCert := certFor(t, "bob")
	b, sb := join(t, addr, "bob", bobCert)
	registerSelf(b, sb)
	a.userState(sb)

	// 128 bytes or more: everyone gets the hash, the uploader too (3.2).
	big := image(200, 7)
	b.send(&mumbleproto.UserState{Texture: big})
	if st := a.avatarOf(sb); !bytes.Equal(st.TextureHash, hashOf(big)) || st.Texture != nil {
		t.Fatalf("admin got %x / %d bytes", st.TextureHash, len(st.Texture))
	}
	if st := b.avatarOf(sb); !bytes.Equal(st.TextureHash, hashOf(big)) {
		t.Errorf("bob got %x", st.TextureHash)
	}
	// The service's snapshot names the hash in hex (ADR-0041).
	snap := liveUntil(t, srv, func(snap *foundationv1.Snapshot) bool {
		for _, u := range snap.Users {
			if u.Session == sb && u.TextureHash != "" {
				return true
			}
		}
		return false
	})
	for _, u := range snap.Users {
		if u.Session == sb && u.TextureHash != hex.EncodeToString(hashOf(big)) {
			t.Errorf("snapshot hash %s", u.TextureHash)
		}
	}
	// RequestBlob hands out the bytes, to the requester only (3.3).
	a.send(&mumbleproto.RequestBlob{SessionTexture: []uint32{sb, 9999}})
	if st := a.avatarOf(sb); !bytes.Equal(st.Texture, big) || st.TextureHash != nil {
		t.Errorf("blob answer %d bytes, hash %x", len(st.Texture), st.TextureHash)
	}
	// Someone connecting later gets the hash before ServerSync (3.1).
	if st := statesUntilSync(t, addr, "carol")[sb]; st == nil || !bytes.Equal(st.TextureHash, hashOf(big)) {
		t.Errorf("newcomer saw %v", st)
	}
	// It is kept with the registration (2.2).
	b.conn.Close()
	for {
		var rm mumbleproto.UserRemove
		proto.Unmarshal(a.until(wire.TypeUserRemove), &rm)
		if rm.GetSession() == sb {
			break
		}
	}
	_, _, own := joinSeen(t, addr, "bob", bobCert)
	if !bytes.Equal(own.TextureHash, hashOf(big)) {
		t.Errorf("bob came back with %x", own.TextureHash)
	}
}

func TestAvatarSmallRemovedAndOfAGuest(t *testing.T) {
	_, addr := start(t)
	a, _ := join(t, addr, "admin", adminCert(t))
	c, sc := join(t, addr, "carol")
	a.userState(sc)
	// Under 128 bytes it goes inline (3.1).
	small := image(40, 3)
	c.send(&mumbleproto.UserState{Texture: small})
	if st := a.avatarOf(sc); !bytes.Equal(st.Texture, small) || st.TextureHash != nil {
		t.Fatalf("small avatar: %d bytes, hash %x", len(st.Texture), st.TextureHash)
	}
	// Removal is an empty texture (3.2).
	c.send(&mumbleproto.UserState{Texture: []byte{}})
	if st := a.avatarOf(sc); len(st.Texture) != 0 || st.Texture == nil {
		t.Errorf("removal %v", st)
	}
	// A guest's avatar lasts for the session only (2.3).
	c.send(&mumbleproto.UserState{Texture: small})
	a.avatarOf(sc)
	c.conn.Close()
	_, sc2, own := joinSeen(t, addr, "carol")
	if own.Texture != nil || own.TextureHash != nil {
		t.Errorf("carol came back with an avatar (session %d)", sc2)
	}
}

func TestAvatarLimitAndClearingSomeoneElses(t *testing.T) {
	_, addr := startWith(t, func(c *Config) { c.ImageMessageLength = 300 })
	a, _ := join(t, addr, "admin", adminCert(t))
	bobCert := certFor(t, "bob")
	b, sb := join(t, addr, "bob", bobCert)
	registerSelf(b, sb)
	c, _ := join(t, addr, "carol")

	// Over the limit: TextTooLong, nothing changes (4.1).
	b.send(&mumbleproto.UserState{Texture: image(301, 1)})
	var pd mumbleproto.PermissionDenied
	proto.Unmarshal(b.until(wire.TypePermissionDenied), &pd)
	if pd.GetType() != mumbleproto.PermissionDenied_TextTooLong {
		t.Fatalf("over the limit: %v", &pd)
	}
	pic := image(300, 2)
	b.send(&mumbleproto.UserState{Texture: pic})
	a.avatarOf(sb)

	// Someone without ResetUserContent may not clear it (1.3).
	c.send(&mumbleproto.UserState{Session: proto.Uint32(sb), Texture: []byte{}})
	proto.Unmarshal(c.until(wire.TypePermissionDenied), &pd)
	if pd.GetType() != mumbleproto.PermissionDenied_Permission || pd.GetPermission() != 0x100000 {
		t.Errorf("carol clearing: %v", &pd)
	}
	// An admin may clear it, never set one.
	a.send(&mumbleproto.UserState{Session: proto.Uint32(sb), Texture: image(10, 9)})
	proto.Unmarshal(a.until(wire.TypePermissionDenied), &pd)
	if pd.GetType() != mumbleproto.PermissionDenied_TextTooLong {
		t.Errorf("admin setting: %v", &pd)
	}
	a.send(&mumbleproto.UserState{Session: proto.Uint32(sb), Texture: []byte{}})
	for {
		// bob first reads the hash of his own upload, then the removal
		if st := b.avatarOf(sb); st.Texture != nil && len(st.Texture) == 0 {
			break
		}
	}
}

// A registered user's avatar is in every node's store: a client on another node gets the hash and the bytes there.
func TestAvatarCrossesNodes(t *testing.T) {
	nodes := cluster(t, 3)
	bobCert := certFor(t, "bob")
	b, sb := join(t, nodes[0].addr, "bob", bobCert)
	registerSelf(b, sb)
	o, _ := join(t, nodes[1].addr, "olga")
	big := image(500, 5)
	b.send(&mumbleproto.UserState{Texture: big})
	if st := o.avatarOf(sb); !bytes.Equal(st.TextureHash, hashOf(big)) {
		t.Fatalf("node 2 told %x", st.TextureHash)
	}
	o.send(&mumbleproto.RequestBlob{SessionTexture: []uint32{sb}})
	if st := o.avatarOf(sb); !bytes.Equal(st.Texture, big) {
		t.Errorf("node 2 served %d bytes", len(st.Texture))
	}
	// Node 3 applies the change a moment later (Raft followers apply asynchronously); a newcomer there then gets it.
	n := 0
	eventually(t, "node 3 tells a newcomer", func() bool {
		n++
		st := statesUntilSync(t, nodes[2].addr, fmt.Sprintf("pia%d", n))[sb]
		return st != nil && bytes.Equal(st.TextureHash, hashOf(big))
	})
}
