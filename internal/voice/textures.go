package voice

import (
	"crypto/sha1"
	"encoding/hex"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// Avatars ("textures") follow spec/rules/mumble-textures.md (site office ADR-0041); section numbers in comments
// refer to it. A registered user's avatar is kept by the store and every node holds it (s.textures); an unregistered
// user's lives in its node's memory for the session (u.texture), and other nodes do not show it.

// DefaultImageMessageLength is Murmur's default for imagemessagelength, the limit of an avatar (4.1).
const DefaultImageMessageLength = 131072

// texture is an avatar and its hash.
type texture struct {
	bytes []byte
	// hash is the raw SHA-1 of bytes, only for 128 bytes or more (3.5).
	hash []byte
}

func newTexture(b []byte) texture {
	t := texture{bytes: b}
	if len(b) >= 128 {
		sum := sha1.Sum(b)
		t.hash = sum[:]
	}
	return t
}

// fill sets the avatar fields of a UserState as a client of 1.2.2 or newer gets it (3.1, 3.2): the hash for 128
// bytes or more, the bytes below. With removal set, no avatar is told as an empty texture (3.2); otherwise as nothing.
func (t texture) fill(st *mumbleproto.UserState, removal bool) {
	switch {
	case t.hash != nil:
		st.TextureHash = t.hash
	case len(t.bytes) > 0:
		st.Texture = t.bytes
	case removal:
		st.Texture = []byte{}
	}
}

// HexHash is the hash in hex, for the API's snapshot; "" without an avatar. Short avatars have no Mumble hash, so it
// is computed here for them.
func (t texture) hexHash() string {
	if len(t.bytes) == 0 {
		return ""
	}
	if t.hash != nil {
		return hex.EncodeToString(t.hash)
	}
	sum := sha1.Sum(t.bytes)
	return hex.EncodeToString(sum[:])
}

// loadTextures reads the registered users' avatars from the store. Called with s.mu held, or before the server runs.
func (s *Server) loadTextures() {
	if s.cfg.State == nil {
		return
	}
	all, err := s.cfg.State.Textures()
	if err != nil {
		s.log.Error("reading avatars", "err", err)
		return
	}
	s.textures = make(map[uint32]texture, len(all))
	for id, b := range all {
		s.textures[id] = newTexture(b)
	}
}

// textureOf is the avatar of a session here: a registered user's from the store, an unregistered one's from memory.
// Called with s.mu held.
func (s *Server) textureOf(u *user) texture {
	if u.userID != 0 {
		return s.textures[u.userID]
	}
	return u.texture
}

// texturesChanged tells this node's clients about avatars the store changed, for every session of those users here
// and on other nodes (ADR-0041). Called with s.mu held.
func (s *Server) texturesChanged(ids []uint32) {
	s.loadTextures()
	for _, id := range ids {
		t := s.textures[id]
		for _, u := range s.users {
			if u.userID == id {
				st := &mumbleproto.UserState{Session: proto.Uint32(u.session)}
				t.fill(st, true)
				s.broadcast(st)
			}
		}
		for _, r := range s.remote {
			if r.s.UserId != nil && r.s.GetUserId() == id {
				st := &mumbleproto.UserState{Session: proto.Uint32(r.s.Session)}
				t.fill(st, true)
				s.broadcast(st)
			}
		}
	}
}

// tooLarge says whether an avatar is over the building's limit (4.1); 0 means no limit.
func (s *Server) tooLarge(b []byte) bool {
	limit := s.cfg.ImageMessageLength
	return limit > 0 && uint32(len(b)) > limit
}

// setOwnTexture changes u's own avatar (1.2, 2.2, 2.3). A registered user's goes through the store, which tells
// every node; an unregistered user's is kept here and told to this node's clients. Called with s.mu held.
func (s *Server) setOwnTexture(u *user, b []byte, actor uint32) {
	if u.userID != 0 && s.cfg.State != nil {
		s.propose(u, &storev1.Command{Command: &storev1.Command_SetTexture{SetTexture: &storev1.SetTexture{UserId: u.userID, Texture: b}}})
		return
	}
	u.texture = newTexture(b)
	st := &mumbleproto.UserState{Session: proto.Uint32(u.session), Actor: proto.Uint32(actor)}
	u.texture.fill(st, true)
	s.broadcast(st)
}

// requestBlob answers a RequestBlob with the avatars asked for, to the requester only (3.3). Comments are sent
// whole by this server, so session_comment needs no answer.
func (s *Server) requestBlob(u *user, rb *mumbleproto.RequestBlob) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range rb.SessionTexture {
		var t texture
		if o := s.users[id]; o != nil {
			t = s.textureOf(o)
		} else if r := s.remote[id]; r != nil && r.s.UserId != nil {
			t = s.textures[r.s.GetUserId()]
		}
		if len(t.bytes) == 0 {
			continue
		}
		u.send(&mumbleproto.UserState{Session: proto.Uint32(id), Texture: t.bytes})
	}
}
