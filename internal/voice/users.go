package voice

import (
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// registered looks up the registered user behind a certificate; ok is false without state or registration.
func (s *Server) registered(certHash string) (store.User, bool) {
	if s.cfg.State == nil || certHash == "" {
		return store.User{}, false
	}
	return s.cfg.State.UserByCert(certHash)
}

// nameOwner is the certificate a name is registered to, or "" when it is free.
func (s *Server) nameOwner(name string) string {
	if s.cfg.State == nil {
		return ""
	}
	if u, ok := s.cfg.State.UserByName(name); ok {
		return u.CertHash
	}
	return ""
}

// register registers the user with session target under its current name: itself, or another user by an admin.
// The target may be on another node; its certificate is in the live state (ADR-0036).
func (s *Server) register(actor *user, target uint32) {
	s.mu.Lock()
	var hash, name, comment string
	var tex []byte
	already := false
	if o := s.users[target]; o != nil {
		// The avatar set before registering is kept (spec/rules/mumble-textures.md 2.5, as 1.6 does).
		hash, name, comment, already, tex = o.certHash, o.name, o.comment, o.userID != 0, o.texture.bytes
	} else if r := s.remote[target]; r != nil {
		hash, name, comment, already = r.s.CertHash, r.s.Name, r.s.Comment, r.s.UserId != nil
	}
	s.mu.Unlock()
	need := uint32(permRegister)
	if target == actor.session {
		need = permSelfRegister
	}
	switch {
	case s.cfg.State == nil:
		deniedText(actor, "This node keeps no registrations.")
	case already || !s.has(actor, store.Root, need):
		denied(actor, store.Root, need)
	case hash == "":
		actor.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_MissingCertificate.Enum(), Session: proto.Uint32(target)})
	default:
		s.propose(actor, &storev1.Command{Command: &storev1.Command_RegisterUser{RegisterUser: &storev1.RegisterUser{CertHash: hash, Name: name, Comment: comment, Texture: tex}}})
	}
}

// usersChanged applies changes to registrations to the local users they concern, tells the clients and the peers.
// Called with s.mu held.
func (s *Server) usersChanged(ch store.Change) {
	for _, reg := range ch.Users {
		for _, u := range s.users {
			if u.certHash == "" || u.certHash != reg.CertHash {
				continue
			}
			out := &mumbleproto.UserState{Session: proto.Uint32(u.session)}
			if u.userID != reg.ID {
				u.userID = reg.ID
				out.UserId = proto.Uint32(reg.ID)
			}
			if u.name != reg.Name {
				u.name = reg.Name
				out.Name = proto.String(reg.Name)
			}
			if u.comment != reg.Comment {
				u.comment = reg.Comment
				out.Comment = proto.String(reg.Comment)
			}
			if out.UserId != nil || out.Name != nil || out.Comment != nil {
				s.broadcast(out)
				s.announce(u)
			}
		}
	}
	for _, id := range ch.UsersRemoved {
		for _, u := range s.users {
			if u.userID == id {
				// Mumble has no way to tell a client it is no longer registered; it sees so when it connects again.
				u.userID = 0
				s.announce(u)
			}
		}
	}
}

// remember stores when a registered user left and where they were, for Mumble's user list.
func (s *Server) remember(u *user) {
	if s.cfg.State == nil || u.userID == 0 {
		return
	}
	s.propose(u, &storev1.Command{Command: &storev1.Command_UpdateUser{UpdateUser: &storev1.UpdateUser{
		UserId: u.userID, LastSeenUnixMs: proto.Int64(time.Now().UnixMilli()), LastChannel: proto.Uint32(u.channel),
	}}})
}

// userList answers Mumble's user list: an empty request asks for the registered users; a list changes them, a user
// with an empty name is unregistered, one with a name renamed. Admins only, until ACLs.
func (s *Server) userList(u *user, l *mumbleproto.UserList) {
	if s.cfg.State == nil {
		deniedText(u, "This node keeps no registrations.")
		return
	}
	if !s.has(u, store.Root, permRegister) {
		denied(u, store.Root, permRegister)
		return
	}
	if len(l.Users) == 0 {
		users, err := s.cfg.State.RegisteredUsers()
		if err != nil {
			deniedText(u, "The user list could not be read.")
			return
		}
		out := &mumbleproto.UserList{}
		for _, r := range users {
			e := &mumbleproto.UserList_User{UserId: proto.Uint32(r.ID), Name: proto.String(r.Name), LastChannel: proto.Uint32(r.LastChannel)}
			if r.LastSeenUnixMs > 0 {
				e.LastSeen = proto.String(time.UnixMilli(r.LastSeenUnixMs).UTC().Format("2006-01-02T15:04:05"))
			}
			out.Users = append(out.Users, e)
		}
		u.send(out)
		return
	}
	for _, e := range l.Users {
		if e.GetName() == "" {
			s.propose(u, &storev1.Command{Command: &storev1.Command_UnregisterUser{UnregisterUser: &storev1.UnregisterUser{UserId: e.GetUserId()}}})
		} else {
			s.propose(u, &storev1.Command{Command: &storev1.Command_UpdateUser{UpdateUser: &storev1.UpdateUser{UserId: e.GetUserId(), Name: proto.String(e.GetName())}}})
		}
	}
}

// queryUsers fills in names for user ids and ids for names.
func (s *Server) queryUsers(u *user, q *mumbleproto.QueryUsers) {
	// Only for users with Write somewhere; others get no answer at all (6.11).
	s.mu.Lock()
	ok := s.writeAnywhere(u)
	s.mu.Unlock()
	if !ok {
		return
	}
	out := &mumbleproto.QueryUsers{}
	if s.cfg.State != nil {
		for _, id := range q.Ids {
			if r, ok := s.cfg.State.UserByID(id); ok {
				out.Ids, out.Names = append(out.Ids, r.ID), append(out.Names, r.Name)
			}
		}
		for _, name := range q.Names {
			if r, ok := s.cfg.State.UserByName(name); ok {
				out.Ids, out.Names = append(out.Ids, r.ID), append(out.Names, r.Name)
			}
		}
	}
	u.send(out)
}
