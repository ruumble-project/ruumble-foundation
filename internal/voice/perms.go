package voice

import (
	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// Permissions follow spec/rules/mumble-acl.md (ADR-0036); section numbers in comments refer to it. Every check
// evaluates the ACLs of the node's replica; the certificates in -admins have every permission (Section 14).

// aclUser is what evaluation needs of a local user. Called with s.mu held.
func aclUser(u *user) acl.User {
	id := acl.NoUser
	if u.userID != 0 {
		id = int32(u.userID)
	}
	return acl.User{ID: id, CertHash: u.certHash, Tokens: u.tokens, Channel: u.channel}
}

// remoteUser is what evaluation needs of a user on another node, from the live state: no tokens (Section 14).
func remoteUser(r *remote) acl.User {
	id := acl.NoUser
	if r.s.UserId != nil {
		id = int32(r.s.GetUserId())
	}
	return acl.User{ID: id, CertHash: r.s.CertHash, Channel: r.s.ChannelId}
}

func (s *Server) isAdmin(u *user) bool { return u.certHash != "" && s.cfg.Admins[u.certHash] }

// permsLocked is u's permissions in channel, cached until the next change. Called with s.mu held.
func (s *Server) permsLocked(u *user, channel uint32) uint32 {
	if s.isAdmin(u) {
		return acl.All
	}
	if p, ok := u.perms[channel]; ok {
		return p
	}
	p := s.tree.Effective(aclUser(u), channel)
	if u.perms == nil {
		u.perms = map[uint32]uint32{}
	}
	u.perms[channel] = p
	return p
}

// perms is permsLocked for callers that do not hold s.mu.
func (s *Server) perms(u *user, channel uint32) uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.permsLocked(u, channel)
}

// has says whether u has at least one of bits in channel (Section 3, hasPermission).
func (s *Server) has(u *user, channel uint32, bits uint32) bool { return s.perms(u, channel)&bits != 0 }

// sessionPerms is the permissions of any session, here or on another node, in channel. Called with s.mu held.
func (s *Server) sessionPerms(session, channel uint32) uint32 {
	if o := s.users[session]; o != nil {
		return s.permsLocked(o, channel)
	}
	if r := s.remote[session]; r != nil {
		if r.s.CertHash != "" && s.cfg.Admins[r.s.CertHash] {
			return acl.All
		}
		return s.tree.Effective(remoteUser(r), channel)
	}
	return 0
}

// forget drops u's cached permissions after it moved, registered or got new tokens, and keeps its suppress flag in
// step with Speak (Section 9.2, with the actual value, Section 14). Called with s.mu held.
func (s *Server) forget(u *user) {
	u.perms = nil
	s.resuppress(u)
}

// resuppress sets u's suppress flag to "lacks Speak" in its channel and tells everyone if it changed. Called with
// s.mu held.
func (s *Server) resuppress(u *user) {
	sup := s.permsLocked(u, u.channel)&acl.Speak == 0
	if sup == u.suppress {
		return
	}
	u.suppress = sup
	s.broadcast(&mumbleproto.UserState{Session: proto.Uint32(u.session), Suppress: proto.Bool(sup)})
	s.announce(u)
}

// reloadTree reads the ACLs anew after a change and brings every client up to date: cached permissions dropped,
// suppress flags recomputed, and one flushing PermissionQuery each (Section 14). Called with s.mu held.
func (s *Server) reloadTree() {
	if s.cfg.State == nil {
		return
	}
	t, err := s.cfg.State.Tree()
	if err != nil {
		s.log.Error("reading ACLs", "err", err)
		return
	}
	s.tree = t
	s.liveChanged()
	for _, u := range s.users {
		u.perms = nil
		s.resuppress(u)
		ch := u.queried
		if _, ok := s.channels[ch]; !ok {
			ch = u.channel
		}
		u.send(&mumbleproto.PermissionQuery{ChannelId: proto.Uint32(ch), Permissions: proto.Uint32(s.wirePerms(u, ch)), Flush: proto.Bool(true)})
	}
}

// wirePerms is u's permissions as sent in PermissionQuery and ServerSync: with the Cached bit, except for admins
// (Section 8.1; admins are what SuperUser is in Murmur, Section 8.3). Called with s.mu held.
func (s *Server) wirePerms(u *user, channel uint32) uint32 {
	if s.isAdmin(u) {
		return acl.All
	}
	return s.permsLocked(u, channel) | acl.Cached
}

// enterRestricted says whether any entry of the channel itself denies Enter (Section 7.2). Called with s.mu held.
func (s *Server) enterRestricted(channel uint32) bool {
	if c := s.tree[channel]; c != nil {
		for _, e := range c.ACL {
			if e.Deny&acl.Enter != 0 {
				return true
			}
		}
	}
	return false
}

// canEnterState tells u whether it may enter channel (Section 8.5). Called with s.mu held.
func (s *Server) canEnterState(u *user, channel uint32) *mumbleproto.ChannelState {
	return &mumbleproto.ChannelState{
		ChannelId:         proto.Uint32(channel),
		IsEnterRestricted: proto.Bool(s.enterRestricted(channel)),
		CanEnter:          proto.Bool(s.permsLocked(u, channel)&acl.Enter != 0),
	}
}

// writeAnywhere says whether u has Write in some channel, which QueryUsers needs (Section 6.11). Called with s.mu
// held.
func (s *Server) writeAnywhere(u *user) bool {
	for id := range s.channels {
		if s.permsLocked(u, id)&acl.Write != 0 {
			return true
		}
	}
	return false
}

// treeWith is a copy of the tree with one channel's ACL replaced, to see what a change would do before it is made.
func (s *Server) treeWith(c *acl.Channel) acl.Tree {
	t := acl.Tree{}
	for id, ch := range s.tree {
		t[id] = ch
	}
	t[c.ID] = c
	return t
}

var _ = store.Root
