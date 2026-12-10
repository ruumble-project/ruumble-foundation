package voice

import (
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// permissionQuery answers a client asking for its permissions in a channel and remembers the channel (Section 8.4).
func (s *Server) permissionQuery(u *user, channel uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.channels[channel]; !ok {
		return
	}
	u.queried = channel
	u.send(&mumbleproto.PermissionQuery{ChannelId: proto.Uint32(channel), Permissions: proto.Uint32(s.wirePerms(u, channel))})
}

// aclMessage answers Mumble's ACL dialog: a query gets the channel's ACL and groups, anything else replaces them
// (Sections 6.11, 7.1 and 7.2).
func (s *Server) aclMessage(u *user, m *mumbleproto.ACL) {
	if s.cfg.State == nil {
		deniedText(u, "This node keeps no ACLs.")
		return
	}
	ch := m.GetChannelId()
	s.mu.Lock()
	_, ok := s.channels[ch]
	allowed := ok && (s.permsLocked(u, ch)&permWrite != 0 || s.permsLocked(u, store.Root)&permWrite != 0)
	s.mu.Unlock()
	if !ok {
		return
	}
	if !allowed {
		denied(u, ch, permWrite)
		return
	}
	if m.GetQuery() {
		s.mu.Lock()
		reply, ids := s.aclReply(ch)
		s.mu.Unlock()
		u.send(reply)
		if q := s.namesFor(ids); len(q.Ids) > 0 {
			u.send(q)
		}
		return
	}
	s.setACL(u, ch, m)
}

// aclReply builds the answer to an ACL query (7.1, without the parent's entries when inheritance is off, Section
// 14) and the user ids it names. Called with s.mu held.
func (s *Server) aclReply(ch uint32) (*mumbleproto.ACL, []uint32) {
	t := s.tree[ch]
	out := &mumbleproto.ACL{ChannelId: proto.Uint32(ch), InheritAcls: proto.Bool(t.InheritACLs)}
	ids := map[uint32]bool{}
	// The channels whose entries count: T, and its ancestors while inheritance goes on.
	var chain []*acl.Channel
	for c := t; c != nil; {
		chain = append([]*acl.Channel{c}, chain...)
		if !c.InheritACLs || c.ID == store.Root {
			break
		}
		c = s.tree[c.Parent]
	}
	for _, c := range chain {
		for _, e := range c.ACL {
			mine := c.ID == ch
			if !mine && !e.ApplySubs {
				continue
			}
			ce := &mumbleproto.ACL_ChanACL{
				ApplyHere: proto.Bool(e.ApplyHere), ApplySubs: proto.Bool(e.ApplySubs), Inherited: proto.Bool(!mine),
				Grant: proto.Uint32(e.Grant), Deny: proto.Uint32(e.Deny),
			}
			if e.UserID != acl.NoUser {
				ce.UserId = proto.Uint32(uint32(e.UserID))
				ids[uint32(e.UserID)] = true
			} else {
				ce.Group = proto.String(e.Group)
			}
			out.Acls = append(out.Acls, ce)
		}
	}
	// Visible group names, from the root down to T: a group that cannot be inherited hides its name below.
	visible := map[string]bool{}
	for _, c := range s.tree.Chain(ch) {
		for name, g := range c.Groups {
			if !g.Inheritable && c.ID != ch {
				delete(visible, name)
			} else {
				visible[name] = true
			}
		}
	}
	names := make([]string, 0, len(visible))
	for n := range visible {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		g := &mumbleproto.ACL_ChanGroup{Name: proto.String(name), Inherit: proto.Bool(true), Inheritable: proto.Bool(true), Inherited: proto.Bool(false)}
		if own, ok := t.Groups[name]; ok {
			g.Inherit, g.Inheritable = proto.Bool(own.Inherit), proto.Bool(own.Inheritable)
			for _, id := range own.Add {
				g.Add = append(g.Add, uint32(id))
				ids[uint32(id)] = true
			}
			for _, id := range own.Remove {
				g.Remove = append(g.Remove, uint32(id))
				ids[uint32(id)] = true
			}
		}
		// The nearest definition at or above the parent (7.1).
		if ch != store.Root {
			for c := s.tree[t.Parent]; c != nil; {
				if def, ok := c.Groups[name]; ok {
					if c.ID == t.Parent || def.Inheritable {
						g.Inherited = proto.Bool(def.Inheritable)
						for _, id := range s.tree.Members(name, c.ID) {
							g.InheritedMembers = append(g.InheritedMembers, uint32(id))
							ids[uint32(id)] = true
						}
					}
					break
				}
				if c.ID == store.Root {
					break
				}
				c = s.tree[c.Parent]
			}
		}
		out.Groups = append(out.Groups, g)
	}
	var list []uint32
	for id := range ids {
		list = append(list, id)
	}
	sort.Slice(list, func(i, j int) bool { return list[i] < list[j] })
	return out, list
}

// namesFor is a QueryUsers with the names of the registered users among ids.
func (s *Server) namesFor(ids []uint32) *mumbleproto.QueryUsers {
	q := &mumbleproto.QueryUsers{}
	for _, id := range ids {
		if r, ok := s.cfg.State.UserByID(id); ok {
			q.Ids, q.Names = append(q.Ids, id), append(q.Names, r.Name)
		}
	}
	return q
}

// setACL replaces a channel's ACL and groups (7.2). If the actor would lose Write there, an entry keeps it, as
// Mumble's lock-out protection does; the decision is made here and travels in the command (Section 14).
func (s *Server) setACL(u *user, ch uint32, m *mumbleproto.ACL) {
	cmd := &storev1.SetACL{ChannelId: ch, InheritAcls: m.InheritAcls == nil || m.GetInheritAcls()}
	nc := &acl.Channel{ID: ch, InheritACLs: cmd.InheritAcls, Groups: map[string]acl.Group{}}
	for _, g := range m.Groups {
		sg := &storev1.ACLGroup{Name: g.GetName(), Inherit: g.Inherit == nil || g.GetInherit(), Inheritable: g.Inheritable == nil || g.GetInheritable(), Add: g.Add, Remove: g.Remove}
		cmd.Groups = append(cmd.Groups, sg)
		ag := acl.Group{Name: sg.Name, Inherit: sg.Inherit, Inheritable: sg.Inheritable}
		for _, id := range g.Add {
			ag.Add = append(ag.Add, int32(id))
		}
		for _, id := range g.Remove {
			ag.Remove = append(ag.Remove, int32(id))
		}
		nc.Groups[sg.Name] = ag
	}
	for _, e := range m.Acls {
		se := &storev1.ACLEntry{ApplyHere: e.ApplyHere == nil || e.GetApplyHere(), ApplySubs: e.ApplySubs == nil || e.GetApplySubs(),
			UserId: -1, Group: e.GetGroup(), Grant: e.GetGrant(), Deny: e.GetDeny()}
		if e.UserId != nil {
			se.UserId, se.Group = int32(e.GetUserId()), ""
		}
		cmd.Acls = append(cmd.Acls, se)
		nc.ACL = append(nc.ACL, store.EntryFrom(se))
	}
	s.mu.Lock()
	nc.Parent = s.tree[ch].Parent
	locked := !s.isAdmin(u) && s.treeWith(nc).Effective(aclUser(u), ch)&acl.Write == 0
	s.mu.Unlock()
	if locked && (u.userID != 0 || u.certHash != "") {
		e := &storev1.ACLEntry{ApplyHere: true, UserId: -1, Grant: acl.Write | acl.Traverse}
		if u.userID != 0 {
			e.UserId = int32(u.userID)
		} else {
			e.Group = "$" + u.certHash
		}
		cmd.Acls = append(cmd.Acls, e)
	}
	s.propose(u, &storev1.Command{Command: &storev1.Command_SetAcl{SetAcl: cmd}})
}
