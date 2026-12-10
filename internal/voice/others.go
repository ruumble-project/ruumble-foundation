package voice

import (
	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// Mumble's permission bits for acting on others (ADR-0036).
const (
	permMuteDeafen = 0x10
	permKick       = 0x10000
	permBan        = 0x20000
)

// speaks says whether u's voice goes anywhere: not muted by itself or by others, not suppressed.
func (u *user) speaks() bool { return !u.mute && !u.smute && !u.suppress }

// hears says whether u gets voice: not deafened by itself or by others.
func (u *user) hears() bool { return !u.deaf && !u.sdeaf }

// homeOf is the node a session is homed on: this node's number for a local user, the peer's for a remote one, 0
// when unknown. Called with s.mu held.
func (s *Server) homeOf(session uint32) uint32 {
	if s.users[session] != nil {
		return s.cfg.Node
	}
	if r := s.remote[session]; r != nil {
		return r.node
	}
	return 0
}

// channelOf is the channel a session is in, local or remote. Called with s.mu held.
func (s *Server) channelOf(session uint32) (uint32, bool) {
	if u := s.users[session]; u != nil {
		return u.channel, true
	}
	if r := s.remote[session]; r != nil {
		return r.s.ChannelId, true
	}
	return 0, false
}

// changeOther handles a UserState about another user: moving, muting, deafening, suppressing, priority speaker.
// The actor's node checks the permissions; the target's home node carries the change out (ADR-0032, UserCommand).
func (s *Server) changeOther(actor *user, st *mumbleproto.UserState) {
	target := st.GetSession()
	s.mu.Lock()
	home := s.homeOf(target)
	from, ok := s.channelOf(target)
	s.mu.Unlock()
	if !ok {
		return // gone meanwhile
	}
	perms := s.permissionsOf(actor)
	ch := &nodev1.UserCommand_Change{}
	if st.ChannelId != nil {
		s.mu.Lock()
		_, exists := s.channels[st.GetChannelId()]
		s.mu.Unlock()
		if !exists {
			return
		}
		if perms&permMove == 0 {
			denied(actor, from, permMove)
			return
		}
		ch.ChannelId = proto.Uint32(st.GetChannelId())
	}
	if st.Mute != nil || st.Deaf != nil || st.Suppress != nil || st.PrioritySpeaker != nil {
		if perms&permMuteDeafen == 0 {
			denied(actor, from, permMuteDeafen)
			return
		}
		ch.Mute, ch.Deaf, ch.Suppress, ch.PrioritySpeaker = st.Mute, st.Deaf, st.Suppress, st.PrioritySpeaker
	}
	if st.SelfMute != nil || st.SelfDeaf != nil || st.Comment != nil {
		// Only the user itself sets these; resetting others' comments comes with ACLs.
		denied(actor, from, permWrite)
		return
	}
	s.command(home, &nodev1.UserCommand{ActorSession: actor.session, Session: target, Command: &nodev1.UserCommand_Change_{Change: ch}})
}

// kick handles a UserRemove from a client: kicking another user, here or on its home node.
func (s *Server) kick(actor *user, rm *mumbleproto.UserRemove) {
	if rm.GetBan() {
		if s.permissionsOf(actor)&permBan == 0 {
			denied(actor, store.Root, permBan)
			return
		}
		s.ban(actor, rm)
	} else if s.permissionsOf(actor)&permKick == 0 {
		denied(actor, store.Root, permKick)
		return
	}
	s.mu.Lock()
	home := s.homeOf(rm.GetSession())
	s.mu.Unlock()
	if home == 0 {
		return
	}
	s.command(home, &nodev1.UserCommand{ActorSession: actor.session, Session: rm.GetSession(),
		Command: &nodev1.UserCommand_Kick_{Kick: &nodev1.UserCommand_Kick{Reason: rm.GetReason()}}})
}

// command carries a checked command out here, or sends it to the target's home node.
func (s *Server) command(home uint32, c *nodev1.UserCommand) {
	if home == s.cfg.Node || s.cfg.Mesh == nil {
		s.applyCommand(c)
		return
	}
	s.cfg.Mesh.Command(home, c)
}

// PeerUserCommand carries out a change to a local user that another node has checked (ADR-0032).
func (s *Server) PeerUserCommand(node uint32, c *nodev1.UserCommand) {
	s.applyCommand(c)
}

// applyCommand changes a local user and tells everyone: the clients here, the peers through the live state.
func (s *Server) applyCommand(c *nodev1.UserCommand) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u := s.users[c.Session]
	if u == nil {
		return
	}
	switch cmd := c.Command.(type) {
	case *nodev1.UserCommand_Kick_:
		rm := &mumbleproto.UserRemove{Session: proto.Uint32(u.session), Actor: proto.Uint32(c.ActorSession), Reason: proto.String(cmd.Kick.Reason)}
		// The user learns why before the connection ends; leave() then tells everyone else.
		u.send(rm)
		u.kicked = rm
		// Gone at once for everyone, so the name is free; the connection closes after the reason went out.
		s.removeUser(u)
		u.closeSoon()
		s.log.Info("user kicked", "session", u.session, "name", u.name, "by", c.ActorSession, "reason", cmd.Kick.Reason)
	case *nodev1.UserCommand_Change_:
		ch := cmd.Change
		out := &mumbleproto.UserState{Session: proto.Uint32(u.session), Actor: proto.Uint32(c.ActorSession)}
		changed := false
		if ch.ChannelId != nil {
			if _, ok := s.channels[ch.GetChannelId()]; ok && ch.GetChannelId() != u.channel {
				u.channel = ch.GetChannelId()
				out.ChannelId = proto.Uint32(u.channel)
				changed = true
			}
		}
		// Deafening mutes as well, unmuting undeafens, as Mumble does for self mute and deaf.
		if ch.Deaf != nil {
			u.sdeaf = ch.GetDeaf()
			if u.sdeaf {
				u.smute = true
			}
			out.Deaf, out.Mute = proto.Bool(u.sdeaf), proto.Bool(u.smute)
			changed = true
		}
		if ch.Mute != nil {
			u.smute = ch.GetMute()
			if !u.smute {
				u.sdeaf = false
				out.Deaf = proto.Bool(false)
			}
			out.Mute = proto.Bool(u.smute)
			changed = true
		}
		if ch.Suppress != nil {
			u.suppress = ch.GetSuppress()
			out.Suppress = proto.Bool(u.suppress)
			changed = true
		}
		if ch.PrioritySpeaker != nil {
			u.priority = ch.GetPrioritySpeaker()
			out.PrioritySpeaker = proto.Bool(u.priority)
			changed = true
		}
		if changed {
			s.broadcast(out)
			s.announceBy(u, c.ActorSession)
		}
	}
}
