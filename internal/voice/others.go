package voice

import (
	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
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
	ch := &nodev1.UserCommand_Change{}
	act := false
	if st.ChannelId != nil {
		dest := st.GetChannelId()
		s.mu.Lock()
		_, exists := s.channels[dest]
		s.mu.Unlock()
		if !exists || dest == from {
			return
		}
		// 6.1: Move in the target's channel; then the actor's Move or the target's Enter in the destination.
		if !s.has(actor, from, permMove) {
			denied(actor, from, permMove)
			return
		}
		s.mu.Lock()
		ok := s.permsLocked(actor, dest)&permMove != 0 || s.sessionPerms(target, dest)&permEnter != 0
		s.mu.Unlock()
		if !ok {
			deniedFor(actor, dest, permEnter, target)
			return
		}
		s.mu.Lock()
		full := s.full(actor, dest)
		s.mu.Unlock()
		if full {
			actor.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_ChannelFull.Enum()})
			return
		}
		ch.ChannelId = proto.Uint32(dest)
		act = true
	}
	if st.Mute != nil || st.Deaf != nil || st.Suppress != nil || st.PrioritySpeaker != nil {
		// 6.6: MuteDeafen in the target's channel; suppressing by hand is never allowed, only unsuppressing.
		if !s.has(actor, from, permMuteDeafen) || st.GetSuppress() {
			denied(actor, from, permMuteDeafen)
			return
		}
		// In a temporary channel also MuteDeafen in the nearest permanent channel above, except for priority speaker.
		if st.Mute != nil || st.Deaf != nil || st.Suppress != nil {
			s.mu.Lock()
			perm := from
			for s.channels[perm].Temporary && perm != store.Root {
				perm = s.channels[perm].Parent
			}
			ok := perm == from || s.permsLocked(actor, perm)&permMuteDeafen != 0
			s.mu.Unlock()
			if !ok {
				actor.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_TemporaryChannel.Enum()})
				return
			}
		}
		ch.Mute, ch.Deaf, ch.Suppress, ch.PrioritySpeaker = st.Mute, st.Deaf, st.Suppress, st.PrioritySpeaker
		act = true
	}
	if st.Texture != nil {
		// spec/rules/mumble-textures.md 1.3: clearing only, with ResetUserContent on the root.
		if !s.has(actor, store.Root, permResetUserContent) {
			denied(actor, store.Root, permResetUserContent)
			return
		}
		if len(st.Texture) > 0 {
			actor.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_TextTooLong.Enum()})
			return
		}
		ch.ClearTexture = true
		act = true
	}
	if st.Comment != nil {
		// 6.10: clearing only, with ResetUserContent on the root.
		if !s.has(actor, store.Root, permResetUserContent) {
			denied(actor, store.Root, permResetUserContent)
			return
		}
		if st.GetComment() != "" {
			actor.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_TextTooLong.Enum()})
			return
		}
		ch.Comment = proto.String("")
		act = true
	}
	// Self mute, self deaf and listening aimed at others are dropped silently (6.2, 6.13).
	if act {
		s.command(home, &nodev1.UserCommand{ActorSession: actor.session, Session: target, Command: &nodev1.UserCommand_Change_{Change: ch}})
	}
}

// kick handles a UserRemove from a client: kicking another user, here or on its home node.
func (s *Server) kick(actor *user, rm *mumbleproto.UserRemove) {
	// A kick needs Kick or Ban on the root, a ban needs Ban (6.8).
	if rm.GetBan() {
		if !s.has(actor, store.Root, permBan) {
			denied(actor, store.Root, permBan)
			return
		}
		s.ban(actor, rm)
	} else if !s.has(actor, store.Root, permKick|permBan) {
		denied(actor, store.Root, permKick|permBan)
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
				s.enterChannel(u, ch.GetChannelId())
				out.ChannelId = proto.Uint32(u.channel)
				changed = true
			}
		}
		if ch.ClearTexture && len(s.textureOf(u).bytes) > 0 {
			s.setOwnTexture(u, nil, c.ActorSession)
		}
		if ch.Comment != nil && u.comment != "" {
			u.comment = ""
			out.Comment = proto.String("")
			changed = true
			if u.userID != 0 && s.cfg.State != nil {
				s.propose(u, &storev1.Command{Command: &storev1.Command_UpdateUser{UpdateUser: &storev1.UpdateUser{UserId: u.userID, Comment: proto.String("")}}})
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
