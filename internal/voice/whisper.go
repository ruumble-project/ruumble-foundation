package voice

import (
	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleudp"
	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

// Whisper and shout (spec/rules/mumble-acl.md 6.4): a client registers voice targets 1 to 30 and sends audio to one
// of them. Registering needs no permission; each frame is checked against the speaker's Whisper.

// recipient is a local user a frame goes to, with the context it carries.
type recipient struct {
	u   *user
	ctx uint32
}

// voiceTarget stores or removes one of the client's voice targets.
func (s *Server) voiceTarget(u *user, m *mumbleproto.VoiceTarget) {
	id := m.GetId()
	if id < 1 || id > 30 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(m.Targets) == 0 {
		delete(u.targets, id)
		return
	}
	if u.targets == nil {
		u.targets = map[uint32][]*mumbleproto.VoiceTarget_Target{}
	}
	u.targets[id] = m.Targets
}

// whisper sends a frame to one of u's voice targets, here and through the other nodes.
func (s *Server) whisper(u *user, a *mumbleudp.Audio, id uint32) {
	s.mu.Lock()
	targets := u.targets[id]
	if len(targets) == 0 || !u.speaks() {
		s.mu.Unlock()
		return
	}
	to := &nodev1.Recipients{}
	for _, t := range targets {
		if t.ChannelId == nil {
			continue
		}
		if _, ok := s.channels[t.GetChannelId()]; !ok {
			continue
		}
		set := map[uint32]bool{t.GetChannelId(): true}
		if t.GetLinks() {
			for c := range s.heard(t.GetChannelId()) {
				set[c] = true
			}
		}
		if t.GetChildren() {
			for c := range s.descendants(t.GetChannelId()) {
				set[c] = true
			}
		}
		for c := range set {
			// The speaker needs Whisper in each channel; channels without it are skipped.
			if s.permsLocked(u, c)&acl.Whisper == 0 {
				continue
			}
			if t.GetGroup() == "" {
				to.ChannelIds = append(to.ChannelIds, c)
			} else {
				to.GroupedChannels = append(to.GroupedChannels, &nodev1.GroupedChannel{ChannelId: c, Group: t.GetGroup()})
			}
		}
	}
	for _, t := range targets {
		for _, sess := range t.Session {
			// Whisper in the recipient's channel.
			if rc, ok := s.channelOf(sess); ok && s.permsLocked(u, rc)&acl.Whisper != 0 {
				to.Sessions = append(to.Sessions, sess)
			}
		}
	}
	local := s.recipients(to, u.session)
	s.mu.Unlock()
	s.deliver(a, local)
	if s.cfg.Mesh != nil && (len(to.Sessions) > 0 || len(to.ChannelIds) > 0 || len(to.GroupedChannels) > 0) {
		a.Header = nil
		if fwd, err := proto.Marshal(a); err == nil {
			s.cfg.Mesh.Forward(&nodev1.Voice{Audio: fwd, Route: &nodev1.Voice_Whisper{Whisper: to}})
		}
	}
}

// descendants is every channel below c. Called with s.mu held.
func (s *Server) descendants(c uint32) map[uint32]bool {
	out := map[uint32]bool{}
	for changed := true; changed; {
		changed = false
		for id, ch := range s.channels {
			if id != 0 && !out[id] && (ch.Parent == c || out[ch.Parent]) {
				out[id] = true
				changed = true
			}
		}
	}
	return out
}

// recipients is the local users a whisper reaches: users in the channels and their listeners (shout and listen),
// those of grouped channels to whom the group applies, then the users named by session (whisper), each once, never
// the sender. Called with s.mu held.
func (s *Server) recipients(to *nodev1.Recipients, sender uint32) []recipient {
	var out []recipient
	picked := map[*user]bool{}
	add := func(o *user, ctx uint32) {
		if o.session != sender && o.hears() && !picked[o] {
			picked[o] = true
			out = append(out, recipient{o, ctx})
		}
	}
	channel := func(c uint32, group string) {
		for _, o := range s.users {
			in := o.channel == c
			if !in && !o.listening[c] {
				continue
			}
			if group != "" && !s.tree.Applies(group, aclUser(o), c, c) {
				continue
			}
			if in {
				add(o, contextShout)
			} else {
				add(o, contextListen)
			}
		}
	}
	for _, c := range to.ChannelIds {
		channel(c, "")
	}
	for _, g := range to.GroupedChannels {
		channel(g.ChannelId, g.Group)
	}
	for _, id := range to.Sessions {
		if o := s.users[id]; o != nil {
			add(o, contextWhisper)
		}
	}
	return out
}

// deliver sends a frame to local recipients, encoded once per context.
func (s *Server) deliver(a *mumbleudp.Audio, to []recipient) {
	frames := map[uint32][]byte{}
	for _, r := range to {
		f, ok := frames[r.ctx]
		if !ok {
			a.Header = &mumbleudp.Audio_Context{Context: r.ctx}
			body, err := proto.Marshal(a)
			if err != nil {
				return
			}
			f = wire.Frame(wire.TypeUDPTunnel, append([]byte{udpAudio}, body...))
			frames[r.ctx] = f
		}
		r.u.queue(f, true)
	}
}
