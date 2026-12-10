package voice

import (
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
)

// Listening (ADR-0027, ADR-0036): a user hears a channel as if in it, wherever it is, with the "listen" context.
const (
	permListen    = 0x800
	contextListen = 3
)

// listeningIDs is u's listened channels, sorted, for the live state and for clients.
func (u *user) listeningIDs() []uint32 {
	out := make([]uint32, 0, len(u.listening))
	for c := range u.listening {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// listenChanges applies a client's listening_channel_add and _remove to itself and fills them into out. Called with
// s.mu held; reports whether anything changed.
func (s *Server) listenChanges(u *user, st *mumbleproto.UserState, out *mumbleproto.UserState) bool {
	changed := false
	for _, c := range st.ListeningChannelAdd {
		if _, ok := s.channels[c]; !ok || u.listening[c] {
			continue
		}
		if s.permissionsOf(u)&permListen == 0 {
			denied(u, c, permListen)
			continue
		}
		if u.listening == nil {
			u.listening = map[uint32]bool{}
		}
		u.listening[c] = true
		out.ListeningChannelAdd = append(out.ListeningChannelAdd, c)
		changed = true
	}
	for _, c := range st.ListeningChannelRemove {
		if u.listening[c] {
			delete(u.listening, c)
			out.ListeningChannelRemove = append(out.ListeningChannelRemove, c)
			changed = true
		}
	}
	return changed
}

// listenersOf adds to recipients the local users listening to a channel in heard who are not in one: they hear it
// with the listen context. Called with s.mu held.
func (s *Server) listenersOf(heard map[uint32]bool, sender uint32, add func(o *user, ctx uint32)) {
	for _, o := range s.users {
		if o.session == sender || heard[o.channel] || !o.hears() {
			continue
		}
		for c := range o.listening {
			if heard[c] {
				add(o, contextListen)
				break
			}
		}
	}
}

// stopListening drops a removed channel from every local listener and tells everyone. Called with s.mu held.
func (s *Server) stopListening(channel uint32) {
	for _, u := range s.users {
		if u.listening[channel] {
			delete(u.listening, channel)
			s.broadcast(&mumbleproto.UserState{Session: proto.Uint32(u.session), ListeningChannelRemove: []uint32{channel}})
			s.announce(u)
		}
	}
}

// listeningDiff is what a remote user stopped listening to since its last update.
func listeningDiff(before, after []uint32) []uint32 {
	now := map[uint32]bool{}
	for _, c := range after {
		now[c] = true
	}
	var gone []uint32
	for _, c := range before {
		if !now[c] {
			gone = append(gone, c)
		}
	}
	return gone
}
