package voice

import (
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

// Lengths announced in ServerConfig: text, and text with an embedded image.
const (
	maxText      = 5000
	maxImageText = 131072
)

// textMessage passes a Mumble text message on: to the users, channels and channel trees it names, here and on the
// other nodes (ADR-0032, Deliver). Nothing is stored. The sender gets no copy; Mumble clients show their own.
func (s *Server) textMessage(u *user, m *mumbleproto.TextMessage) {
	text := m.GetMessage()
	limit := maxText
	if strings.Contains(strings.ToLower(text), "<img") {
		limit = maxImageText
	}
	if len(text) > limit {
		u.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_TextTooLong.Enum(), Session: proto.Uint32(u.session)})
		return
	}
	if s.permissionsOf(u)&permTextMessage == 0 {
		denied(u, u.channel, permTextMessage)
		return
	}
	s.mu.Lock()
	to := &nodev1.Recipients{Sessions: m.Session}
	channels := map[uint32]bool{}
	for _, c := range m.ChannelId {
		if _, ok := s.channels[c]; ok {
			channels[c] = true
		}
	}
	for _, c := range m.TreeId {
		for id := range s.subtree(c) {
			channels[id] = true
		}
	}
	for c := range channels {
		to.ChannelIds = append(to.ChannelIds, c)
	}
	s.deliverLocal(u.session, to, text)
	s.mu.Unlock()
	if s.cfg.Mesh != nil && (len(to.Sessions) > 0 || len(to.ChannelIds) > 0) {
		s.cfg.Mesh.Deliver(&nodev1.Deliver{FromSession: u.session, FromCertHash: u.certHash, To: to, Body: &nodev1.Deliver_Text{Text: text}})
	}
}

// subtree is a channel and every channel below it. Called with s.mu held.
func (s *Server) subtree(root uint32) map[uint32]bool {
	out := map[uint32]bool{}
	if _, ok := s.channels[root]; !ok {
		return out
	}
	out[root] = true
	for changed := true; changed; {
		changed = false
		for id, c := range s.channels {
			if !out[id] && id != c.Parent && out[c.Parent] {
				out[id] = true
				changed = true
			}
		}
	}
	return out
}

// deliverLocal hands a text to the local users among the recipients, but not to the sender. A user addressed by
// session gets it as a private message, the others as a message to their channel. Called with s.mu held.
func (s *Server) deliverLocal(from uint32, to *nodev1.Recipients, text string) {
	private := map[uint32]bool{}
	for _, id := range to.Sessions {
		private[id] = true
	}
	channels := map[uint32]bool{}
	for _, c := range to.ChannelIds {
		channels[c] = true
	}
	for _, o := range s.users {
		if o.session == from {
			continue
		}
		var msg *mumbleproto.TextMessage
		switch {
		case private[o.session]:
			msg = &mumbleproto.TextMessage{Actor: proto.Uint32(from), Session: []uint32{o.session}, Message: proto.String(text)}
		case channels[o.channel]:
			msg = &mumbleproto.TextMessage{Actor: proto.Uint32(from), ChannelId: []uint32{o.channel}, Message: proto.String(text)}
		default:
			continue
		}
		b, err := wire.Encode(msg)
		if err == nil {
			o.queue(b, false)
		}
	}
}
