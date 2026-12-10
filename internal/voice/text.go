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
	if text == "" {
		return
	}
	// spec/rules/mumble-acl.md 6.7: everything is checked before anything is delivered.
	s.mu.Lock()
	for _, c := range append(append([]uint32{}, m.ChannelId...), m.TreeId...) {
		if _, ok := s.channels[c]; !ok {
			s.mu.Unlock()
			return // an unknown channel drops the whole message
		}
	}
	to := &nodev1.Recipients{}
	channels := map[uint32]bool{}
	for _, c := range m.ChannelId {
		if s.permsLocked(u, c)&permTextMessage == 0 {
			s.mu.Unlock()
			denied(u, c, permTextMessage)
			return
		}
		channels[c] = true
	}
	for _, top := range m.TreeId {
		if s.permsLocked(u, top)&permTextMessage == 0 {
			s.mu.Unlock()
			denied(u, top, permTextMessage)
			return
		}
		// Below the top, a channel without TextMessage is skipped with everything below it.
		var walk func(c uint32)
		walk = func(c uint32) {
			channels[c] = true
			for id, ch := range s.channels {
				if id != c && ch.Parent == c && id != 0 && s.permsLocked(u, id)&permTextMessage != 0 {
					walk(id)
				}
			}
		}
		walk(top)
	}
	for _, id := range m.Session {
		rc, ok := s.channelOf(id)
		if !ok {
			continue
		}
		if s.permsLocked(u, rc)&permTextMessage == 0 {
			s.mu.Unlock()
			denied(u, rc, permTextMessage)
			return
		}
		to.Sessions = append(to.Sessions, id)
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
