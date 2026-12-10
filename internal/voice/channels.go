package voice

import (
	"context"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// State is the stored state as the voice server needs it (ADR-0035): the channel tree, and a way to change it
// through Raft, or directly on a node on its own.
type State interface {
	Channels() ([]store.Channel, error)
	Propose(ctx context.Context, cmd *storev1.Command) (*storev1.Result, error)
	// Registered users (ADR-0036).
	UserByCert(hash string) (store.User, bool)
	UserByName(name string) (store.User, bool)
	UserByID(id uint32) (store.User, bool)
	RegisteredUsers() ([]store.User, error)
	Bans() ([]*storev1.Ban, error)
}

// Mumble's permission bits that the node grants.
const (
	permWrite       = 0x1
	permTraverse    = 0x2
	permEnter       = 0x4
	permSpeak       = 0x8
	permMove        = 0x20
	permMakeChannel = 0x40
	permLinkChannel = 0x80
	permWhisper     = 0x100
	permTextMessage = 0x200

	// Everyone, in every channel.
	permissions = permTraverse | permEnter | permSpeak | permWhisper | permTextMessage | permSelfRegister | permListen
	// Admins listed by certificate hash, until ACLs come (ADR-0035).
	adminPermissions = permissions | permWrite | permMove | permMakeChannel | permLinkChannel | permRegister | permMuteDeafen | permKick | permBan
)

const proposeTimeout = 5 * time.Second

func (s *Server) permissionsOf(u *user) uint32 {
	if u.certHash != "" && s.cfg.Admins[u.certHash] {
		return adminPermissions
	}
	return permissions
}

// loadChannels reads the tree from the state. Called with s.mu held.
func (s *Server) loadChannels() {
	s.channels = map[uint32]store.Channel{store.Root: {ID: store.Root, Name: "Root"}}
	if s.cfg.State == nil {
		return
	}
	chs, err := s.cfg.State.Channels()
	if err != nil {
		s.log.Error("reading channels", "err", err)
		return
	}
	for _, c := range chs {
		s.channels[c.ID] = c
	}
}

// orderedChannels returns the channels parents first. Called with s.mu held.
func (s *Server) orderedChannels() []store.Channel {
	ids := make([]uint32, 0, len(s.channels))
	for id := range s.channels {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	done := map[uint32]bool{}
	var out []store.Channel
	var add func(id uint32)
	add = func(id uint32) {
		c, ok := s.channels[id]
		if !ok || done[id] {
			return
		}
		if id != store.Root {
			add(c.Parent)
		}
		done[id] = true
		out = append(out, c)
	}
	for _, id := range ids {
		add(id)
	}
	return out
}

func channelState(c store.Channel, withLinks bool) *mumbleproto.ChannelState {
	st := &mumbleproto.ChannelState{
		ChannelId:   proto.Uint32(c.ID),
		Name:        proto.String(c.Name),
		Description: proto.String(c.Description),
		Position:    proto.Int32(c.Position),
	}
	if c.ID != store.Root {
		st.Parent = proto.Uint32(c.Parent)
	}
	if withLinks {
		st.Links = append([]uint32{}, c.Links...)
	}
	return st
}

// sendChannels sends the whole tree to u: the channels parents first, then their links, as a client needs every
// linked channel before the link. Called with s.mu held.
func (s *Server) sendChannels(u *user) {
	ordered := s.orderedChannels()
	for _, c := range ordered {
		u.send(channelState(c, false))
	}
	for _, c := range ordered {
		if len(c.Links) > 0 {
			u.send(&mumbleproto.ChannelState{ChannelId: proto.Uint32(c.ID), Links: append([]uint32{}, c.Links...)})
		}
	}
}

// heard is the set of channels whose users hear normal speech in channel: the channel and every channel linked to
// it, directly or through others, as Mumble does. Called with s.mu held.
func (s *Server) heard(channel uint32) map[uint32]bool {
	out := map[uint32]bool{channel: true}
	queue := []uint32{channel}
	for len(queue) > 0 {
		c := queue[0]
		queue = queue[1:]
		for _, l := range s.channels[c].Links {
			if !out[l] {
				out[l] = true
				queue = append(queue, l)
			}
		}
	}
	return out
}

// StoreChanged is told by the store after every change: clients get the new state, local users in removed channels
// move to where the store says, and local users whose registration changed take it over.
func (s *Server) StoreChanged(ch store.Change) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.usersChanged(ch)
	if ch.Reset {
		s.loadChannels()
		for _, u := range s.users {
			s.sendChannels(u)
		}
		return
	}
	for _, c := range ch.Updated {
		_, known := s.channels[c.ID]
		s.channels[c.ID] = c
		s.broadcast(channelState(c, true))
		if !known {
			s.log.Info("channel created", "id", c.ID, "name", c.Name)
		}
	}
	for _, id := range ch.Removed {
		to := ch.MoveTo[id]
		for _, u := range s.users {
			if u.channel == id {
				u.channel = to
				s.broadcast(&mumbleproto.UserState{Session: proto.Uint32(u.session), ChannelId: proto.Uint32(to)})
				s.announce(u)
			}
		}
		s.stopListening(id)
		delete(s.channels, id)
		s.broadcast(&mumbleproto.ChannelRemove{ChannelId: proto.Uint32(id)})
		s.log.Info("channel removed", "id", id)
	}
}

func denied(u *user, channel uint32, perm uint32) {
	u.send(&mumbleproto.PermissionDenied{
		Type:       mumbleproto.PermissionDenied_Permission.Enum(),
		ChannelId:  proto.Uint32(channel),
		Permission: proto.Uint32(perm),
		Session:    proto.Uint32(u.session),
	})
}

func deniedText(u *user, reason string) {
	u.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_Text.Enum(), Reason: proto.String(reason)})
}

// propose hands a command to the state and tells u when it is refused. It runs on its own goroutine, so a client
// whose command waits for a leader keeps its voice.
func (s *Server) propose(u *user, cmd *storev1.Command) {
	cmd.Actor = &storev1.Actor{CertHash: u.certHash, Session: u.session, Name: u.name}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), proposeTimeout)
		defer cancel()
		res, err := s.cfg.State.Propose(ctx, cmd)
		switch {
		case err != nil:
			deniedText(u, "The change could not be made: "+err.Error())
		case res.Error != "":
			deniedText(u, res.Error)
		}
	}()
}

// channelState creates a channel (no id) or changes one (with id), for admins only until ACLs.
func (s *Server) channelStateFrom(u *user, st *mumbleproto.ChannelState) {
	if s.cfg.State == nil {
		deniedText(u, "This node keeps no channels.")
		return
	}
	perms := s.permissionsOf(u)
	if st.ChannelId == nil {
		parent := st.GetParent()
		if perms&permMakeChannel == 0 {
			denied(u, parent, permMakeChannel)
			return
		}
		s.propose(u, &storev1.Command{Command: &storev1.Command_CreateChannel{CreateChannel: &storev1.CreateChannel{
			ParentId: parent, Name: st.GetName(), Description: st.GetDescription(), Position: st.GetPosition(),
		}}})
		return
	}
	id := st.GetChannelId()
	needed := uint32(permWrite)
	if len(st.Links) > 0 || len(st.LinksAdd) > 0 || len(st.LinksRemove) > 0 {
		needed |= permLinkChannel
	}
	if perms&needed != needed {
		denied(u, id, needed)
		return
	}
	upd := &storev1.UpdateChannel{ChannelId: id, LinkAdd: st.LinksAdd, LinkRemove: st.LinksRemove}
	if st.Parent != nil {
		upd.ParentId = proto.Uint32(st.GetParent())
	}
	if st.Name != nil {
		upd.Name = proto.String(st.GetName())
	}
	if st.Description != nil {
		upd.Description = proto.String(st.GetDescription())
	}
	if st.Position != nil {
		upd.Position = proto.Int32(st.GetPosition())
	}
	if len(st.Links) > 0 {
		// A full list of links: add what is missing, remove what is not listed.
		s.mu.Lock()
		have := map[uint32]bool{}
		for _, l := range s.channels[id].Links {
			have[l] = true
		}
		s.mu.Unlock()
		want := map[uint32]bool{}
		for _, l := range st.Links {
			want[l] = true
			if !have[l] {
				upd.LinkAdd = append(upd.LinkAdd, l)
			}
		}
		for l := range have {
			if !want[l] {
				upd.LinkRemove = append(upd.LinkRemove, l)
			}
		}
	}
	s.propose(u, &storev1.Command{Command: &storev1.Command_UpdateChannel{UpdateChannel: upd}})
}

func (s *Server) channelRemove(u *user, rm *mumbleproto.ChannelRemove) {
	if s.cfg.State == nil {
		deniedText(u, "This node keeps no channels.")
		return
	}
	if s.permissionsOf(u)&permWrite == 0 {
		denied(u, rm.GetChannelId(), permWrite)
		return
	}
	s.propose(u, &storev1.Command{Command: &storev1.Command_RemoveChannel{RemoveChannel: &storev1.RemoveChannel{ChannelId: rm.GetChannelId()}}})
}

// moveSelf moves u into another channel: live state, not a command (ADR-0035). Moving others comes with ACLs and
// UserCommand (ADR-0032). Called with s.mu held; reports whether it moved.
func (s *Server) moveSelf(u *user, channel uint32) bool {
	if _, ok := s.channels[channel]; !ok || channel == u.channel {
		return false
	}
	u.channel = channel
	return true
}
