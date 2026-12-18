package voice

import (
	"context"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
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
	// Tree is the channels with their ACLs and groups (ADR-0036).
	Tree() (acl.Tree, error)
	// Statuses set in Ruumble, by certificate hash, expired ones included (ADR-0038).
	Statuses() (map[string]store.Status, error)
	// Equipment of rooms and floors that differs from the defaults (ADR-0038).
	Equipment() (map[uint32]store.Equipment, error)
	// Tasks are the task board's requests (ADR-0038).
	Tasks() ([]*foundationv1.TaskRequest, error)
	// Keys of paired browsers (ADR-0038).
	Keys() ([]store.Key, error)
	// Textures are the registered users' avatars (ADR-0041).
	Textures() (map[uint32][]byte, error)
}

// Mumble's permission bits, as spec/rules/mumble-acl.md Section 2 lists them.
const (
	permWrite            = acl.Write
	permEnter            = acl.Enter
	permSpeak            = acl.Speak
	permMuteDeafen       = acl.MuteDeafen
	permMove             = acl.Move
	permMakeChannel      = acl.MakeChannel
	permLinkChannel      = acl.LinkChannel
	permTextMessage      = acl.TextMessage
	permMakeTempChannel  = acl.MakeTempChannel
	permListen           = acl.Listen
	permKick             = acl.Kick
	permBan              = acl.Ban
	permRegister         = acl.Register
	permSelfRegister     = acl.SelfRegister
	permResetUserContent = acl.ResetUserContent
)

const proposeTimeout = 5 * time.Second

// loadChannels reads the tree and its ACLs from the state. Called with s.mu held.
func (s *Server) loadChannels() {
	s.channels = map[uint32]store.Channel{store.Root: {ID: store.Root, Name: "Root"}}
	s.tree = acl.Tree{store.Root: acl.DefaultRoot()}
	if s.cfg.State == nil {
		return
	}
	if t, err := s.cfg.State.Tree(); err == nil {
		s.tree = t
	} else {
		s.log.Error("reading ACLs", "err", err)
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

// channelState is c as clients see it; the root carries the server's name when one is set (Config.Name).
func (s *Server) channelState(c store.Channel, withLinks bool) *mumbleproto.ChannelState {
	if c.ID == store.Root && s.cfg.Name != "" {
		c.Name = s.cfg.Name
	}
	st := &mumbleproto.ChannelState{
		ChannelId:   proto.Uint32(c.ID),
		Name:        proto.String(c.Name),
		Description: proto.String(c.Description),
		Position:    proto.Int32(c.Position),
		Temporary:   proto.Bool(c.Temporary),
		MaxUsers:    proto.Uint32(c.MaxUsers),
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
		u.send(s.channelState(c, false))
	}
	for _, c := range ordered {
		if len(c.Links) > 0 {
			u.send(&mumbleproto.ChannelState{ChannelId: proto.Uint32(c.ID), Links: append([]uint32{}, c.Links...)})
		}
	}
}

// heardBy is heard, narrowed to the linked channels where the speaker has Speak (spec/rules/mumble-acl.md 6.3).
// Called with s.mu held.
func (s *Server) heardBy(speaker, channel uint32) map[uint32]bool {
	out := s.heard(channel)
	for c := range out {
		if c != channel && s.sessionPerms(speaker, c)&permSpeak == 0 {
			delete(out, c)
		}
	}
	return out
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
	if ch.Statuses || ch.Reset {
		s.loadStatuses()
	}
	if ch.Equipment || ch.Reset {
		s.loadEquipment()
	}
	if ch.Tasks || ch.Reset {
		s.loadTasks()
	}
	if ch.Keys || ch.Reset {
		s.loadKeys()
	}
	if len(ch.Textures) > 0 {
		s.texturesChanged(ch.Textures)
	} else if ch.Reset {
		s.loadTextures()
	}
	for _, e := range ch.TaskEvents {
		s.taskEvent(e)
	}
	for _, e := range ch.BoardEvents {
		for w := range s.boardWatchers {
			select {
			case w <- e:
			default:
			}
		}
	}
	if !ch.Reset {
		// Permissions follow every change: ACLs, groups, channels, registrations (Section 14). After a change to
		// ACLs every client learns again which channels it may enter (7.2, step 9).
		defer func() {
			s.reloadTree()
			if ch.ACL {
				for _, u := range s.users {
					for _, c := range s.orderedChannels() {
						u.send(s.canEnterState(u, c.ID))
					}
				}
			}
		}()
	}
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
		s.broadcast(s.channelState(c, true))
		if !known {
			s.log.Info("channel created", "id", c.ID, "name", c.Name)
			// Users of other nodes who moved into it before it reached this node.
			for _, r := range s.remote {
				if r.s.ChannelId == c.ID {
					s.broadcast(&mumbleproto.UserState{Session: proto.Uint32(r.s.Session), ChannelId: proto.Uint32(c.ID)})
				}
			}
		}
	}
	if len(ch.Removed) > 0 {
		if t, err := s.cfg.State.Tree(); err == nil {
			s.tree = t
		}
	}
	for _, id := range ch.Removed {
		for _, u := range s.users {
			if u.channel != id {
				continue
			}
			// Up from the removed channel's parent to the first channel the user may enter; the root at last (6.1).
			to := ch.MoveTo[id]
			for to != store.Root {
				u.perms = nil
				if s.permsLocked(u, to)&acl.Enter != 0 {
					break
				}
				to = s.channels[to].Parent
			}
			s.enterChannel(u, to)
			s.broadcast(&mumbleproto.UserState{Session: proto.Uint32(u.session), ChannelId: proto.Uint32(to)})
			s.announce(u)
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

// deniedFor tells actor that session (another user) lacks perm in channel (6.1, step 3).
func deniedFor(actor *user, channel, perm, session uint32) {
	actor.send(&mumbleproto.PermissionDenied{
		Type:       mumbleproto.PermissionDenied_Permission.Enum(),
		ChannelId:  proto.Uint32(channel),
		Permission: proto.Uint32(perm),
		Session:    proto.Uint32(session),
	})
}

func deniedText(u *user, reason string) {
	u.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_Text.Enum(), Reason: proto.String(reason)})
}

// propose hands a command to the state and tells u when it is refused. A client's commands go out one after the
// other, in the order it sent them, from a goroutine of their own, so a client whose command waits for a leader
// keeps its voice.
func (s *Server) propose(u *user, cmd *storev1.Command) { s.proposeThen(u, cmd, nil) }

// pending is a change on its way, and what to do once it is made.
type pending struct {
	cmd  *storev1.Command
	then func(*storev1.Result)
}

// proposeThen is propose with a function run after the change was made, on the client's command goroutine.
func (s *Server) proposeThen(u *user, cmd *storev1.Command, then func(*storev1.Result)) {
	cmd.Actor = &storev1.Actor{CertHash: u.certHash, Session: u.session, Name: u.name}
	u.cmdOnce.Do(func() {
		u.cmds = make(chan pending, commandQueue)
		go s.proposeLoop(u)
	})
	select {
	case u.cmds <- pending{cmd, then}:
	default:
		deniedText(u, "Too many changes at once; please wait a moment.")
	}
}

// commandQueue is how many changes of one client may wait for the cluster.
const commandQueue = 64

func (s *Server) proposeLoop(u *user) {
	for {
		var p pending
		select {
		case p = <-u.cmds:
		case <-u.done:
			// A user who left still gets its last commands through, e.g. where it was when it left.
			select {
			case p = <-u.cmds:
			default:
				return
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), proposeTimeout)
		res, err := s.cfg.State.Propose(ctx, p.cmd)
		cancel()
		switch {
		case err != nil:
			deniedText(u, "The change could not be made: "+err.Error())
		case res.Error != "":
			deniedText(u, res.Error)
		case p.then != nil:
			p.then(res)
		}
	}
}

// channelStateFrom creates a channel (no id) or changes one (with id), checked as spec/rules/mumble-acl.md 6.5 and
// 6.6 say.
func (s *Server) channelStateFrom(u *user, st *mumbleproto.ChannelState) {
	if s.cfg.State == nil {
		deniedText(u, "This node keeps no channels.")
		return
	}
	if st.ChannelId == nil {
		s.createChannel(u, st)
		return
	}
	id := st.GetChannelId()
	s.mu.Lock()
	cur, ok := s.channels[id]
	_, newParentOK := s.channels[st.GetParent()]
	s.mu.Unlock()
	if !ok {
		return
	}
	upd := &storev1.UpdateChannel{ChannelId: id}
	if st.Parent != nil && st.GetParent() != cur.Parent && id != store.Root {
		if !newParentOK || s.below(st.GetParent(), id) {
			return // silently, 6.6
		}
		if s.isTemporary(st.GetParent()) {
			u.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_TemporaryChannel.Enum()})
			return
		}
		if !s.has(u, id, permWrite) {
			denied(u, id, permWrite)
			return
		}
		if !s.has(u, st.GetParent(), permMakeChannel) {
			denied(u, st.GetParent(), permMakeChannel)
			return
		}
		upd.ParentId = proto.Uint32(st.GetParent())
	}
	if st.Name != nil || st.Description != nil || st.Position != nil || st.MaxUsers != nil {
		if (st.Name != nil && id == store.Root) || !s.has(u, id, permWrite) {
			denied(u, id, permWrite)
			return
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
		if st.MaxUsers != nil {
			upd.MaxUsers = proto.Uint32(st.GetMaxUsers())
		}
	}
	if len(st.LinksAdd) > 0 || len(st.LinksRemove) > 0 {
		if !s.has(u, id, permLinkChannel) {
			denied(u, id, permLinkChannel)
			return
		}
		for _, other := range st.LinksAdd {
			if !s.has(u, other, permLinkChannel) {
				denied(u, other, permLinkChannel)
				return
			}
		}
		upd.LinkAdd, upd.LinkRemove = st.LinksAdd, st.LinksRemove
	}
	// "links" in a client message is ignored, as Mumble does (6.6).
	s.propose(u, &storev1.Command{Command: &storev1.Command_UpdateChannel{UpdateChannel: upd}})
}

// below says whether channel c is id or below it.
func (s *Server) below(c, id uint32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for seen := 0; seen < len(s.channels)+1; seen++ {
		if c == id {
			return true
		}
		if c == store.Root {
			return false
		}
		c = s.channels[c].Parent
	}
	return false
}

// createChannel checks 6.5 and decides what the creator gets in the new channel: its admin group when registered,
// and an entry with Write and Traverse if it would still lack Write there. The decision is made here, from this
// node's view, and travels in the command (Section 14).
func (s *Server) createChannel(u *user, st *mumbleproto.ChannelState) {
	parent := st.GetParent()
	s.mu.Lock()
	_, ok := s.channels[parent]
	s.mu.Unlock()
	if !ok {
		return
	}
	need := uint32(permMakeChannel)
	if st.GetTemporary() {
		need = permMakeTempChannel
	}
	if !s.has(u, parent, need) {
		denied(u, parent, need)
		return
	}
	if u.userID == 0 && u.certHash == "" {
		u.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_MissingCertificate.Enum(), Session: proto.Uint32(u.session)})
		return
	}
	if s.isTemporary(parent) {
		u.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_TemporaryChannel.Enum()})
		return
	}
	cmd := &storev1.CreateChannel{ParentId: parent, Name: st.GetName(), Description: st.GetDescription(), Position: st.GetPosition(),
		Temporary: st.GetTemporary(), MaxUsers: st.GetMaxUsers()}
	// What the creator would have in the new channel, with an id no channel has.
	const probe = ^uint32(0)
	nc := &acl.Channel{ID: probe, Parent: parent, InheritACLs: true, Groups: map[string]acl.Group{}}
	if u.userID != 0 {
		cmd.AdminUserId = proto.Uint32(u.userID)
		nc.Groups["admin"] = acl.Group{Name: "admin", Inherit: true, Inheritable: true, Add: []int32{int32(u.userID)}}
	}
	s.mu.Lock()
	au := aclUser(u)
	write := s.isAdmin(u) || s.treeWith(nc).Effective(au, probe)&acl.Write != 0
	s.mu.Unlock()
	if !write {
		e := &storev1.ACLEntry{ApplyHere: true, UserId: -1, Grant: acl.Write | acl.Traverse}
		if u.userID != 0 {
			e.UserId = int32(u.userID)
		} else {
			e.Group = "$" + u.certHash
		}
		cmd.CreatorEntry = e
	}
	var then func(*storev1.Result)
	if cmd.Temporary {
		// The creator of a temporary channel goes into it at once, without an Enter check (6.5).
		then = func(res *storev1.Result) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.users[u.session] != u || u.channel == res.ChannelId {
				return
			}
			if _, ok := s.channels[res.ChannelId]; !ok {
				return
			}
			s.enterChannel(u, res.ChannelId)
			s.broadcast(&mumbleproto.UserState{Session: proto.Uint32(u.session), Actor: proto.Uint32(u.session), ChannelId: proto.Uint32(res.ChannelId)})
			s.announce(u)
		}
	}
	s.proposeThen(u, &storev1.Command{Command: &storev1.Command_CreateChannel{CreateChannel: cmd}}, then)
}

// isTemporary says whether a channel is temporary.
func (s *Server) isTemporary(id uint32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.channels[id].Temporary
}

// occupancy is how many users are in a channel, here and on the other nodes. Called with s.mu held.
func (s *Server) occupancy(ch uint32) uint32 {
	var n uint32
	for _, o := range s.users {
		if o.channel == ch {
			n++
		}
	}
	for _, r := range s.remote {
		if r.s.ChannelId == ch {
			n++
		}
	}
	return n
}

// full says whether a channel is full for actor: it has a limit and reached it, and actor lacks Write there
// (6.1). Called with s.mu held.
func (s *Server) full(actor *user, ch uint32) bool {
	limit := s.channels[ch].MaxUsers
	return limit > 0 && s.occupancy(ch) >= limit && s.permsLocked(actor, ch)&permWrite == 0
}

func (s *Server) channelRemove(u *user, rm *mumbleproto.ChannelRemove) {
	if s.cfg.State == nil {
		deniedText(u, "This node keeps no channels.")
		return
	}
	id := rm.GetChannelId()
	if id == store.Root || !s.has(u, id, permWrite) {
		denied(u, id, permWrite)
		return
	}
	s.propose(u, &storev1.Command{Command: &storev1.Command_RemoveChannel{RemoveChannel: &storev1.RemoveChannel{ChannelId: id}}})
}

// enterChannel puts a local user into channel, as 6.1 says happens on every change: priority speaker cleared,
// permissions recomputed, suppress following Speak. Called with s.mu held.
func (s *Server) enterChannel(u *user, channel uint32) {
	u.channel = channel
	u.priority = false
	s.forget(u)
}

// Empty temporary channels are removed through the cluster once nobody has been in them for tempGrace (ADR-0036).
const (
	tempGrace = 2 * time.Second
	tempSweep = 500 * time.Millisecond
)

// sweepTemporary removes empty temporary channels until ctx ends. Every node does it; a second removal of the same
// channel is refused by the store.
func (s *Server) sweepTemporary(ctx context.Context) {
	if s.cfg.State == nil {
		return
	}
	empty := map[uint32]time.Time{}
	t := time.NewTicker(tempSweep)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			var gone []uint32
			s.mu.Lock()
			for id, c := range s.channels {
				if !c.Temporary || s.occupancy(id) > 0 || len(s.descendants(id)) > 0 {
					delete(empty, id)
					continue
				}
				if since, ok := empty[id]; !ok {
					empty[id] = now
				} else if now.Sub(since) >= tempGrace {
					gone = append(gone, id)
					delete(empty, id)
				}
			}
			s.mu.Unlock()
			for _, id := range gone {
				go func() {
					pctx, cancel := context.WithTimeout(ctx, proposeTimeout)
					defer cancel()
					s.cfg.State.Propose(pctx, &storev1.Command{Command: &storev1.Command_RemoveChannel{RemoveChannel: &storev1.RemoveChannel{ChannelId: id}}})
				}()
			}
		}
	}
}
