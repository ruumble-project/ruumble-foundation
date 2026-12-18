package voice

import (
	"net"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// The live state for the service's Watch (ADR-0038): everything a Mumble client would see, everyone on every node,
// and each person's permissions the service needs to build their view.

// Live is the current live state. The version in ServerInfo is left to the caller.
func (s *Server) Live() *foundationv1.Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := &foundationv1.Snapshot{Server: &foundationv1.ServerInfo{}}
	if root, ok := s.channels[store.Root]; ok {
		snap.Server.Name = root.Name
		if s.cfg.Name != "" {
			snap.Server.Name = s.cfg.Name
		}
	}
	ids := make([]uint32, 0, len(s.channels))
	for id := range s.channels {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		c := s.channels[id]
		ch := &foundationv1.Channel{
			Id:          c.ID,
			Name:        s.channelState(c, false).GetName(),
			Position:    c.Position,
			Links:       append([]uint32{}, c.Links...),
			Temporary:   c.Temporary,
			Description: c.Description,
		}
		sort.Slice(ch.Links, func(i, j int) bool { return ch.Links[i] < ch.Links[j] })
		if id != store.Root {
			ch.Parent = proto.Uint32(c.Parent)
		}
		snap.Channels = append(snap.Channels, ch)
	}
	now := time.Now()
	status := func(certHash string) *foundationv1.UserStatus {
		st, ok := s.statuses[certHash]
		if !ok || certHash == "" || !st.LiveAt(now.UnixMilli()) {
			return nil
		}
		out := &foundationv1.UserStatus{Text: st.Text}
		if st.UntilMs != 0 {
			out.UntilUnixMs = proto.Int64(st.UntilMs)
		}
		return out
	}
	for _, u := range s.users {
		lu := &foundationv1.User{
			Session:             u.session,
			CertHash:            u.certHash,
			Name:                u.name,
			ChannelId:           u.channel,
			Mute:                u.smute,
			Deaf:                u.sdeaf,
			Suppress:            u.suppress,
			SelfMute:            u.mute,
			SelfDeaf:            u.deaf,
			PrioritySpeaker:     u.priority,
			ListeningChannelIds: u.listeningIDs(),
			Address:             address16(u.addr),
			IdleMinutes:         uint32(now.Sub(time.Unix(0, u.lastTalk.Load())) / time.Minute),
			Node:                s.cfg.Node,
			Permissions:         s.livePerms(u.session, ids),
			Status:              status(u.certHash),
		}
		if u.userID != 0 {
			lu.TextureHash = s.textures[u.userID].hexHash()
		}
		if u.userID != 0 {
			lu.UserId = proto.Uint32(u.userID)
		}
		snap.Users = append(snap.Users, lu)
	}
	for _, r := range s.remote {
		rs := r.s
		lu := &foundationv1.User{
			Session:             rs.Session,
			CertHash:            rs.CertHash,
			UserId:              rs.UserId,
			Name:                rs.Name,
			ChannelId:           rs.ChannelId,
			Mute:                rs.Mute,
			Deaf:                rs.Deaf,
			Suppress:            rs.Suppress,
			SelfMute:            rs.SelfMute,
			SelfDeaf:            rs.SelfDeaf,
			PrioritySpeaker:     rs.PrioritySpeaker,
			Recording:           rs.Recording,
			ListeningChannelIds: append([]uint32{}, rs.ListeningChannelIds...),
			Address:             append([]byte{}, rs.Address...),
			Node:                r.node,
			Permissions:         s.livePerms(rs.Session, ids),
			Status:              status(rs.CertHash),
		}
		if rs.UserId != nil {
			lu.TextureHash = s.textures[rs.GetUserId()].hexHash()
		}
		sort.Slice(lu.ListeningChannelIds, func(i, j int) bool { return lu.ListeningChannelIds[i] < lu.ListeningChannelIds[j] })
		snap.Users = append(snap.Users, lu)
	}
	sort.Slice(snap.Users, func(i, j int) bool { return snap.Users[i].Session < snap.Users[j].Session })
	for _, k := range s.keys {
		snap.Keys = append(snap.Keys, proto.Clone(k).(*foundationv1.DeviceKey))
	}
	for _, r := range s.tasks {
		snap.TaskRequests = append(snap.TaskRequests, proto.Clone(r).(*foundationv1.TaskRequest))
	}
	for _, id := range ids {
		if e, ok := s.equipment[id]; ok {
			snap.Equipment = append(snap.Equipment, &foundationv1.ChannelEquipment{ChannelId: id, Equipment: EquipmentProto(e)})
		}
	}
	return snap
}

// EquipmentProto is e as the API has it.
func EquipmentProto(e store.Equipment) *foundationv1.Equipment {
	return &foundationv1.Equipment{Binders: e.Binders, Taskboard: e.Taskboard, WaveMinutes: e.WaveMinutes, ClearDays: e.ClearDays}
}

// loadEquipment reads the equipment from the store. Called with s.mu held, or before the server runs.
func (s *Server) loadEquipment() {
	if s.cfg.State == nil {
		return
	}
	e, err := s.cfg.State.Equipment()
	if err != nil {
		s.log.Error("reading equipment", "err", err)
		return
	}
	s.equipment = e
	s.liveChanged()
}

// SessionWrite says whether session belongs to the person with certHash, connected to any node of the cluster,
// and has Mumble's Write permission on channel: what the API checks before a command that needs it (ADR-0031).
func (s *Server) SessionWrite(certHash string, session, channel uint32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	var hash string
	if u := s.users[session]; u != nil {
		hash = u.certHash
	} else if r := s.remote[session]; r != nil {
		hash = r.s.CertHash
	}
	return hash != "" && hash == certHash && s.sessionPerms(session, channel)&acl.Write != 0
}

// Channels is the channel tree as the node knows it, for the API's checks.
func (s *Server) Channels() map[uint32]store.Channel {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[uint32]store.Channel, len(s.channels))
	for id, c := range s.channels {
		out[id] = c
	}
	return out
}

// loadStatuses reads the statuses from the store and wakes the watchers again when the next one expires, so the
// snapshot loses it at once. Called with s.mu held, or before the server runs.
func (s *Server) loadStatuses() {
	if s.cfg.State == nil {
		return
	}
	st, err := s.cfg.State.Statuses()
	if err != nil {
		s.log.Error("reading statuses", "err", err)
		return
	}
	s.statuses = st
	s.liveChanged()
	s.scheduleStatusExpiry()
}

// scheduleStatusExpiry sets the timer for the next status to expire. Called with s.mu held.
func (s *Server) scheduleStatusExpiry() {
	if s.statusTimer != nil {
		s.statusTimer.Stop()
		s.statusTimer = nil
	}
	now := time.Now().UnixMilli()
	var next int64
	for _, st := range s.statuses {
		if st.UntilMs > now && (next == 0 || st.UntilMs < next) {
			next = st.UntilMs
		}
	}
	if next == 0 {
		return
	}
	s.statusTimer = time.AfterFunc(time.Duration(next-now)*time.Millisecond+10*time.Millisecond, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.liveChanged()
		s.scheduleStatusExpiry()
	})
}

// livePerms is what the service needs of a session's permissions over the given channels. Called with s.mu held.
func (s *Server) livePerms(session uint32, channels []uint32) *foundationv1.Permissions {
	p := &foundationv1.Permissions{WriteRoot: s.sessionPerms(session, store.Root)&acl.Write != 0}
	for _, id := range channels {
		bits := s.sessionPerms(session, id)
		if bits&permEnter == 0 {
			p.EnterDenied = append(p.EnterDenied, id)
		}
		if bits&acl.Listen == 0 {
			p.ListenDenied = append(p.ListenDenied, id)
		}
		if bits&acl.Write != 0 {
			p.WriteGranted = append(p.WriteGranted, id)
		}
	}
	return p
}

// address16 is ip in 16 bytes, IPv4 mapped into IPv6; empty without an address.
func address16(ip net.IP) []byte {
	if b := ip.To16(); b != nil {
		return append([]byte{}, b...)
	}
	return nil
}

// LiveChanges returns a channel that receives a signal after the live state may have changed, and a function to
// stop receiving. Signals are coalesced: a slow reader gets one for many changes.
func (s *Server) LiveChanges() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	if s.watchers == nil {
		s.watchers = map[chan struct{}]bool{}
	}
	s.watchers[ch] = true
	s.mu.Unlock()
	return ch, func() {
		s.mu.Lock()
		delete(s.watchers, ch)
		s.mu.Unlock()
	}
}

// liveChanged signals every watcher. Called with s.mu held.
func (s *Server) liveChanged() {
	for ch := range s.watchers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// loadTasks reads the task board's requests from the store. Called with s.mu held, or before the server runs.
func (s *Server) loadTasks() {
	if s.cfg.State == nil {
		return
	}
	t, err := s.cfg.State.Tasks()
	if err != nil {
		s.log.Error("reading task board", "err", err)
		return
	}
	s.tasks = t
	s.liveChanged()
}

// loadKeys reads the keys of paired browsers from the store. Called with s.mu held, or before the server runs.
func (s *Server) loadKeys() {
	if s.cfg.State == nil {
		return
	}
	keys, err := s.cfg.State.Keys()
	if err != nil {
		s.log.Error("reading keys", "err", err)
		return
	}
	s.keys = s.keys[:0:0]
	for _, k := range keys {
		s.keys = append(s.keys, k.Proto())
	}
	s.liveChanged()
}

// TaskEvents returns a channel that receives what happens on the task boards, and a function to stop receiving. A
// reader that falls 64 events behind loses the oldest ones. Events come before the snapshot that holds their change.
func (s *Server) TaskEvents() (<-chan *foundationv1.TaskEvent, func()) {
	ch := make(chan *foundationv1.TaskEvent, 64)
	s.mu.Lock()
	if s.eventWatchers == nil {
		s.eventWatchers = map[chan *foundationv1.TaskEvent]bool{}
	}
	s.eventWatchers[ch] = true
	s.mu.Unlock()
	return ch, func() {
		s.mu.Lock()
		delete(s.eventWatchers, ch)
		s.mu.Unlock()
	}
}

// taskEvent passes e to every event watcher. Called with s.mu held.
func (s *Server) taskEvent(e *foundationv1.TaskEvent) {
	for ch := range s.eventWatchers {
		select {
		case ch <- e:
		default:
		}
	}
}

// SessionAt is where the session of the person with certHash is, connected to any node, and their name there.
func (s *Server) SessionAt(certHash string, session uint32) (channel uint32, name string, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if u := s.users[session]; u != nil && u.certHash != "" && u.certHash == certHash {
		return u.channel, u.name, true
	}
	if r := s.remote[session]; r != nil && r.s.CertHash != "" && r.s.CertHash == certHash {
		return r.s.ChannelId, r.s.Name, true
	}
	return 0, "", false
}

// SessionEnter says whether session belongs to the person with certHash and may enter channel.
func (s *Server) SessionEnter(certHash string, session, channel uint32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	var hash string
	if u := s.users[session]; u != nil {
		hash = u.certHash
	} else if r := s.remote[session]; r != nil {
		hash = r.s.CertHash
	}
	return hash != "" && hash == certHash && s.sessionPerms(session, channel)&permEnter != 0
}

// Connected is the name of someone with certHash connected to any node.
func (s *Server) Connected(certHash string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, u := range s.users {
		if certHash != "" && u.certHash == certHash {
			return u.name, true
		}
	}
	for _, r := range s.remote {
		if certHash != "" && r.s.CertHash == certHash {
			return r.s.Name, true
		}
	}
	return "", false
}

// BoardEvents returns a channel that receives what happens on the boards, and a function to stop receiving; a reader
// 64 events behind loses the oldest.
func (s *Server) BoardEvents() (<-chan *foundationv1.BoardEvent, func()) {
	ch := make(chan *foundationv1.BoardEvent, 64)
	s.mu.Lock()
	if s.boardWatchers == nil {
		s.boardWatchers = map[chan *foundationv1.BoardEvent]bool{}
	}
	s.boardWatchers[ch] = true
	s.mu.Unlock()
	return ch, func() {
		s.mu.Lock()
		delete(s.boardWatchers, ch)
		s.mu.Unlock()
	}
}
