package voice

import (
	"net"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// Mumble's ban list writes times like Qt's ISO dates, without zone.
const banTime = "2006-01-02T15:04:05"

// isBanned checks a connecting client against the stored list (ADR-0036).
func (s *Server) isBanned(u *user) (*storev1.Ban, bool) {
	if s.cfg.State == nil {
		return nil, false
	}
	bans, err := s.cfg.State.Bans()
	if err != nil {
		s.log.Error("reading bans", "err", err)
		return nil, false
	}
	return store.Banned(bans, u.certHash, u.addr, time.Now().UnixMilli())
}

// ban adds a ban for the user a kick names: its certificate and its address, for ever, as Mumble's kick dialog
// does. The user may be on another node; certificate and address are in the live state.
func (s *Server) ban(actor *user, rm *mumbleproto.UserRemove) {
	if s.cfg.State == nil {
		deniedText(actor, "This node keeps no bans.")
		return
	}
	s.mu.Lock()
	b := &storev1.Ban{Reason: rm.GetReason(), StartUnixMs: time.Now().UnixMilli(), Mask: 128}
	if o := s.users[rm.GetSession()]; o != nil {
		b.Name, b.CertHash, b.Address = o.name, o.certHash, o.addr.To16()
	} else if r := s.remote[rm.GetSession()]; r != nil {
		b.Name, b.CertHash, b.Address = r.s.Name, r.s.CertHash, r.s.Address
	}
	s.mu.Unlock()
	if len(b.Address) != 16 {
		b.Address, b.Mask = nil, 0
	}
	s.propose(actor, &storev1.Command{Command: &storev1.Command_AddBan{AddBan: &storev1.AddBan{Ban: b}}})
}

// banList answers Mumble's ban dialog: a query gets the list, a list replaces it. Needs Ban.
func (s *Server) banList(u *user, l *mumbleproto.BanList) {
	if s.cfg.State == nil {
		deniedText(u, "This node keeps no bans.")
		return
	}
	if s.permissionsOf(u)&permBan == 0 {
		denied(u, store.Root, permBan)
		return
	}
	if l.GetQuery() {
		bans, err := s.cfg.State.Bans()
		if err != nil {
			deniedText(u, "The ban list could not be read.")
			return
		}
		out := &mumbleproto.BanList{}
		for _, b := range bans {
			addr := b.Address
			if len(addr) == 0 {
				addr = make([]byte, 16)
			}
			out.Bans = append(out.Bans, &mumbleproto.BanList_BanEntry{
				Address: addr, Mask: proto.Uint32(b.Mask), Name: proto.String(b.Name), Hash: proto.String(b.CertHash),
				Reason: proto.String(b.Reason), Start: proto.String(time.UnixMilli(b.StartUnixMs).UTC().Format(banTime)),
				Duration: proto.Uint32(b.Duration),
			})
		}
		u.send(out)
		return
	}
	set := &storev1.SetBans{}
	for _, e := range l.Bans {
		b := &storev1.Ban{Address: e.Address, Mask: e.GetMask(), Name: e.GetName(), CertHash: e.GetHash(), Reason: e.GetReason(), Duration: e.GetDuration()}
		if t, err := time.Parse(banTime, e.GetStart()); err == nil {
			b.StartUnixMs = t.UnixMilli()
		} else {
			b.StartUnixMs = time.Now().UnixMilli()
		}
		// The dialog sends zero addresses for bans by certificate only.
		if net.IP(b.Address).IsUnspecified() || e.GetMask() == 0 {
			b.Address, b.Mask = nil, 0
		}
		set.Bans = append(set.Bans, b)
	}
	s.propose(u, &storev1.Command{Command: &storev1.Command_SetBans{SetBans: set}})
}
