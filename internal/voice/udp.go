package voice

import (
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleudp"
	"github.com/ruumble-project/ruumble-foundation/internal/ocb2"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

// Voice over UDP (foundation#5), built from spec/rules/mumble-udp.md in the site office: one UDP socket on the
// client port, every datagram encrypted with the session's OCB2 state, the UDP address of a session learned from the
// first datagram that decrypts with its key, unencrypted server list pings answered. Clients are 1.5 or later
// (ADR-0030), so encrypted traffic is always in the Protobuf format of MumbleUDP.proto (Section 3.2).

const (
	// Largest datagram and plaintext (Section 2.3).
	maxDatagram = 1024
	maxPlain    = maxDatagram - ocb2.Overhead
	// The first byte of a Protobuf ping (Section 8.5).
	udpPing = 1
	// A client switches to the tunnel when it has had no UDP from the server for this long after connecting
	// (Section 10.1); the node then stops sending it UDP too (Section 10.3, [own]).
	udpGrace = 20 * time.Second
)

// udpState is what a user has of UDP. Its fields are guarded by mu, apart from crypt, which is set once at join and
// guards itself.
type udpState struct {
	crypt *ocb2.State
	since time.Time

	mu sync.Mutex
	// addr is the learned UDP address; invalid until the first datagram decrypted.
	addr netip.AddrPort
	// usable: voice goes over UDP once addr is known (Section 10.3); false after the client tunnelled voice or
	// reported it gets nothing over UDP.
	usable bool
}

// newCrypt makes the user's crypt state and the CryptSetup that hands it to the client (Section 5.2).
func (u *user) newCrypt() *mumbleproto.CryptSetup {
	cs := &mumbleproto.CryptSetup{Key: random(ocb2.KeySize), ClientNonce: random(ocb2.NonceSize), ServerNonce: random(ocb2.NonceSize)}
	u.udp.since = time.Now()
	u.udp.usable = true
	u.udp.crypt, _ = ocb2.New(cs.Key, cs.ClientNonce, cs.ServerNonce, u.udp.since)
	return cs
}

// udpTarget is where voice for u goes over UDP, or false for the tunnel.
func (u *user) udpTarget() (netip.AddrPort, bool) {
	u.udp.mu.Lock()
	defer u.udp.mu.Unlock()
	return u.udp.addr, u.udp.usable && u.udp.addr.IsValid() && u.udp.crypt != nil
}

// tunnelled: the client sent voice through TCP, so it is in TCP mode (Section 10.3).
func (u *user) tunnelled() {
	u.udp.mu.Lock()
	u.udp.usable = false
	u.udp.mu.Unlock()
}

// clientPing applies what the client's TCP Ping reports about UDP from the server (Sections 10.1, 10.3): its own
// switch to TCP and back.
func (u *user) clientPing(p *mumbleproto.Ping) {
	if u.udp.crypt == nil || p.Good == nil {
		return
	}
	ours := u.udp.crypt.Stats().Good
	u.udp.mu.Lock()
	defer u.udp.mu.Unlock()
	switch {
	case p.GetGood() == 0 && time.Since(u.udp.since) > udpGrace:
		u.udp.usable = false
	case p.GetGood() > 3 && ours > 3:
		u.udp.usable = true
	}
}

// pingReply is the answer to a client's TCP Ping: its timestamp and the node's counters of packets from it
// (Section 11).
func (u *user) pingReply(p *mumbleproto.Ping) *mumbleproto.Ping {
	out := &mumbleproto.Ping{Timestamp: proto.Uint64(p.GetTimestamp())}
	if u.udp.crypt != nil {
		st := u.udp.crypt.Stats()
		out.Good, out.Late, out.Lost, out.Resync = proto.Uint32(st.Good), proto.Uint32(st.Late), proto.Uint32(st.Lost), proto.Uint32(st.Resync)
	}
	return out
}

// cryptSetup answers a CryptSetup from the client: with client_nonce it is the client's encrypt IV for the node to
// decrypt with; without, the client asks for the node's encrypt IV (Section 5.3).
func (u *user) cryptSetup(m *mumbleproto.CryptSetup) {
	if u.udp.crypt == nil {
		return
	}
	if m.ClientNonce != nil {
		u.udp.crypt.SetDecryptNonce(m.ClientNonce)
		return
	}
	u.send(&mumbleproto.CryptSetup{ServerNonce: u.udp.crypt.EncryptNonce()})
}

// sendVoice sends one voice packet (the UDP payload: type byte and Protobuf body) to the client: over UDP when the
// client's UDP works, else through the TCP tunnel (Section 10.3).
func (u *user) sendVoice(packet []byte) {
	if len(packet) > maxPlain {
		return
	}
	if to, ok := u.udpTarget(); ok && u.srv != nil && u.srv.udp.Load() != nil {
		u.srv.sendUDP(u.udp.crypt.Encrypt(packet), to)
		return
	}
	u.queue(wire.Frame(wire.TypeUDPTunnel, packet), true)
}

// ServeUDP takes datagrams on pc, which listens on the same port as the TCP listener, until ctx ends.
func (s *Server) ServeUDP(ctx context.Context, pc *net.UDPConn) error {
	s.udp.Store(pc)
	go func() {
		<-ctx.Done()
		pc.Close()
	}()
	buf := make([]byte, 2048)
	for {
		n, from, err := pc.ReadFromUDPAddrPort(buf)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if n > maxDatagram || n == 0 {
			continue
		}
		s.datagram(append([]byte{}, buf[:n]...), netip.AddrPortFrom(from.Addr().Unmap(), from.Port()))
	}
}

// datagram handles one datagram from (normalised) from: a known peer's packet, a server list ping, or the first
// packet of a session whose address the node learns (Sections 4, 9).
func (s *Server) datagram(b []byte, from netip.AddrPort) {
	now := time.Now()
	s.mu.Lock()
	peer := s.peers[from]
	var candidates []*user
	if peer == nil {
		for _, u := range s.users {
			if ip, ok := netip.AddrFromSlice(u.addr); ok && ip.Unmap() == from.Addr() && u.udp.crypt != nil {
				candidates = append(candidates, u)
			}
		}
	}
	s.mu.Unlock()

	if peer != nil {
		if plain, ok := peer.udp.crypt.Decrypt(b, now); ok {
			s.udpPacket(peer, plain)
			return
		}
		if !s.serverListPing(b, from) && peer.udp.crypt.ShouldRequestResync(now) {
			peer.send(&mumbleproto.CryptSetup{})
		}
		return
	}
	if s.serverListPing(b, from) {
		return
	}
	// Every session from this IP address may be the sender, also one already bound, whose NAT mapping moved
	// (Section 9, [own]).
	for _, u := range candidates {
		plain, ok := u.udp.crypt.Decrypt(b, now)
		if !ok {
			continue
		}
		s.mu.Lock()
		if s.users[u.session] != u {
			s.mu.Unlock()
			return
		}
		u.udp.mu.Lock()
		if u.udp.addr.IsValid() {
			delete(s.peers, u.udp.addr)
		}
		u.udp.addr = from
		u.udp.mu.Unlock()
		s.peers[from] = u
		s.mu.Unlock()
		s.log.Debug("UDP address learned", "session", u.session, "addr", from)
		s.udpPacket(u, plain)
		return
	}
}

// udpPacket handles a decrypted datagram from u: a ping is echoed over UDP, voice goes the way voice from the tunnel
// goes and shows that the client uses UDP (Sections 8.5, 10.2, 10.3).
func (s *Server) udpPacket(u *user, plain []byte) {
	if len(plain) < 2 && !(len(plain) == 1 && plain[0] == udpPing) {
		return
	}
	switch plain[0] {
	case udpPing:
		var p mumbleudp.Ping
		if proto.Unmarshal(plain[1:], &p) != nil || p.RequestExtendedInformation || p.ServerVersionV2 != 0 {
			return
		}
		if to, ok := u.udpAddr(); ok {
			s.sendUDP(u.udp.crypt.Encrypt(plain), to)
		}
	case udpAudio:
		var a mumbleudp.Audio
		if proto.Unmarshal(plain[1:], &a) != nil || len(a.OpusData) == 0 {
			return
		}
		u.udp.mu.Lock()
		u.udp.usable = true
		u.udp.mu.Unlock()
		s.voice(u, plain)
	}
}

func (u *user) udpAddr() (netip.AddrPort, bool) {
	u.udp.mu.Lock()
	defer u.udp.mu.Unlock()
	return u.udp.addr, u.udp.addr.IsValid()
}

// forgetUDP removes u's address when it leaves. Called with s.mu held.
func (s *Server) forgetUDP(u *user) {
	u.udp.mu.Lock()
	defer u.udp.mu.Unlock()
	if u.udp.addr.IsValid() && s.peers[u.udp.addr] == u {
		delete(s.peers, u.udp.addr)
	}
}

// serverListPing answers an unencrypted server list ping, in the format it came in (Section 4); false when b is none.
func (s *Server) serverListPing(b []byte, to netip.AddrPort) bool {
	users := uint32(s.Users() + s.Remote())
	switch {
	case len(b) == 12 && binary.BigEndian.Uint32(b) == 0:
		out := make([]byte, 24)
		binary.BigEndian.PutUint32(out, announcedV1)
		copy(out[4:12], b[4:12])
		binary.BigEndian.PutUint32(out[12:], users)
		binary.BigEndian.PutUint32(out[16:], s.cfg.MaxUsers)
		binary.BigEndian.PutUint32(out[20:], s.cfg.MaxBandwidth)
		s.sendUDP(out, to)
		return true
	case len(b) >= 1 && b[0] == udpPing:
		var p mumbleudp.Ping
		if proto.Unmarshal(b[1:], &p) != nil || !p.RequestExtendedInformation {
			return false
		}
		body, err := proto.Marshal(&mumbleudp.Ping{
			Timestamp: p.Timestamp, ServerVersionV2: announced, UserCount: users, MaxUserCount: s.cfg.MaxUsers, MaxBandwidthPerUser: s.cfg.MaxBandwidth,
		})
		if err != nil {
			return false
		}
		s.sendUDP(append([]byte{udpPing}, body...), to)
		return true
	}
	return false
}

func (s *Server) sendUDP(b []byte, to netip.AddrPort) {
	if pc := s.udp.Load(); pc != nil {
		pc.WriteToUDPAddrPort(b, to)
	}
}
