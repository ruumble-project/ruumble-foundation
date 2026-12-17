package voice

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleudp"
	"github.com/ruumble-project/ruumble-foundation/internal/ocb2"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

// udpClient is a joined client that also speaks UDP, as a Mumble client does (spec/rules/mumble-udp.md).
type udpClient struct {
	*client
	session uint32
	crypt   *ocb2.State
	pc      *net.UDPConn
}

func joinUDP(t *testing.T, addr, name string) *udpClient {
	t.Helper()
	c := dial(t, addr)
	c.hello(1<<48|6<<32, name)
	var cs mumbleproto.CryptSetup
	if err := proto.Unmarshal(c.until(wire.TypeCryptSetup), &cs); err != nil {
		t.Fatal(err)
	}
	var sync mumbleproto.ServerSync
	if err := proto.Unmarshal(c.until(wire.TypeServerSync), &sync); err != nil {
		t.Fatal(err)
	}
	// The client decrypts with the server nonce and encrypts with the client nonce.
	crypt, err := ocb2.New(cs.Key, cs.ServerNonce, cs.ClientNonce, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	ua, _ := net.ResolveUDPAddr("udp", addr)
	pc, err := net.DialUDP("udp", nil, ua)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	return &udpClient{client: c, session: sync.GetSession(), crypt: crypt, pc: pc}
}

func (u *udpClient) sendUDP(plain []byte) {
	u.t.Helper()
	if _, err := u.pc.Write(u.crypt.Encrypt(plain)); err != nil {
		u.t.Fatal(err)
	}
}

// readUDP returns the next datagram that decrypts, or nil after the wait.
func (u *udpClient) readUDP(wait time.Duration) []byte {
	buf := make([]byte, 2048)
	u.pc.SetReadDeadline(time.Now().Add(wait))
	for {
		n, err := u.pc.Read(buf)
		if err != nil {
			return nil
		}
		if p, ok := u.crypt.Decrypt(buf[:n], time.Now()); ok {
			return p
		}
	}
}

func udpPingPacket(ts uint64) []byte {
	b, _ := proto.Marshal(&mumbleudp.Ping{Timestamp: ts})
	return append([]byte{udpPing}, b...)
}

func TestUDPPingEchoAndVoice(t *testing.T) {
	_, addr := start(t)
	a := joinUDP(t, addr, "alice")
	b := joinUDP(t, addr, "bob")
	a.until(wire.TypeUserState)

	// Before bob's UDP address is known, voice to him goes through the tunnel.
	a.sendUDP(audio(1, targetNormal))
	if got := readAudio(t, b.client); got.FrameNumber != 1 || got.SenderSession != a.session {
		t.Fatalf("tunnelled voice %v", got)
	}

	// A UDP ping teaches the node bob's address and comes back over UDP.
	b.sendUDP(udpPingPacket(1000))
	if p := b.readUDP(2 * time.Second); !bytes.Equal(p, udpPingPacket(1000)) {
		t.Fatalf("ping echo %x", p)
	}
	// Now voice reaches bob over UDP.
	a.sendUDP(audio(2, targetNormal))
	p := b.readUDP(2 * time.Second)
	var got mumbleudp.Audio
	if len(p) == 0 || p[0] != udpAudio || proto.Unmarshal(p[1:], &got) != nil || got.FrameNumber != 2 || got.SenderSession != a.session || got.GetContext() != contextNormal {
		t.Fatalf("voice over UDP %x", p)
	}

	// The TCP ping reply reports what the node received from bob: one ping.
	b.send(&mumbleproto.Ping{Timestamp: proto.Uint64(77)})
	var reply mumbleproto.Ping
	proto.Unmarshal(b.until(wire.TypePing), &reply)
	if reply.GetTimestamp() != 77 || reply.GetGood() != 1 || reply.Good == nil {
		t.Errorf("ping reply %v", &reply)
	}

	// Bob tunnels voice: he is in TCP mode, so voice to him goes through the tunnel again.
	b.sendRaw(wire.TypeUDPTunnel, audio(3, targetNormal))
	// Alice hears frame 3 only once the node took bob's tunnelled packet, so her next frame cannot overtake it.
	if a.readUDP(2*time.Second) == nil {
		t.Fatal("alice did not hear bob's tunnelled frame")
	}
	a.sendUDP(audio(4, targetNormal))
	if got := readAudio(t, b.client); got.FrameNumber != 4 {
		t.Errorf("after tunnelling %v", got)
	}
	// His UDP voice switches it back.
	b.sendUDP(audio(5, targetNormal))
	a.sendUDP(audio(6, targetNormal))
	if p := b.readUDP(2 * time.Second); p == nil {
		t.Error("no UDP voice after bob used UDP again")
	}
}

func TestUDPResync(t *testing.T) {
	_, addr := start(t)
	a := joinUDP(t, addr, "alice")
	a.sendUDP(udpPingPacket(1))
	if a.readUDP(2*time.Second) == nil {
		t.Fatal("no echo")
	}
	// The client asks for the node's encrypt IV.
	a.send(&mumbleproto.CryptSetup{})
	var cs mumbleproto.CryptSetup
	proto.Unmarshal(a.until(wire.TypeCryptSetup), &cs)
	if len(cs.ServerNonce) != 16 || cs.Key != nil || cs.ClientNonce != nil {
		t.Fatalf("answer %v", &cs)
	}
	// The client tells the node its encrypt IV after jumping far ahead: the node follows and counts a resync.
	for i := 0; i < 300; i++ {
		a.crypt.Encrypt(nil)
	}
	a.send(&mumbleproto.CryptSetup{ClientNonce: a.crypt.EncryptNonce()})
	a.send(&mumbleproto.Ping{Timestamp: proto.Uint64(0)}) // the node has taken the nonce once it answers this
	a.until(wire.TypePing)
	a.sendUDP(udpPingPacket(2))
	if p := a.readUDP(2 * time.Second); !bytes.Equal(p, udpPingPacket(2)) {
		t.Fatalf("echo after resync %x", p)
	}
	a.send(&mumbleproto.Ping{Timestamp: proto.Uint64(1)})
	var reply mumbleproto.Ping
	proto.Unmarshal(a.until(wire.TypePing), &reply)
	if reply.GetResync() != 1 || reply.GetGood() != 2 {
		t.Errorf("ping reply %v", &reply)
	}
}

func TestServerListPing(t *testing.T) {
	_, addr := start(t)
	join(t, addr, "alice")
	ua, _ := net.ResolveUDPAddr("udp", addr)
	pc, err := net.DialUDP("udp", nil, ua)
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	read := func() []byte {
		buf := make([]byte, 100)
		pc.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, err := pc.Read(buf)
		if err != nil {
			t.Fatal(err)
		}
		return buf[:n]
	}
	pc.Write([]byte{0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8})
	legacy := read()
	if len(legacy) != 24 || binary.BigEndian.Uint32(legacy) != announcedV1 || !bytes.Equal(legacy[4:12], []byte{1, 2, 3, 4, 5, 6, 7, 8}) || binary.BigEndian.Uint32(legacy[12:]) != 1 {
		t.Errorf("legacy answer %x", legacy)
	}
	req, _ := proto.Marshal(&mumbleudp.Ping{Timestamp: 1000, RequestExtendedInformation: true})
	pc.Write(append([]byte{udpPing}, req...))
	b := read()
	var p mumbleudp.Ping
	if b[0] != udpPing || proto.Unmarshal(b[1:], &p) != nil || p.Timestamp != 1000 || p.ServerVersionV2 != announced || p.UserCount != 1 || p.RequestExtendedInformation {
		t.Errorf("protobuf answer %v", &p)
	}
}

// A client whose UDP port changes (a NAT mapping moved) is found again at the new one (Section 9, [own]).
func TestUDPAddressMoves(t *testing.T) {
	_, addr := start(t)
	a := joinUDP(t, addr, "alice")
	a.sendUDP(udpPingPacket(1))
	if a.readUDP(2*time.Second) == nil {
		t.Fatal("no echo")
	}
	ua, _ := net.ResolveUDPAddr("udp", addr)
	moved, err := net.DialUDP("udp", nil, ua)
	if err != nil {
		t.Fatal(err)
	}
	old := a.pc
	a.pc = moved
	defer old.Close()
	a.sendUDP(udpPingPacket(2))
	if p := a.readUDP(2 * time.Second); !bytes.Equal(p, udpPingPacket(2)) {
		t.Fatalf("echo at the new port %x", p)
	}
	// A replay of an old packet from yet another port moves nothing.
	replay := a.crypt.Encrypt(udpPingPacket(3))
	moved.Write(replay)
	if a.readUDP(2*time.Second) == nil {
		t.Fatal("no echo of 3")
	}
	other, _ := net.DialUDP("udp", nil, ua)
	defer other.Close()
	other.Write(replay)
	a.sendUDP(udpPingPacket(4))
	if p := a.readUDP(2 * time.Second); !bytes.Equal(p, udpPingPacket(4)) {
		t.Fatalf("replay moved the address: %x", p)
	}
}
