// Package voice is the side of a node that Mumble clients talk to: it accepts their TLS connections, runs the
// handshake, keeps the list of users in step and forwards voice between them.
//
// Voice goes over UDP with OCB2 (udp.go) or, when a client's UDP does not work, through the TCP tunnel. With an
// interconnect (Config.Mesh) the node shows the users of the other nodes and exchanges voice with them (ADR-0032).
// Clients older than Mumble 1.5 are turned away (ADR-0030), so voice is always in the Protobuf format of
// MumbleUDP.proto.
package voice

import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleudp"
	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

// Version 1.6.0 in the v2 encoding (major << 48 | minor << 32 | patch << 16), which is what the node announces.
const announced = 1<<48 | 6<<32

// The same in the v1 encoding (major << 16 | minor << 8 | patch), for Version and the legacy server list ping.
const announcedV1 = 1<<16 | 6<<8

// Oldest accepted client: Mumble 1.5.0 (ADR-0030).
const oldest = 1<<48 | 5<<32

const (
	// A client that sends nothing for this long is gone. Mumble clients ping every few seconds.
	idleTimeout = 30 * time.Second
	// Time a client has to finish the handshake.
	handshakeTimeout = 10 * time.Second
	writeTimeout     = 10 * time.Second
	// Messages queued for one client; a client this far behind loses voice, then the connection.
	queueLen = 512
)

// First byte of a voice packet in the Protobuf format.
const udpAudio = 0

// Audio targets a client may send to.
const (
	targetNormal   = 0
	targetLoopback = 31
)

// Config sets up a server.
type Config struct {
	TLS     *tls.Config
	Welcome string
	// MaxBandwidth announced to clients, in bits per second.
	MaxBandwidth uint32
	Log          *slog.Logger
	// Node is this node's number, 1 to 255, the top 8 bits of every session id it hands out. Defaults to 1.
	Node uint32
	// Mesh connects the node to the others; nil for a node on its own.
	Mesh Interconnect
	// Grace is how long the sessions of a lost peer stay visible (ADR-0032). Defaults to 10 s.
	Grace time.Duration
	// State holds the channel tree and changes it (ADR-0035); nil keeps the root channel only.
	State State
	// Admins are certificate hashes that may change channels until ACLs come (ADR-0035).
	Admins map[string]bool
	// Name is shown as the root channel's name, as Murmur's registerName; empty: the stored name.
	Name string
	// DefaultChannel is where people arrive who have no last channel they may enter (Murmur's defaultchannel);
	// the root when it is 0 or not there.
	DefaultChannel uint32
	// MaxUsers is the most people connected to the cluster at once (Murmur's users); 0: no limit.
	MaxUsers uint32
	// ImageMessageLength limits an avatar in bytes and is announced to clients (spec/rules/mumble-textures.md 4.1);
	// 0: no limit.
	ImageMessageLength uint32
	// Password is the server password (Murmur's serverpassword) that people who are not registered must give;
	// empty: none (spec/rules/mumble-server-password.md).
	Password string
}

// Server holds the users connected to this node.
type Server struct {
	cfg Config
	log *slog.Logger

	mu      sync.Mutex
	counter uint32
	users   map[uint32]*user
	remote  map[uint32]*remote
	grace   map[uint32]*time.Timer
	seen    seen
	// minority is set while the node sees no majority of the cluster: it takes no clients (ADR-0032).
	minority bool
	// draining is set once the node prepares to stop: it takes no new clients (ADR-0039, step 3).
	draining bool
	// gate is told when minority or draining changes, so ServeGated opens or closes the client port.
	gate chan struct{}
	// textures are the registered users' avatars, by user id (textures.go).
	textures map[uint32]texture
	channels map[uint32]store.Channel
	// tree is the channels with their ACLs and groups, for evaluating permissions (ADR-0036).
	tree acl.Tree
	// udp is the socket for voice over UDP and peers the sessions by their learned UDP address (udp.go).
	udp   atomic.Pointer[net.UDPConn]
	peers map[netip.AddrPort]*user
	// watchers are told when the live state may have changed (live.go).
	watchers map[chan struct{}]bool
	// statuses set in Ruumble by certificate hash, expired ones included, and the timer for the next expiry (live.go).
	statuses    map[string]store.Status
	statusTimer *time.Timer
	// equipment of rooms and floors that differs from the defaults (live.go).
	equipment map[uint32]store.Equipment
	// tasks are the task board's requests; eventWatchers get its events (live.go).
	tasks []*foundationv1.TaskRequest
	// keys of paired browsers, as the snapshot carries them (live.go).
	keys          []*foundationv1.DeviceKey
	eventWatchers map[chan *foundationv1.TaskEvent]bool
	boardWatchers map[chan *foundationv1.BoardEvent]bool
}

// New makes a server; Serve starts it.
func New(cfg Config) *Server {
	if cfg.MaxBandwidth == 0 {
		cfg.MaxBandwidth = 558000
	}
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	if cfg.Node == 0 {
		cfg.Node = 1
	}
	if cfg.Grace == 0 {
		cfg.Grace = 10 * time.Second
	}
	s := &Server{
		cfg:     cfg,
		log:     log,
		counter: randomCounter(),
		users:   map[uint32]*user{},
		remote:  map[uint32]*remote{},
		grace:   map[uint32]*time.Timer{},
		peers:   map[netip.AddrPort]*user{},
		// In a cluster the node takes clients once the mesh reports a majority.
		minority: cfg.Mesh != nil,
		gate:     make(chan struct{}, 1),
	}
	s.loadChannels()
	s.loadStatuses()
	s.loadEquipment()
	s.loadTasks()
	s.loadKeys()
	s.loadTextures()
	return s
}

// Serve accepts clients on ln until ctx ends, closing and opening the port at ln's address as ServeGated does.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	addr := ln.Addr().String()
	return s.ServeGated(ctx, ln, func() (net.Listener, error) { return net.Listen("tcp", addr) })
}

// ServeGated accepts clients while the node serves: with a majority of the cluster and not draining. Otherwise the
// port is closed, so a Mumble client's connect is refused and the client tries the next address of the SRV record at
// once; a client rejected after TLS would wait 10 s and start over (ADR-0039, step 3). ln is the port opened at the
// start; listen opens it again. It returns when ctx ends.
func (s *Server) ServeGated(ctx context.Context, ln net.Listener, listen func() (net.Listener, error)) error {
	go s.sweepTemporary(ctx)
	cur := ln
	go s.accept(ctx, cur)
	for {
		want := s.serving()
		switch {
		case want && cur == nil:
			l, err := listen()
			if err != nil {
				s.log.Warn("client port", "err", err)
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(time.Second):
				}
				continue
			}
			cur = l
			go s.accept(ctx, cur)
			s.log.Info("client port open")
		case !want && cur != nil:
			cur.Close()
			cur = nil
			s.log.Info("client port closed: no new clients")
		}
		select {
		case <-ctx.Done():
			if cur != nil {
				cur.Close()
			}
			return nil
		case <-s.gate:
		}
	}
}

// accept takes connections on ln until it is closed.
func (s *Server) accept(ctx context.Context, ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go s.handle(ctx, tls.Server(c, s.cfg.TLS))
	}
}

// serving says whether the node takes new clients.
func (s *Server) serving() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.minority && !s.draining
}

func (s *Server) kickGate() {
	select {
	case s.gate <- struct{}{}:
	default:
	}
}

// Drain prepares a planned stop (ADR-0039, step 3): the client port closes, everyone connected here gets notice as a
// text message, and after a moment their connections close, so their clients reconnect to another node. Clients are
// never cut off inside the TLS handshake, which would leave a Mumble client with an error and no reconnect.
func (s *Server) Drain(notice string, wait time.Duration) {
	s.mu.Lock()
	s.draining = true
	users := make([]*user, 0, len(s.users))
	for _, u := range s.users {
		users = append(users, u)
	}
	s.mu.Unlock()
	s.kickGate()
	if notice != "" {
		for _, u := range users {
			u.send(&mumbleproto.TextMessage{Session: []uint32{u.session}, Message: proto.String(notice)})
		}
	}
	time.Sleep(wait)
	for _, u := range users {
		u.close()
	}
	if len(users) > 0 {
		s.log.Info("draining: clients sent away", "clients", len(users))
	}
}

// Users is the number of users connected to this node.
func (s *Server) Users() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.users)
}

// Remote is the number of users known on other nodes.
func (s *Server) Remote() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.remote)
}

type user struct {
	session  uint32
	claim    uint64
	certHash string
	version  uint64
	name     string
	channel  uint32
	mute     bool
	deaf     bool
	// Set by others with MuteDeafen (ADR-0036): server mute and deaf, suppressed, priority speaker.
	smute, sdeaf, suppress, priority bool
	comment                          string
	addr                             net.IP
	// texture is the avatar of an unregistered user, for the session; a registered user's is in s.textures.
	texture texture
	// kicked is the UserRemove a kicked user's departure announces, with actor and reason.
	kicked *mumbleproto.UserRemove
	// listening is the set of channels the user listens to (ADR-0027).
	listening map[uint32]bool
	// userID is the registered user's number, 0 when not registered (ADR-0036).
	userID uint32
	// lastChannel is where a registered user was when it left, to return there (spec/rules/mumble-acl.md 6.1).
	lastChannel uint32
	// perms caches the user's permissions per channel until the next change (perms.go).
	perms map[uint32]uint32
	// tokens are the access tokens from Authenticate, for #token entries (Section 5.4).
	tokens []string
	// password is what the client gave in Authenticate, checked against the server password.
	password string
	// queried is the channel the client last asked its permissions for (Section 8.4).
	queried uint32
	// cmds are the client's changes on their way to the cluster, in order (propose).
	cmds    chan pending
	cmdOnce sync.Once
	// targets are the client's voice targets 1 to 30 for whisper and shout (6.4).
	targets map[uint32][]*mumbleproto.VoiceTarget_Target
	// replaced is set when another node took the session over; leaving then announces nothing.
	replaced bool
	// lastTalk is when the user last sent voice, or joined, in Unix nanoseconds: its idle time (live.go).
	lastTalk atomic.Int64
	// udp is the user's crypt state and UDP address (udp.go).
	udp udpState
	srv *Server

	out  chan []byte
	done chan struct{}
	once sync.Once
	conn net.Conn
}

// closeSoon ends the connection after a moment, so a last message (why it was kicked) still goes out.
func (u *user) closeSoon() {
	time.AfterFunc(200*time.Millisecond, u.close)
}

func (u *user) close() {
	u.once.Do(func() {
		close(u.done)
		u.conn.Close()
	})
}

// queue hands a framed message to the writer. Voice is dropped when the client is behind; anything else that does
// not fit ends the connection, since a client that misses state is out of step.
func (u *user) queue(b []byte, voice bool) {
	select {
	case u.out <- b:
	default:
		if !voice {
			u.close()
		}
	}
}

func (u *user) send(m proto.Message) {
	b, err := wire.Encode(m)
	if err != nil {
		panic(err) // only messages of Mumble.proto are sent
	}
	u.queue(b, false)
}

func (u *user) write() {
	for {
		select {
		case <-u.done:
			return
		case b := <-u.out:
			u.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			if _, err := u.conn.Write(b); err != nil {
				u.close()
				return
			}
		}
	}
}

func (u *user) state() *mumbleproto.UserState {
	st := &mumbleproto.UserState{
		Session:         proto.Uint32(u.session),
		Name:            proto.String(u.name),
		ChannelId:       proto.Uint32(u.channel),
		SelfMute:        proto.Bool(u.mute),
		SelfDeaf:        proto.Bool(u.deaf),
		Mute:            proto.Bool(u.smute),
		Deaf:            proto.Bool(u.sdeaf),
		Suppress:        proto.Bool(u.suppress),
		PrioritySpeaker: proto.Bool(u.priority),
	}
	if u.userID != 0 {
		st.UserId = proto.Uint32(u.userID)
	}
	if u.certHash != "" {
		st.Hash = proto.String(u.certHash)
	}
	if u.comment != "" {
		st.Comment = proto.String(u.comment)
	}
	st.ListeningChannelAdd = u.listeningIDs()
	return st
}

var errRejected = errors.New("rejected")

func (s *Server) handle(ctx context.Context, conn *tls.Conn) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(handshakeTimeout))
	if err := conn.HandshakeContext(ctx); err != nil {
		return
	}
	u := &user{out: make(chan []byte, queueLen), done: make(chan struct{}), conn: conn, srv: s}
	if ta, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
		u.addr = ta.IP
	}
	go u.write()
	defer u.close()

	u.send(&mumbleproto.Version{
		VersionV1: proto.Uint32(announcedV1),
		VersionV2: proto.Uint64(announced),
		Release:   proto.String("Ruumble Foundation"),
	})
	if certs := conn.ConnectionState().PeerCertificates; len(certs) > 0 {
		sum := sha1.Sum(certs[0].Raw)
		u.certHash = hex.EncodeToString(sum[:])
	}
	name, err := s.handshake(conn, u)
	if err != nil {
		if !errors.Is(err, errRejected) {
			s.log.Debug("handshake failed", "remote", conn.RemoteAddr(), "err", err)
		}
		// Let the writer deliver the reject before the connection closes.
		time.Sleep(100 * time.Millisecond)
		return
	}
	u.name = name
	if !s.join(u) {
		time.Sleep(100 * time.Millisecond)
		return
	}
	defer s.leave(u)
	s.log.Info("user joined", "session", u.session, "name", u.name, "remote", conn.RemoteAddr())

	for {
		conn.SetReadDeadline(time.Now().Add(idleTimeout))
		t, body, err := wire.Read(conn)
		if err != nil {
			return
		}
		s.dispatch(u, t, body)
	}
}

// handshake reads Version and Authenticate and checks them. It returns the user name.
func (s *Server) handshake(conn net.Conn, u *user) (string, error) {
	var version uint64
	for {
		t, body, err := wire.Read(conn)
		if err != nil {
			return "", err
		}
		switch t {
		case wire.TypeVersion:
			var v mumbleproto.Version
			if err := proto.Unmarshal(body, &v); err != nil {
				return "", err
			}
			version = v.GetVersionV2()
			if version == 0 {
				v1 := uint64(v.GetVersionV1())
				version = (v1>>16)<<48 | (v1>>8&0xff)<<32 | (v1&0xff)<<16
			}
			u.version = version
		case wire.TypeAuthenticate:
			var a mumbleproto.Authenticate
			if err := proto.Unmarshal(body, &a); err != nil {
				return "", err
			}
			if version < oldest {
				return "", s.reject(u, mumbleproto.Reject_WrongVersion, "Ruumble needs Mumble 1.5 or later.")
			}
			u.tokens = a.Tokens
			u.password = a.GetPassword()
			name := a.GetUsername()
			if name == "" || len(name) > 128 {
				return "", s.reject(u, mumbleproto.Reject_InvalidUsername, "Please choose a user name.")
			}
			return name, nil
		}
		// Anything else before authentication is ignored, as pings may come early.
	}
}

func (s *Server) reject(u *user, t mumbleproto.Reject_RejectType, reason string) error {
	u.send(&mumbleproto.Reject{Type: t.Enum(), Reason: proto.String(reason)})
	return fmt.Errorf("%w: %s", errRejected, reason)
}

// join registers the user and sends it the server's state. Both happen under the lock, so the user's queue sees
// every later change after the state it starts from.
func (s *Server) join(u *user) bool {
	// A registered certificate connects under its registered name; a registered name is its certificate's only.
	if b, ok := s.isBanned(u); ok {
		reason := "You are banned from this server."
		if b.Reason != "" {
			reason += " " + b.Reason
		}
		s.reject(u, mumbleproto.Reject_None, reason)
		return false
	}
	if reg, ok := s.registered(u.certHash); ok {
		u.userID, u.name, u.comment, u.lastChannel = reg.ID, reg.Name, reg.Comment, reg.LastChannel
	} else if owner := s.nameOwner(u.name); owner != "" {
		s.reject(u, mumbleproto.Reject_WrongUserPW, "That name is registered. Connect with its certificate, or choose another name.")
		return false
	} else if s.cfg.Password != "" && subtle.ConstantTimeCompare([]byte(u.password), []byte(s.cfg.Password)) != 1 {
		// Only people who are not registered give the server password; it is compared exactly, and an empty one is
		// wrong. The client then asks for it and connects again (spec/rules/mumble-server-password.md).
		s.reject(u, mumbleproto.Reject_WrongServerPW, "Invalid server password")
		return false
	}
	u.password = ""
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.minority {
		s.reject(u, mumbleproto.Reject_None, "This node is cut off from the rest of the cluster. Please connect to another one.")
		return false
	}
	if s.cfg.MaxUsers > 0 && uint32(len(s.users)+len(s.remote)) >= s.cfg.MaxUsers {
		s.reject(u, mumbleproto.Reject_ServerFull, "The server is full.")
		return false
	}
	taken := false
	for _, o := range s.users {
		taken = taken || o.name == u.name
	}
	for id, r := range s.remote {
		if r.s.Name != u.name {
			continue
		}
		// The same person coming back here after their node was lost: the entry left from there is stale.
		if u.certHash != "" && r.s.CertHash == u.certHash && s.grace[r.node] != nil {
			s.dropRemote(id)
			continue
		}
		taken = true
	}
	if taken {
		s.reject(u, mumbleproto.Reject_UsernameInUse, "That user name is already in use.")
		return false
	}
	u.session = s.allocate()
	s.users[u.session] = u
	u.lastTalk.Store(time.Now().UnixNano())
	s.liveChanged()
	// The first channel: a registered user's last one if it may enter it, else the default channel if they may
	// enter it, else the root (6.1).
	u.channel = store.Root
	if d := s.cfg.DefaultChannel; d != store.Root {
		if _, ok := s.channels[d]; ok && s.permsLocked(u, d)&permEnter != 0 && !s.full(u, d) {
			u.channel = d
		}
	}
	if _, ok := s.channels[u.lastChannel]; ok && u.lastChannel != store.Root && s.permsLocked(u, u.lastChannel)&permEnter != 0 && !s.full(u, u.lastChannel) {
		u.channel = u.lastChannel
	}
	u.perms = nil
	u.suppress = s.permsLocked(u, u.channel)&permSpeak == 0

	// Mumble clients send no voice at all, not even through the TCP tunnel, until they hold a key for UDP
	// (spec/rules/mumble-udp.md, 5.2).
	u.send(u.newCrypt())
	u.send(&mumbleproto.CodecVersion{Alpha: proto.Int32(-2147483637), Beta: proto.Int32(0), PreferAlpha: proto.Bool(true), Opus: proto.Bool(true)})
	s.sendChannels(u)
	for _, c := range s.orderedChannels() {
		u.send(s.canEnterState(u, c.ID))
	}
	// Every user's avatar goes out before ServerSync (spec/rules/mumble-textures.md 3.1).
	for _, o := range s.users {
		st := o.state()
		s.textureOf(o).fill(st, false)
		u.send(st)
	}
	for _, r := range s.remote {
		u.send(s.remoteState(r))
	}
	u.send(&mumbleproto.ServerSync{
		Session:      proto.Uint32(u.session),
		MaxBandwidth: proto.Uint32(s.cfg.MaxBandwidth),
		WelcomeText:  proto.String(s.cfg.Welcome),
		Permissions:  proto.Uint64(uint64(s.wirePerms(u, store.Root))),
	})
	u.queried = u.channel
	u.send(&mumbleproto.ServerConfig{
		MaxBandwidth:       proto.Uint32(s.cfg.MaxBandwidth),
		MaxUsers:           proto.Uint32(s.cfg.MaxUsers),
		AllowHtml:          proto.Bool(true),
		MessageLength:      proto.Uint32(5000),
		ImageMessageLength: proto.Uint32(s.cfg.ImageMessageLength),
	})
	st := u.state()
	s.textureOf(u).fill(st, false)
	for _, o := range s.users {
		if o != u {
			o.send(st)
		}
	}
	s.announce(u)
	return true
}

func (s *Server) leave(u *user) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeUser(u)
}

// removeUser takes u off the node and tells everyone, once. Called with s.mu held.
func (s *Server) removeUser(u *user) {
	if s.users[u.session] != u {
		return
	}
	delete(s.users, u.session)
	s.forgetUDP(u)
	s.log.Info("user left", "session", u.session, "name", u.name)
	s.remember(u)
	if u.replaced {
		// The session lives on at another node; local clients keep seeing it from there.
		return
	}
	s.seen.forget(u.session)
	rm := &mumbleproto.UserRemove{Session: proto.Uint32(u.session)}
	if u.kicked != nil {
		rm = u.kicked
	}
	s.broadcast(rm)
	if s.cfg.Mesh != nil {
		s.cfg.Mesh.Gone(u.session, u.claim, nodev1.SessionGone_REASON_LEFT)
	}
}

func (s *Server) dispatch(u *user, t wire.Type, body []byte) {
	switch t {
	case wire.TypePing:
		var p mumbleproto.Ping
		if proto.Unmarshal(body, &p) == nil {
			u.clientPing(&p)
			u.send(u.pingReply(&p))
		}
	case wire.TypeUDPTunnel:
		if len(body) < 2 || len(body) > maxDatagram {
			return
		}
		u.tunnelled()
		s.voice(u, body)
	case wire.TypeUserState:
		var st mumbleproto.UserState
		if proto.Unmarshal(body, &st) == nil {
			s.userState(u, &st)
		}
	case wire.TypeCryptSetup:
		var m mumbleproto.CryptSetup
		if proto.Unmarshal(body, &m) == nil {
			u.cryptSetup(&m)
		}
	case wire.TypePermissionQuery:
		var q mumbleproto.PermissionQuery
		if proto.Unmarshal(body, &q) == nil {
			s.permissionQuery(u, q.GetChannelId())
		}
	case wire.TypeChannelState:
		var st mumbleproto.ChannelState
		if proto.Unmarshal(body, &st) == nil {
			s.channelStateFrom(u, &st)
		}
	case wire.TypeTextMessage:
		var m mumbleproto.TextMessage
		if proto.Unmarshal(body, &m) == nil {
			s.textMessage(u, &m)
		}
	case wire.TypeUserRemove:
		var rm mumbleproto.UserRemove
		if proto.Unmarshal(body, &rm) == nil && rm.GetSession() != u.session {
			s.kick(u, &rm)
		}
	case wire.TypeBanList:
		var l mumbleproto.BanList
		if proto.Unmarshal(body, &l) == nil {
			s.banList(u, &l)
		}
	case wire.TypeUserList:
		var l mumbleproto.UserList
		if proto.Unmarshal(body, &l) == nil {
			s.userList(u, &l)
		}
	case wire.TypeVoiceTarget:
		var m mumbleproto.VoiceTarget
		if proto.Unmarshal(body, &m) == nil {
			s.voiceTarget(u, &m)
		}
	case wire.TypeACL:
		var m mumbleproto.ACL
		if proto.Unmarshal(body, &m) == nil {
			s.aclMessage(u, &m)
		}
	case wire.TypeAuthenticate:
		// Sent again after login: new access tokens replace the old ones (Section 5.4).
		var a mumbleproto.Authenticate
		if proto.Unmarshal(body, &a) == nil && (len(a.Tokens) > 0 || len(u.tokens) > 0) {
			s.mu.Lock()
			u.tokens = a.Tokens
			u.password = a.GetPassword()
			s.forget(u)
			for _, c := range s.orderedChannels() {
				u.send(&mumbleproto.ChannelState{ChannelId: proto.Uint32(c.ID), CanEnter: proto.Bool(s.permsLocked(u, c.ID)&permEnter != 0)})
			}
			s.mu.Unlock()
		}
	case wire.TypeQueryUsers:
		var q mumbleproto.QueryUsers
		if proto.Unmarshal(body, &q) == nil {
			s.queryUsers(u, &q)
		}
	case wire.TypeRequestBlob:
		var rb mumbleproto.RequestBlob
		if proto.Unmarshal(body, &rb) == nil {
			s.requestBlob(u, &rb)
		}
	case wire.TypeChannelRemove:
		var rm mumbleproto.ChannelRemove
		if proto.Unmarshal(body, &rm) == nil {
			s.channelRemove(u, &rm)
		}
	}
	// Other messages are not supported yet and ignored.
}

// userState applies what a client may change about itself: self mute, self deaf and the channel it is in. Changes
// to others come with ACLs.
func (s *Server) userState(u *user, st *mumbleproto.UserState) {
	// Registering: Mumble sends the session to register and a user id.
	if st.UserId != nil {
		target := u.session
		if st.Session != nil {
			target = st.GetSession()
		}
		s.register(u, target)
		return
	}
	// An avatar over the limit drops the whole message, for oneself and for others (spec/rules/mumble-textures.md 4.1).
	if st.Texture != nil && s.tooLarge(st.Texture) {
		u.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_TextTooLong.Enum()})
		return
	}
	if st.Session != nil && st.GetSession() != u.session {
		s.changeOther(u, st)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &mumbleproto.UserState{Session: proto.Uint32(u.session), Actor: proto.Uint32(u.session)}
	changed := false
	if st.Texture != nil {
		// Told on its own: a registered user's through the store to every node, an unregistered one's here (1.2).
		s.setOwnTexture(u, st.Texture, u.session)
	}
	if st.SelfDeaf != nil {
		u.deaf = st.GetSelfDeaf()
		if u.deaf {
			u.mute = true
		}
		out.SelfDeaf = proto.Bool(u.deaf)
		out.SelfMute = proto.Bool(u.mute)
		changed = true
	}
	if st.SelfMute != nil {
		u.mute = st.GetSelfMute()
		if !u.mute {
			u.deaf = false
			out.SelfDeaf = proto.Bool(false)
		}
		out.SelfMute = proto.Bool(u.mute)
		changed = true
	}
	if st.Comment != nil && st.GetComment() != u.comment {
		if len(st.GetComment()) > 5000 {
			u.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_TextTooLong.Enum(), Session: proto.Uint32(u.session)})
		} else {
			u.comment = st.GetComment()
			out.Comment = proto.String(u.comment)
			changed = true
			if u.userID != 0 && s.cfg.State != nil {
				s.propose(u, &storev1.Command{Command: &storev1.Command_UpdateUser{UpdateUser: &storev1.UpdateUser{UserId: u.userID, Comment: proto.String(u.comment)}}})
			}
		}
	}
	if s.listenChanges(u, st, out) {
		changed = true
	}
	if st.ChannelId != nil {
		// Moving oneself needs Enter or Move in the destination (6.1).
		dest := st.GetChannelId()
		if _, ok := s.channels[dest]; ok && dest != u.channel {
			if s.permsLocked(u, dest)&(permEnter|permMove) == 0 {
				denied(u, dest, permEnter)
			} else if s.full(u, dest) {
				u.send(&mumbleproto.PermissionDenied{Type: mumbleproto.PermissionDenied_ChannelFull.Enum()})
			} else {
				s.enterChannel(u, dest)
				out.ChannelId = proto.Uint32(dest)
				changed = true
			}
		}
	}
	if !changed {
		return
	}
	s.broadcast(out)
	s.announce(u)
}

// voice forwards one voice packet from u. Normal talking reaches everyone else in u's channel who is not deaf, here
// and, through the interconnect, on the other nodes; server loopback goes back to u. A frame that has arrived
// before (a speaker sending to two nodes during a drain) is dropped.
func (s *Server) voice(u *user, packet []byte) {
	if len(packet) == 0 || packet[0] != udpAudio {
		return // pings over the tunnel and the legacy format are not forwarded
	}
	var a mumbleudp.Audio
	if proto.Unmarshal(packet[1:], &a) != nil {
		return
	}
	target := a.GetTarget()
	a.SenderSession = u.session
	u.lastTalk.Store(time.Now().UnixNano())
	if target != targetLoopback && !s.seen.first(u.session, a.FrameNumber) {
		return
	}
	if target != targetNormal && target != targetLoopback {
		s.whisper(u, &a, target)
		return
	}
	a.Header = &mumbleudp.Audio_Context{Context: contextNormal}
	body, err := proto.Marshal(&a)
	if err != nil {
		return
	}
	out := append([]byte{udpAudio}, body...)

	if target == targetLoopback {
		u.sendVoice(out)
		return
	}
	s.mu.Lock()
	mute, channel := !u.speaks(), u.channel
	var to, listeners []*user
	if !mute {
		heard := s.heardBy(u.session, channel)
		for _, o := range s.users {
			if o != u && heard[o.channel] && o.hears() {
				to = append(to, o)
			}
		}
		s.listenersOf(heard, u.session, func(o *user, _ uint32) { listeners = append(listeners, o) })
	}
	s.mu.Unlock()
	if mute {
		return
	}
	for _, o := range to {
		o.sendVoice(out)
	}
	if len(listeners) > 0 {
		a.Header = &mumbleudp.Audio_Context{Context: contextListen}
		if body, err := proto.Marshal(&a); err == nil {
			lp := append([]byte{udpAudio}, body...)
			for _, o := range listeners {
				o.sendVoice(lp)
			}
		}
	}
	if s.cfg.Mesh != nil {
		a.Header = nil
		fwd, err := proto.Marshal(&a)
		if err != nil {
			return
		}
		s.cfg.Mesh.Forward(&nodev1.Voice{Audio: fwd, Route: &nodev1.Voice_ChannelId{ChannelId: channel}})
	}
}

func random(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}
