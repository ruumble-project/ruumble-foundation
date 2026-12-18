// Command foundation runs one node of Ruumble Foundation.
//
//	foundation -listen :64738 -data /var/lib/ruumble          a node on its own
//	foundation -cluster cluster.json -node 1 -node-cert n.pem -node-key n.key -data /var/lib/ruumble
//	                                                           a node of a cluster (ADR-0032, ADR-0035)
//	foundation -cluster cluster.json -node 3 ...                an arbiter, when the cluster file marks node 3 as one
//	foundation version                                         print the version (a release's number, else the commit)
//	foundation keygen -cert n.pem -key n.key                   make a node key and print its pin
//	foundation pin n.pem                                       print the pin of a node certificate
//	foundation murmur-check murmur.sqlite                      what an import would take over, writing nothing
//	foundation murmur-tls murmur.sqlite cert.pem key.pem        write out the certificate Murmur presents to clients
//	foundation ... -import-murmur murmur.sqlite                take a Murmur 1.5 database over, once (ADR-0037)
//	foundation ... -api /run/ruumble/foundation.sock           serve the foundation API for the service (ADR-0031)
//
// The cluster file lists every node with its interconnect address and the pin of its node key:
//
//	{"cluster": "lab", "nodes": [{"number": 1, "name": "fsn1", "addr": "10.0.0.1:64739", "pin": "..."}, ...]}
//
// A node marked "arbiter": true takes no Mumble clients and gets no voice; it only counts towards the majority, so
// two nodes that serve clients survive the loss of one of them (ADR-0032). Every node, arbiters too, keeps the
// stored state in -data: the store and, in a cluster, Raft's log and snapshots (ADR-0035).
//
// The -admins file lists certificate hashes (SHA-1, hex, as Mumble shows them), one per line; they may create,
// change and remove channels until ACLs come.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	nodev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/node/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/api"
	"github.com/ruumble-project/ruumble-foundation/internal/blob"
	"github.com/ruumble-project/ruumble-foundation/internal/blobpeer"
	"github.com/ruumble-project/ruumble-foundation/internal/certs"
	"github.com/ruumble-project/ruumble-foundation/internal/consensus"
	"github.com/ruumble-project/ruumble-foundation/internal/mesh"
	"github.com/ruumble-project/ruumble-foundation/internal/murmur"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
	"github.com/ruumble-project/ruumble-foundation/internal/voice"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "version":
			fmt.Println(build())
			return
		case "keygen":
			exit(keygen(os.Args[2:]))
			return
		case "pin":
			exit(pin(os.Args[2:]))
			return
		case "murmur-check":
			exit(murmurCheck(os.Args[2:]))
			return
		case "murmur-tls":
			exit(murmurTLS(os.Args[2:]))
			return
		}
	}
	exit(serve())
}

func exit(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "foundation:", err)
		os.Exit(1)
	}
}

type clusterFile struct {
	Cluster string      `json:"cluster"`
	Nodes   []mesh.Peer `json:"nodes"`
}

func serve() error {
	listen := flag.String("listen", ":64738", "address for Mumble clients")
	certFile := flag.String("cert", "", "TLS certificate for Mumble clients in PEM; without -cert and -key a throwaway one is made")
	keyFile := flag.String("key", "", "TLS key for Mumble clients in PEM")
	welcome := flag.String("welcome", "", "welcome text shown to clients")
	name := flag.String("name", "", "name of the server, shown as the root channel's name (Murmur's registerName); empty: the stored name")
	defaultChannel := flag.Uint("default-channel", 0, "channel where people without a last channel arrive (Murmur's defaultchannel)")
	passwordFile := flag.String("password-file", "", "file with the server password people who are not registered must give (Murmur's serverpassword); one trailing line break is ignored")
	maxUsers := flag.Uint("max-users", 0, "most people connected to the whole cluster at once (Murmur's users); 0: no limit")
	clusterPath := flag.String("cluster", "", "cluster file (JSON); without it the node runs on its own")
	nodeNumber := flag.Uint("node", 0, "this node's number in the cluster file")
	nodeCert := flag.String("node-cert", "", "certificate of this node's key for the interconnect, in PEM")
	nodeKey := flag.String("node-key", "", "this node's key for the interconnect, in PEM")
	meshListen := flag.String("mesh-listen", "", "UDP address for the interconnect; defaults to the port of this node's addr in the cluster file")
	dataDir := flag.String("data", "", "directory for the stored state; needed in a cluster, a node on its own without it keeps nothing")
	adminsPath := flag.String("admins", "", "file of certificate hashes that have every permission, one per line")
	apiSocket := flag.String("api", "", "Unix socket for the service's foundation API (ADR-0031), e.g. /run/ruumble/foundation.sock; without it no API is served")
	importPath := flag.String("import-murmur", "", "Murmur 1.5 database to take over into a fresh cluster, once")
	texturesPath := flag.String("import-textures", "", "Murmur 1.5 database whose avatars to take over into a cluster without any, once (ADR-0041)")
	imageLength := flag.Uint("image-message-length", voice.DefaultImageMessageLength, "largest avatar in bytes, announced to clients as Murmur's imagemessagelength; 0: no limit")
	seedPath := flag.String("seed", "", "store file (store.db of a node that ran on its own, checkpointed) to take over into a fresh cluster, once (ADR-0039)")
	debugLog := flag.Bool("debug", false, "log more")
	drainNotice := flag.String("drain-notice", "This server restarts for maintenance; your client reconnects to another one in a few seconds.", "text message the clients of this node get when it stops on purpose; empty: none")
	flag.Parse()

	level := slog.LevelInfo
	if *debugLog {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	// The certificate Mumble clients see; a renewed one (Let's Encrypt) is taken without a restart (ADR-0039). Without
	// -cert and -key, a node with -data makes a self-signed one once and keeps it there, so clients accept it once.
	var err error
	if *certFile == "" && *keyFile == "" && *dataDir != "" {
		if *certFile, *keyFile, err = certs.Kept(filepath.Join(*dataDir, "tls")); err != nil {
			return fmt.Errorf("certificate: %w", err)
		}
	}
	clientCert, err := certs.NewReloader(*certFile, *keyFile, log)
	if err != nil {
		return fmt.Errorf("certificate: %w", err)
	}
	// SIGTERM or Ctrl-C starts a planned stop: drain first (ADR-0039, step 3), then everything ends with ctx. An error
	// elsewhere calls stop and ends at once.
	signals, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go clientCert.Watch(ctx, time.Minute)
	var drain func()
	go func() {
		select {
		case <-signals.Done():
			log.Info("stopping")
			if drain != nil {
				drain()
			}
			stop()
		case <-ctx.Done():
		}
	}()

	admins, err := readAdmins(*adminsPath)
	if err != nil {
		return err
	}
	var password string
	if *passwordFile != "" {
		b, err := os.ReadFile(*passwordFile)
		if err != nil {
			return err
		}
		password = strings.TrimSuffix(strings.TrimSuffix(string(b), "\n"), "\r")
		if password == "" {
			return fmt.Errorf("%s: the server password is empty", *passwordFile)
		}
	}
	cfg := voice.Config{
		// Mumble clients present their certificate when asked; its hash identifies them.
		TLS:                &tls.Config{GetCertificate: clientCert.GetCertificate, MinVersion: tls.VersionTLS12, ClientAuth: tls.RequestClientCert},
		Welcome:            *welcome,
		Name:               *name,
		DefaultChannel:     uint32(*defaultChannel),
		MaxUsers:           uint32(*maxUsers),
		ImageMessageLength: uint32(*imageLength),
		Password:           password,
		Log:                log,
		Admins:             admins,
	}
	if *dataDir == "" {
		if *clusterPath != "" {
			return errors.New("-cluster needs -data: a node of a cluster keeps the stored state")
		}
		tmp, err := os.MkdirTemp("", "ruumble-foundation-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		*dataDir = tmp
		log.Warn("no -data: channels are kept until the node stops", "dir", tmp)
	}
	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		return err
	}
	st, err := store.Open(filepath.Join(*dataDir, "store.db"))
	if err != nil {
		return err
	}
	defer st.Close()

	var m *mesh.Mesh
	var raftNode *consensus.Node
	arbiter := false
	if *clusterPath != "" {
		var voters []uint32
		m, voters, arbiter, err = startMesh(*clusterPath, uint32(*nodeNumber), *nodeCert, *nodeKey, *meshListen, log)
		if err != nil {
			return err
		}
		cfg.Node = uint32(*nodeNumber)
		cfg.Mesh = m
		// Raft registers its streams with the mesh, so it starts before the mesh runs.
		raftNode, err = consensus.New(consensus.Config{Self: cfg.Node, Voters: voters, Dir: filepath.Join(*dataDir, "raft"), Mesh: m, Store: st, Log: log})
		if err != nil {
			return fmt.Errorf("raft: %w", err)
		}
		cfg.State = raftNode
	} else {
		cfg.State = &consensus.Local{Store: st}
	}
	srv := voice.New(cfg)
	// Board files: a node with clients keeps every file posts refer to, fetching what it lacks from its peers
	// (ADR-0039, step 2). The stream handler is registered before the mesh runs.
	var blobs *blob.Store
	var peerFiles *blobpeer.Peer
	filesChanged := make(chan struct{}, 1)
	if *apiSocket != "" && !arbiter {
		if blobs, err = blob.Open(filepath.Join(*dataDir, "blobs")); err != nil {
			return err
		}
		if m != nil {
			peerFiles = blobpeer.New(m, blobs, log)
			m.Handle(nodev1.StreamKind_STREAM_KIND_BLOB, peerFiles.Serve)
		}
	}
	st.Watch(func(ch store.Change) {
		srv.StoreChanged(ch)
		if len(ch.BoardEvents) > 0 || ch.Reset {
			select {
			case filesChanged <- struct{}{}:
			default:
			}
		}
	})
	go housekeeping(ctx, cfg.State, func() bool { return raftNode == nil || raftNode.IsLeader() }, log)
	// Imports from Murmur run one after the other: avatars belong to registered users, so they follow the users.
	var textures []*storev1.UserTexture
	if *texturesPath != "" {
		if textures, err = murmur.ReadTextures(*texturesPath); err != nil {
			return err
		}
	}
	if *importPath != "" || textures != nil {
		go func() {
			if *importPath != "" {
				importMurmur(ctx, *importPath, cfg.State, log)
			}
			if textures != nil {
				importTextures(ctx, textures, cfg.State, log)
			}
		}()
	}
	if *seedPath != "" {
		if raftNode == nil {
			return errors.New("-seed takes a store into a cluster; it needs -cluster")
		}
		b, err := os.ReadFile(*seedPath)
		if err != nil {
			return err
		}
		if err := store.CheckSeed(b, *dataDir); err != nil {
			return fmt.Errorf("-seed %s: %w", *seedPath, err)
		}
		go seedStore(ctx, b, cfg.State, log)
	}
	meshDone := make(chan struct{})
	if m != nil {
		go func() {
			defer close(meshDone)
			if err := m.Run(ctx, srv); err != nil {
				log.Error("interconnect", "err", err)
				stop()
			}
		}()
	} else {
		close(meshDone)
	}
	// On the way out, let the interconnect close its connections, so the peers know at once instead of after the
	// peer timeout.
	defer func() {
		select {
		case <-meshDone:
		case <-time.After(2 * time.Second):
		}
	}()
	// Deferred after the mesh, so it runs first: Raft stops while its peers are still in reach.
	if raftNode != nil {
		defer raftNode.Shutdown()
	}

	if arbiter {
		log.Info("arbiter: no Mumble clients, only the majority", "node", cfg.Node)
		<-ctx.Done()
		log.Info("node stopped")
		return nil
	}
	if *apiSocket != "" {
		// Every node keeps only the files posts refer to; a file nobody pinned goes after an hour (ADR-0038).
		go sweepBlobs(ctx, blobs, st, log)
		if peerFiles != nil {
			go peerFiles.Keep(ctx, st.BlobRefs, filesChanged, 10*time.Minute)
		}
		acfg := api.Config{Live: srv, State: cfg.State.(api.State), Sessions: srv, Blobs: blobs, Board: st,
			MaxBlob: func() uint64 {
				if s, err := st.Settings(); err == nil {
					return uint64(s.MaxFileMb) << 20
				}
				return 10 << 20
			}, Applied: st.Applied, Version: build(), Log: log}
		if raftNode != nil {
			acfg.Term = raftNode.Term
		}
		if peerFiles != nil {
			acfg.FetchBlob = peerFiles.Fetch
		}
		a := api.New(acfg)
		go func() {
			if err := a.ServeSocket(ctx, *apiSocket); err != nil {
				log.Error("foundation API", "err", err)
				stop()
			}
		}()
		log.Info("foundation API listening", "socket", *apiSocket)
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	// Voice over UDP on the same address and port (spec/rules/mumble-udp.md, 2.1).
	ta := ln.Addr().(*net.TCPAddr)
	pc, err := net.ListenUDP("udp", &net.UDPAddr{IP: ta.IP, Port: ta.Port})
	if err != nil {
		ln.Close()
		return err
	}
	go func() {
		if err := srv.ServeUDP(ctx, pc); err != nil {
			log.Error("UDP", "err", err)
			stop()
		}
	}()
	drain = func() {
		// Peers learn first, then Raft hands over the lead if this node has it, so commands do not wait for an
		// election; then the clients get notice and are sent away, to reconnect elsewhere.
		if m != nil {
			m.SetStatus(nodev1.NodeState_NODE_STATE_DRAINING)
		}
		if raftNode != nil {
			if err := raftNode.HandOver(3 * time.Second); err != nil {
				log.Warn("raft lead not handed over", "err", err)
			}
		}
		srv.Drain(*drainNotice, 500*time.Millisecond)
	}
	log.Info("node listening", "addr", ln.Addr().String(), "node", cfg.Node)
	if err := srv.ServeGated(ctx, ln, func() (net.Listener, error) { return net.Listen("tcp", *listen) }); err != nil {
		return err
	}
	log.Info("node stopped")
	return nil
}

// startMesh sets up the interconnect from the cluster file. It returns the node numbers of the cluster (Raft's
// voters) and whether this node is an arbiter.
func startMesh(path string, self uint32, certFile, keyFile, listen string, log *slog.Logger) (*mesh.Mesh, []uint32, bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, false, err
	}
	var cf clusterFile
	if err := json.Unmarshal(b, &cf); err != nil {
		return nil, nil, false, fmt.Errorf("%s: %w", path, err)
	}
	if self == 0 {
		return nil, nil, false, errors.New("-cluster needs -node")
	}
	if certFile == "" || keyFile == "" {
		return nil, nil, false, errors.New("-cluster needs -node-cert and -node-key (make them with: foundation keygen)")
	}
	key, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, nil, false, fmt.Errorf("node key: %w", err)
	}
	arbiter := false
	var voters []uint32
	for _, n := range cf.Nodes {
		voters = append(voters, n.Number)
		if n.Number != self {
			continue
		}
		arbiter = n.Arbiter
		if listen == "" {
			_, port, err := net.SplitHostPort(n.Addr)
			if err != nil {
				return nil, nil, false, fmt.Errorf("node %d addr: %w", self, err)
			}
			listen = ":" + port
		}
	}
	pc, err := net.ListenPacket("udp", listen)
	if err != nil {
		return nil, nil, false, err
	}
	m, err := mesh.New(mesh.Config{Cluster: cf.Cluster, Self: self, Nodes: cf.Nodes, Cert: key, Build: build(), Log: log}, pc)
	if err != nil {
		pc.Close()
		return nil, nil, false, err
	}
	log.Info("interconnect listening", "addr", pc.LocalAddr().String(), "cluster", cf.Cluster, "nodes", len(cf.Nodes), "arbiter", arbiter)
	return m, voters, arbiter, nil
}

// readAdmins reads certificate hashes, one per line; empty lines and lines starting with # are skipped.
func readAdmins(path string) (map[string]bool, error) {
	out := map[string]bool{}
	if path == "" {
		return out, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.ToLower(strings.TrimSpace(line))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if len(line) != 40 {
			return nil, fmt.Errorf("%s: %q is not a certificate hash (40 hex digits)", path, line)
		}
		out[line] = true
	}
	return out, nil
}

// version is set at build time for releases (-ldflags "-X main.version=0.1.0"); empty otherwise.
var version = ""

func build() string {
	if version != "" {
		return version
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "vcs.revision" {
				return s.Value
			}
		}
		return bi.Main.Version
	}
	return ""
}

func keygen(args []string) error {
	fs := flag.NewFlagSet("keygen", flag.ExitOnError)
	certFile := fs.String("cert", "node.pem", "where to write the certificate")
	keyFile := fs.String("key", "node.key", "where to write the key")
	name := fs.String("name", "Ruumble Foundation node", "name in the certificate")
	fs.Parse(args)
	cert, err := certs.SelfSignedFor(*name, 100*365*24*time.Hour)
	if err != nil {
		return err
	}
	if err := certs.Write(cert, *certFile, *keyFile); err != nil {
		return err
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return err
	}
	fmt.Println(mesh.PinOf(leaf))
	return nil
}

func pin(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: foundation pin node.pem")
	}
	b, err := os.ReadFile(args[0])
	if err != nil {
		return err
	}
	block, _ := pem.Decode(b)
	if block == nil || block.Type != "CERTIFICATE" {
		return errors.New("no certificate in " + args[0])
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return err
	}
	fmt.Println(mesh.PinOf(leaf))
	return nil
}

// murmurTLS writes Murmur's certificate and key, so the node can present the certificate clients already accepted
// (-cert, -key). The key file is readable by its owner only.
func murmurTLS(args []string) error {
	if len(args) != 3 {
		return errors.New("usage: foundation murmur-tls murmur.sqlite cert.pem key.pem")
	}
	cert, key, err := murmur.TLS(args[0])
	if err != nil {
		return err
	}
	if _, err := tls.X509KeyPair(cert, key); err != nil {
		return fmt.Errorf("Murmur's certificate and key do not fit together: %w", err)
	}
	if err := os.WriteFile(args[2], key, 0o600); err != nil {
		return err
	}
	return os.WriteFile(args[1], cert, 0o644)
}

func murmurCheck(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: foundation murmur-check murmur.sqlite")
	}
	imp, rep, err := murmur.Read(args[0])
	if err != nil {
		return err
	}
	fmt.Printf("server %d, root %q: %d channels, %d users, %d groups, %d ACL entries, %d bans\n",
		rep.Server, imp.RootName, rep.Channels, rep.Users, rep.Groups, rep.ACL, rep.Bans)
	if len(rep.Dropped) == 0 {
		fmt.Println("nothing is left out")
	}
	for _, d := range rep.Dropped {
		fmt.Println("left out:", d)
	}
	b, err := proto.Marshal(&storev1.Command{Command: &storev1.Command_ImportMurmur{ImportMurmur: imp}})
	if err != nil {
		return err
	}
	fmt.Printf("the import is one log entry of %d bytes\n", len(b))
	return nil
}

// importMurmur takes a Murmur database over through the cluster once a leader is in reach (ADR-0037). A cluster
// that has data already refuses it, so starting a node with the flag again does nothing.
func importMurmur(ctx context.Context, path string, state voice.State, log *slog.Logger) {
	imp, rep, err := murmur.Read(path)
	if err != nil {
		log.Error("import", "err", err)
		return
	}
	for _, d := range rep.Dropped {
		log.Warn("import leaves out", "what", d)
	}
	cmd := &storev1.Command{Command: &storev1.Command_ImportMurmur{ImportMurmur: imp}}
	for ctx.Err() == nil {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		res, err := state.Propose(pctx, cmd)
		cancel()
		switch {
		case err != nil:
			log.Info("import waits for the cluster", "err", err)
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
			continue
		case res.Error != "":
			log.Warn("import refused", "reason", res.Error)
		default:
			log.Info("import done", "channels", rep.Channels, "users", rep.Users, "groups", rep.Groups, "acl", rep.ACL, "bans", rep.Bans)
		}
		return
	}
}

// importTextures takes the avatars of a Murmur database into the cluster once a leader is in reach (ADR-0041). A
// cluster with avatars refuses it, so starting a node with the flag again does nothing.
func importTextures(ctx context.Context, textures []*storev1.UserTexture, state voice.State, log *slog.Logger) {
	cmd := &storev1.Command{Command: &storev1.Command_ImportTextures{ImportTextures: &storev1.ImportTextures{Textures: textures}}}
	for ctx.Err() == nil {
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		res, err := state.Propose(pctx, cmd)
		cancel()
		switch {
		case err != nil:
			log.Info("avatar import waits for the cluster", "err", err)
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
			continue
		case res.Error != "":
			log.Warn("avatar import refused", "reason", res.Error)
		default:
			log.Info("avatars imported", "read", len(textures), "imported", res.Imported)
		}
		return
	}
}

// seedStore takes the store of a node that ran on its own into the cluster once a leader is in reach (ADR-0039). A
// cluster with data refuses it, so starting a node with the flag again does nothing.
func seedStore(ctx context.Context, b []byte, state voice.State, log *slog.Logger) {
	cmd := &storev1.Command{Command: &storev1.Command_SeedStore{SeedStore: &storev1.SeedStore{Store: b}}}
	for ctx.Err() == nil {
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		res, err := state.Propose(pctx, cmd)
		cancel()
		switch {
		case err != nil:
			log.Info("seed waits for the cluster", "err", err)
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
			continue
		case res.Error != "":
			log.Warn("seed refused", "reason", res.Error)
		default:
			log.Info("seed done", "bytes", len(b))
		}
		return
	}
}

// housekeeping has the stored state forget what it keeps only for a while, on the node that leads (or a node alone):
// every 5 minutes done task board requests whose channel's clear_days have passed; every hour people without a
// status whose entry has not changed for 90 days, and the board's retention, removed rooms and quota (ADR-0038;
// ADR-0031 open question 4).
func housekeeping(ctx context.Context, state voice.State, leads func() bool, log *slog.Logger) {
	t := time.NewTicker(5 * time.Minute)
	defer t.Stop()
	for tick := 1; ; tick++ {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !leads() {
			continue
		}
		run := func(what string, cmd *storev1.Command) {
			res, err := state.Propose(ctx, cmd)
			switch {
			case err != nil:
				log.Warn("housekeeping", "what", what, "err", err)
			case res.GetRemoved() > 0:
				log.Info("housekeeping", "what", what, "removed", res.GetRemoved())
			}
		}
		run("task board", &storev1.Command{Command: &storev1.Command_TaskPrune{TaskPrune: &storev1.TaskPrune{}}})
		if tick%12 == 0 {
			run("statuses", &storev1.Command{Command: &storev1.Command_PruneStatuses{PruneStatuses: &storev1.PruneStatuses{}}})
			run("board", &storev1.Command{Command: &storev1.Command_BoardCleanup{BoardCleanup: &storev1.BoardCleanup{}}})
		}
	}
}

// sweepBlobs removes, every hour, the files no post refers to that are older than an hour. Each node does it for its
// own files: they are outside Raft.
func sweepBlobs(ctx context.Context, blobs *blob.Store, st *store.Store, log *slog.Logger) {
	t := time.NewTicker(time.Hour)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		refs, err := st.BlobRefs()
		if err != nil {
			log.Warn("files", "err", err)
			continue
		}
		if n, err := blobs.Sweep(func(h string) bool { return refs[h] }, time.Now().Add(-time.Hour)); err != nil {
			log.Warn("files", "err", err)
		} else if n > 0 {
			log.Info("files nobody refers to removed", "files", n)
		}
	}
}
