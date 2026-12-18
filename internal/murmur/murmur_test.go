package murmur

import (
	"bytes"
	"compress/zlib"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/pem"
	"io"
	"math/big"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

// fixture is a Murmur 1.5 database (schema version 9) with the rows a Murmur 1.5.857 wrote when filled through the
// protocol: SuperUser, bob with certificate and comment, a user without certificate, channels A and B linked,
// groups and ACL entries of every kind, a ban and a listener.
const fixture = `
CREATE TABLE meta (keystring TEXT PRIMARY KEY, value TEXT);
CREATE TABLE servers (server_id INTEGER PRIMARY KEY AUTOINCREMENT);
CREATE TABLE channels (server_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, parent_id INTEGER, name TEXT, inheritacl INTEGER);
CREATE TABLE channel_info (server_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, key INTEGER, value TEXT);
CREATE TABLE channel_links (server_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, link_id INTEGER NOT NULL);
CREATE TABLE channel_listeners (server_id INTEGER NOT NULL, user_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, volume_adjustment FLOAT DEFAULT 1, enabled SMALLINT DEFAULT 1);
CREATE TABLE acl (server_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, priority INTEGER, user_id INTEGER, group_name TEXT, apply_here INTEGER, apply_sub INTEGER, grantpriv INTEGER, revokepriv INTEGER);
CREATE TABLE groups (group_id INTEGER PRIMARY KEY AUTOINCREMENT, server_id INTEGER NOT NULL, name TEXT, channel_id INTEGER NOT NULL, inherit INTEGER, inheritable INTEGER);
CREATE TABLE group_members (group_id INTEGER NOT NULL, server_id INTEGER NOT NULL, user_id INTEGER NOT NULL, addit INTEGER);
CREATE TABLE users (server_id INTEGER NOT NULL, user_id INTEGER NOT NULL, name TEXT NOT NULL, pw TEXT, salt TEXT, kdfiterations INTEGER, lastchannel INTEGER, texture BLOB, last_active DATE, last_disconnect DATE);
CREATE TABLE user_info (server_id INTEGER NOT NULL, user_id INTEGER NOT NULL, key INTEGER, value TEXT);
CREATE TABLE bans (server_id INTEGER NOT NULL, base BLOB, mask INTEGER, name TEXT, hash TEXT, reason TEXT, start DATE, duration INTEGER);
INSERT INTO meta VALUES ('pbkdf2_iterations', '32000'), ('version', '9');
INSERT INTO servers VALUES (1);
INSERT INTO channels VALUES (1, 0, NULL, 'Office', NULL), (1, 1, 0, 'A', 0), (1, 2, 1, 'B', 1);
INSERT INTO channel_info VALUES (1, 0, 0, 'ruumble: https://ruumble.example'), (1, 2, 0, NULL), (1, 2, 1, '0'), (1, 2, 2, '0'), (1, 1, 0, 'desc A'), (1, 1, 1, '5'), (1, 1, 2, '3');
INSERT INTO channel_links VALUES (1, 1, 2), (1, 2, 1);
INSERT INTO acl VALUES
 (1, 0, 1, NULL, 'admin', 1, 1, 1, NULL), (1, 0, 2, NULL, 'auth', 1, 1, 1024, NULL), (1, 0, 3, NULL, 'all', 1, 0, 524288, NULL),
 (1, 1, 5, NULL, 'cooks', 1, 0, 8, 0), (1, 1, 6, NULL, '~in', 1, 1, 0, 4), (1, 1, 7, NULL, '!auth', 1, 1, 512, 0),
 (1, 1, 8, NULL, '#tok', 1, 1, 4, 0), (1, 1, 9, 1, NULL, 0, 1, 1, 0), (1, 1, 10, NULL, 'sub,1,2,3', 1, 1, 16, 0),
 (1, 1, 11, NULL, '!~staff', 1, 1, 32, 0), (1, 1, 12, 0, NULL, 1, 1, 1, 0);
INSERT INTO groups VALUES (1, 1, 'admin', 0, 1, 1), (3, 1, 'admin', 2, 1, 1), (5, 1, 'cooks', 1, 0, 1), (6, 1, 'staff', 1, 1, 0);
INSERT INTO group_members VALUES (3, 1, 0, 1), (5, 1, 1, 1), (6, 1, 1, 0);
INSERT INTO users VALUES
 (1, 0, 'SuperUser', 'x', 'y', 32000, 0, NULL, '2026-12-10 10:58:06', '2026-12-10 10:58:11'),
 (1, 1, 'bob', NULL, NULL, NULL, 2, X'89504e47', '2026-12-10 10:58:11', '2026-12-10 10:58:11'),
 (1, 2, 'pw-only', 'x', 'y', 32000, 0, NULL, '', '');
INSERT INTO user_info VALUES (1, 1, 3, 'A4413A7EB9CF0E202337B29624AFB2C3F2D6D6A0'), (1, 1, 2, 'bob comment');
INSERT INTO bans VALUES (1, X'00000000000000000000ffff0a010000', 112, 'evil', 'abc123', 'the reason', '2026-12-01T10:00:00.000Z', 3600);
INSERT INTO channel_listeners VALUES (1, 1, 1, 1.0, 1);
`

func fixtureDB(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "murmur.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(fixture); err != nil {
		t.Fatal(err)
	}
	db.Close()
	return path
}

func TestReadMurmur15(t *testing.T) {
	imp, rep, err := Read(fixtureDB(t))
	if err != nil {
		t.Fatal(err)
	}
	if imp.RootName != "Office" || rep.Channels != 3 || rep.Users != 1 || rep.Bans != 1 || rep.Groups != 4 {
		t.Errorf("root %q, report %+v", imp.RootName, rep)
	}
	a := imp.Channels[1]
	if a.Name != "A" || a.Description != "desc A" || a.Position != 5 || a.MaxUsers != 3 || a.InheritAcls || len(a.Links) != 1 || a.Links[0] != 2 {
		t.Errorf("channel A %+v", a)
	}
	u := imp.Users[0]
	if u.Id != 1 || u.CertHash != "a4413a7eb9cf0e202337b29624afb2c3f2d6d6a0" || u.Comment != "bob comment" || u.LastChannel != 2 || u.LastSeenUnixMs == 0 {
		t.Errorf("bob %+v", u)
	}
	dropped := strings.Join(rep.Dropped, "\n")
	for _, want := range []string{"SuperUser", "pw-only", "ACL entry on channel 1 for user 0", "member 0 of group", "channel listeners", "1 avatars: they come over with -import-textures"} {
		if !strings.Contains(dropped, want) {
			t.Errorf("report does not mention %q:\n%s", want, dropped)
		}
	}
	if len(imp.Bans) != 1 || imp.Bans[0].Mask != 112 || imp.Bans[0].StartUnixMs == 0 {
		t.Errorf("ban %+v", imp.Bans)
	}
}

func TestImportIntoAFreshStoreOnly(t *testing.T) {
	imp, _, err := Read(fixtureDB(t))
	if err != nil {
		t.Fatal(err)
	}
	s, err := store.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cmd := &storev1.Command{Command: &storev1.Command_ImportMurmur{ImportMurmur: imp}}
	if r, err := s.Apply(1, cmd); err != nil || r.Error != "" {
		t.Fatalf("import: %+v %v", r, err)
	}
	tr, _ := s.Tree()
	chs, _ := s.Channels()
	if len(chs) != 3 || chs[0].Name != "Office" || chs[0].Description != "ruumble: https://ruumble.example" || len(chs[1].Links) != 1 {
		t.Fatalf("channels %+v", chs)
	}
	// The imported ACL works as Murmur's did: bob (user 1, in cooks) speaks in A, an unregistered user does not
	// get the root's MakeTempChannel, and bob has Write below A through his user entry (subs only).
	bob := acl.User{ID: 1, Channel: 1}
	if tr.Effective(bob, 1)&acl.Speak == 0 || tr.Effective(acl.User{ID: acl.NoUser, Channel: 1}, 0)&acl.MakeTempChannel != 0 {
		t.Error("imported ACL does not evaluate as in Murmur")
	}
	if tr.Effective(bob, 2)&acl.Write == 0 || tr.Effective(bob, 1)&acl.Write != 0 {
		t.Error("bob's user entry (subs only) not as in Murmur")
	}
	if u, ok := s.UserByCert("a4413a7eb9cf0e202337b29624afb2c3f2d6d6a0"); !ok || u.Name != "bob" || u.ID != 1 {
		t.Errorf("bob %+v", u)
	}
	if r, _ := s.Apply(2, cmd); r.Error == "" {
		t.Error("a second import went through")
	}
}

func TestOtherSchemaRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v11.sqlite")
	db, _ := sql.Open("sqlite", path)
	db.Exec(`CREATE TABLE meta (meta_key TEXT, meta_value TEXT); INSERT INTO meta VALUES ('schema_version', '11');`)
	db.Close()
	if _, _, err := Read(path); err == nil {
		t.Error("a Murmur 1.6 database was read as 1.5")
	}
}

func TestTLSFromMurmur(t *testing.T) {
	path := fixtureDB(t)
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Murmur"}, NotAfter: time.Now().Add(time.Hour)}
	der, _ := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	kder, _ := x509.MarshalPKCS8PrivateKey(k)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kder})
	db, _ := sql.Open("sqlite", path)
	if _, err := db.Exec(`CREATE TABLE config (server_id INTEGER NOT NULL, key TEXT, value TEXT); INSERT INTO config VALUES (1, 'certificate', ?), (1, 'key', ?)`, string(certPEM), string(keyPEM)); err != nil {
		t.Fatal(err)
	}
	db.Close()
	cert, key, err := TLS(path)
	if err != nil || !bytes.Equal(cert, certPEM) || !bytes.Equal(key, keyPEM) {
		t.Fatalf("TLS: %v", err)
	}
	if _, err := tls.X509KeyPair(cert, key); err != nil {
		t.Error(err)
	}
	if _, _, err := TLS(fixtureDB(t)); err == nil {
		t.Error("a database without certificate gave one")
	}
}

// Avatars come over separately (ADR-0041, spec/rules/mumble-textures.md 5.3): as stored, a raw legacy image
// compressed as Murmur serves it, none for SuperUser or NULL; into a store without avatars only, kept by user id.
func TestTextures(t *testing.T) {
	path := fixtureDB(t)
	db, _ := sql.Open("sqlite", path)
	legacy := make([]byte, legacyTextureSize)
	legacy[0] = 9
	if _, err := db.Exec(`INSERT INTO users (server_id, user_id, name, texture) VALUES (1, 3, 'old', ?), (1, 4, 'empty', X'')`, legacy); err != nil {
		t.Fatal(err)
	}
	db.Exec(`UPDATE users SET texture = X'01' WHERE user_id = 0`)
	db.Close()
	tex, err := ReadTextures(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(tex) != 2 || tex[0].UserId != 1 || string(tex[0].Texture) != "\x89PNG" || tex[1].UserId != 3 {
		t.Fatalf("textures %+v", tex)
	}
	packed := tex[1].Texture
	if len(packed) >= legacyTextureSize || packed[0] != 0 || packed[1] != 2 || packed[2] != 0x32 || packed[3] != 0x80 {
		t.Errorf("legacy avatar not packed as qCompress: %d bytes, %x", len(packed), packed[:4])
	}
	zr, err := zlib.NewReader(bytes.NewReader(packed[4:]))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(zr)
	if !bytes.Equal(raw, legacy) {
		t.Error("the packed legacy avatar does not unpack to the original")
	}

	imp, _, _ := Read(path)
	s, err := store.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.Apply(1, &storev1.Command{Command: &storev1.Command_ImportMurmur{ImportMurmur: imp}})
	cmd := &storev1.Command{Command: &storev1.Command_ImportTextures{ImportTextures: &storev1.ImportTextures{Textures: tex}}}
	r, err := s.Apply(2, cmd)
	if err != nil || r.Error != "" || r.Imported != 1 {
		t.Fatalf("import %+v %v (only bob is registered here)", r, err)
	}
	if b, _ := s.Texture(1); string(b) != "\x89PNG" {
		t.Errorf("bob's avatar %q", b)
	}
	if r, _ := s.Apply(3, cmd); r.Error == "" {
		t.Error("a second avatar import went through")
	}
	// Unregistering takes the avatar along; registering keeps the one given.
	s.Apply(4, &storev1.Command{Command: &storev1.Command_UnregisterUser{UnregisterUser: &storev1.UnregisterUser{UserId: 1}}})
	if b, _ := s.Texture(1); b != nil {
		t.Error("the avatar stayed after unregistering")
	}
	res, _ := s.Apply(5, &storev1.Command{Command: &storev1.Command_RegisterUser{RegisterUser: &storev1.RegisterUser{CertHash: strings.Repeat("c", 40), Name: "cleo", Texture: []byte("pic")}}})
	if b, _ := s.Texture(res.UserId); string(b) != "pic" {
		t.Errorf("registration did not keep the avatar: %q", b)
	}
}
