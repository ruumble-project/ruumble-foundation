package voice

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruumble-project/ruumble-foundation/gen/mumble/mumbleproto"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/murmur"
	"github.com/ruumble-project/ruumble-foundation/internal/wire"
)

func TestImportedMurmurAcrossTheCluster(t *testing.T) {
	path := filepath.Join(t.TempDir(), "murmur.sqlite")
	db, _ := sql.Open("sqlite", path)
	_, err := db.Exec(`
CREATE TABLE meta (keystring TEXT PRIMARY KEY, value TEXT);
CREATE TABLE servers (server_id INTEGER PRIMARY KEY AUTOINCREMENT);
CREATE TABLE channels (server_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, parent_id INTEGER, name TEXT, inheritacl INTEGER);
CREATE TABLE channel_info (server_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, key INTEGER, value TEXT);
CREATE TABLE channel_links (server_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, link_id INTEGER NOT NULL);
CREATE TABLE channel_listeners (server_id INTEGER NOT NULL, user_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, volume_adjustment FLOAT, enabled SMALLINT);
CREATE TABLE acl (server_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, priority INTEGER, user_id INTEGER, group_name TEXT, apply_here INTEGER, apply_sub INTEGER, grantpriv INTEGER, revokepriv INTEGER);
CREATE TABLE groups (group_id INTEGER PRIMARY KEY AUTOINCREMENT, server_id INTEGER NOT NULL, name TEXT, channel_id INTEGER NOT NULL, inherit INTEGER, inheritable INTEGER);
CREATE TABLE group_members (group_id INTEGER NOT NULL, server_id INTEGER NOT NULL, user_id INTEGER NOT NULL, addit INTEGER);
CREATE TABLE users (server_id INTEGER NOT NULL, user_id INTEGER NOT NULL, name TEXT NOT NULL, pw TEXT, salt TEXT, kdfiterations INTEGER, lastchannel INTEGER, texture BLOB, last_active DATE, last_disconnect DATE);
CREATE TABLE user_info (server_id INTEGER NOT NULL, user_id INTEGER NOT NULL, key INTEGER, value TEXT);
CREATE TABLE bans (server_id INTEGER NOT NULL, base BLOB, mask INTEGER, name TEXT, hash TEXT, reason TEXT, start DATE, duration INTEGER);
INSERT INTO meta VALUES ('version', '9');
INSERT INTO servers VALUES (1);
INSERT INTO channels VALUES (1, 0, NULL, 'Office', NULL), (1, 1, 0, 'Floor 1', 1), (1, 2, 1, 'Kitchen', 1);
INSERT INTO acl VALUES (1, 0, 1, NULL, 'admin', 1, 1, 1, 0), (1, 2, 1, NULL, 'all', 1, 1, 0, 4);
INSERT INTO groups VALUES (1, 1, 'admin', 0, 1, 1);
`)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	imp, _, err := murmur.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	nodes := cluster(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := nodes[0].srv.cfg.State.Propose(ctx, &storev1.Command{Command: &storev1.Command_ImportMurmur{ImportMurmur: imp}})
	if err != nil || res.Error != "" {
		t.Fatalf("import: %v %+v", err, res)
	}
	// A client on node 3 sees the imported building with its ACL.
	eventually(t, "node 3 to have the kitchen", func() bool {
		nodes[2].srv.mu.Lock()
		defer nodes[2].srv.mu.Unlock()
		return nodes[2].srv.channels[2].Name == "Kitchen" && nodes[2].srv.channels[0].Name == "Office"
	})
	d := dial(t, nodes[2].addr)
	d.hello(1<<48|6<<32, "dave")
	names := map[uint32]string{}
	for {
		typ, body, err := wire.Read(d.conn)
		if err != nil {
			t.Fatal(err)
		}
		if typ == wire.TypeChannelState {
			var st mumbleproto.ChannelState
			proto.Unmarshal(body, &st)
			if st.Name != nil {
				names[st.GetChannelId()] = st.GetName()
			}
			if st.GetChannelId() == 2 && st.CanEnter != nil && st.GetCanEnter() {
				t.Error("dave may enter the kitchen, which the import closes")
			}
		}
		if typ == wire.TypeServerSync {
			break
		}
	}
	if names[0] != "Office" || names[1] != "Floor 1" || names[2] != "Kitchen" {
		t.Errorf("dave sees %v", names)
	}
	// Once is enough: a second import is refused.
	res, err = nodes[1].srv.cfg.State.Propose(ctx, &storev1.Command{Command: &storev1.Command_ImportMurmur{ImportMurmur: imp}})
	if err != nil || res.Error == "" {
		t.Errorf("second import: %v %+v", err, res)
	}
}
