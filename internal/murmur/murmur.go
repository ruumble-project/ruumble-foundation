// Package murmur reads a Murmur database for the one-time import into the foundation (ADR-0037). It reads Murmur
// 1.5's schema (meta "version" 9), which the production server writes; the meaning of its numeric keys was
// observed by filling a Murmur 1.5.857 through the protocol and looking at the rows, not taken from its code.
package murmur

import (
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// Keys of channel_info and user_info in schema 9, as observed.
const (
	channelDescription = 0
	channelPosition    = 1
	channelMaxUsers    = 2
	userComment        = 2
	userCertHash       = 3
)

// Report says what the import takes over and what it leaves out, for the operator.
type Report struct {
	Server                     int64
	Channels, Users, Bans, ACL int
	Groups                     int
	Dropped                    []string
}

// Read reads the first virtual server of a Murmur database. It opens the file read-only.
func Read(path string) (*storev1.ImportMurmur, *Report, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		return nil, nil, err
	}
	defer db.Close()
	var version string
	if err := db.QueryRow(`SELECT value FROM meta WHERE keystring = 'version'`).Scan(&version); err != nil {
		return nil, nil, fmt.Errorf("%s: no Murmur 1.5 schema (meta.version): %w", path, err)
	}
	if version != "9" {
		return nil, nil, fmt.Errorf("%s: Murmur schema version %s; the import reads version 9 (Murmur 1.5)", path, version)
	}
	rep := &Report{}
	var servers int
	db.QueryRow(`SELECT count(*) FROM servers`).Scan(&servers)
	if err := db.QueryRow(`SELECT min(server_id) FROM servers`).Scan(&rep.Server); err != nil {
		return nil, nil, err
	}
	if servers > 1 {
		rep.Dropped = append(rep.Dropped, fmt.Sprintf("%d more virtual servers: only server %d is imported", servers-1, rep.Server))
	}
	srv := rep.Server
	out := &storev1.ImportMurmur{RootName: "Root"}

	// Users first: entries and members naming users that are not taken over are dropped.
	users := map[uint32]bool{}
	rows, err := db.Query(`SELECT user_id, name, coalesce(lastchannel, 0), coalesce(last_disconnect, '') FROM users WHERE server_id = ? ORDER BY user_id`, srv)
	if err != nil {
		return nil, nil, err
	}
	var imported []*storev1.ImportedUser
	for rows.Next() {
		u := &storev1.ImportedUser{}
		var last string
		if err := rows.Scan(&u.Id, &u.Name, &u.LastChannel, &last); err != nil {
			rows.Close()
			return nil, nil, err
		}
		u.LastSeenUnixMs = parseTime(last)
		imported = append(imported, u)
	}
	rows.Close()
	info := map[uint32]map[int]string{}
	rows, err = db.Query(`SELECT user_id, key, coalesce(value, '') FROM user_info WHERE server_id = ?`, srv)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var id uint32
		var key int
		var value string
		rows.Scan(&id, &key, &value)
		if info[id] == nil {
			info[id] = map[int]string{}
		}
		info[id][key] = value
	}
	rows.Close()
	for _, u := range imported {
		u.CertHash = strings.ToLower(info[u.Id][userCertHash])
		u.Comment = info[u.Id][userComment]
		switch {
		case u.Id == 0:
			rep.Dropped = append(rep.Dropped, "user 0 (SuperUser): the foundation has no SuperUser; use -admins")
		case u.CertHash == "":
			rep.Dropped = append(rep.Dropped, fmt.Sprintf("user %d %q: registered without certificate, cannot log in to the foundation", u.Id, u.Name))
		default:
			users[u.Id] = true
			out.Users = append(out.Users, u)
		}
	}

	// Channels, with their info, links, groups and ACLs.
	byID := map[uint32]*storev1.ImportedChannel{}
	rows, err = db.Query(`SELECT channel_id, parent_id, coalesce(name, ''), coalesce(inheritacl, 1) FROM channels WHERE server_id = ? ORDER BY channel_id`, srv)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		c := &storev1.ImportedChannel{}
		var parent sql.NullInt64
		var inherit int
		if err := rows.Scan(&c.Id, &parent, &c.Name, &inherit); err != nil {
			rows.Close()
			return nil, nil, err
		}
		c.ParentId = uint32(parent.Int64)
		c.InheritAcls = inherit != 0
		if c.Id == 0 {
			out.RootName, c.InheritAcls = c.Name, true
		}
		byID[c.Id] = c
	}
	rows.Close()
	rows, err = db.Query(`SELECT channel_id, key, coalesce(value, '') FROM channel_info WHERE server_id = ?`, srv)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var id uint32
		var key int
		var value string
		rows.Scan(&id, &key, &value)
		c := byID[id]
		if c == nil {
			continue
		}
		switch key {
		case channelDescription:
			c.Description = value
		case channelPosition:
			n, _ := strconv.Atoi(value)
			c.Position = int32(n)
		case channelMaxUsers:
			n, _ := strconv.Atoi(value)
			c.MaxUsers = uint32(n)
		}
	}
	rows.Close()
	rows, err = db.Query(`SELECT channel_id, link_id FROM channel_links WHERE server_id = ?`, srv)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var a, b uint32
		rows.Scan(&a, &b)
		if c := byID[a]; c != nil && byID[b] != nil {
			c.Links = append(c.Links, b)
		}
	}
	rows.Close()
	groups := map[int64]*storev1.ACLGroup{}
	rows, err = db.Query(`SELECT group_id, coalesce(name, ''), channel_id, coalesce(inherit, 1), coalesce(inheritable, 1) FROM groups WHERE server_id = ? ORDER BY group_id`, srv)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var gid int64
		var ch uint32
		var inherit, inheritable int
		g := &storev1.ACLGroup{}
		rows.Scan(&gid, &g.Name, &ch, &inherit, &inheritable)
		g.Inherit, g.Inheritable = inherit != 0, inheritable != 0
		if c := byID[ch]; c != nil {
			c.Groups = append(c.Groups, g)
			groups[gid] = g
			rep.Groups++
		}
	}
	rows.Close()
	rows, err = db.Query(`SELECT group_id, user_id, coalesce(addit, 1) FROM group_members WHERE server_id = ?`, srv)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var gid int64
		var uid uint32
		var add int
		rows.Scan(&gid, &uid, &add)
		g := groups[gid]
		if g == nil {
			continue
		}
		if !users[uid] {
			rep.Dropped = append(rep.Dropped, fmt.Sprintf("member %d of group %q: user not taken over", uid, g.Name))
			continue
		}
		if add != 0 {
			g.Add = append(g.Add, uid)
		} else {
			g.Remove = append(g.Remove, uid)
		}
	}
	rows.Close()
	rows, err = db.Query(`SELECT channel_id, user_id, coalesce(group_name, ''), coalesce(apply_here, 1), coalesce(apply_sub, 1), coalesce(grantpriv, 0), coalesce(revokepriv, 0) FROM acl WHERE server_id = ? ORDER BY channel_id, priority`, srv)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var ch uint32
		var uid sql.NullInt64
		var here, sub int
		e := &storev1.ACLEntry{UserId: -1}
		rows.Scan(&ch, &uid, &e.Group, &here, &sub, &e.Grant, &e.Deny)
		e.ApplyHere, e.ApplySubs = here != 0, sub != 0
		c := byID[ch]
		if c == nil {
			continue
		}
		if uid.Valid {
			if !users[uint32(uid.Int64)] {
				rep.Dropped = append(rep.Dropped, fmt.Sprintf("ACL entry on channel %d for user %d: user not taken over", ch, uid.Int64))
				continue
			}
			e.UserId, e.Group = int32(uid.Int64), ""
		}
		c.Acls = append(c.Acls, e)
		rep.ACL++
	}
	rows.Close()
	ids := make([]uint32, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		out.Channels = append(out.Channels, byID[id])
	}

	rows, err = db.Query(`SELECT base, coalesce(mask, 128), coalesce(name, ''), coalesce(hash, ''), coalesce(reason, ''), coalesce(start, ''), coalesce(duration, 0) FROM bans WHERE server_id = ?`, srv)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		b := &storev1.Ban{}
		var start string
		rows.Scan(&b.Address, &b.Mask, &b.Name, &b.CertHash, &b.Reason, &start, &b.Duration)
		b.StartUnixMs = parseTime(start)
		if len(b.Address) != 16 {
			b.Address, b.Mask = nil, 0
		}
		out.Bans = append(out.Bans, b)
	}
	rows.Close()
	var listeners int
	db.QueryRow(`SELECT count(*) FROM channel_listeners WHERE server_id = ?`, srv).Scan(&listeners)
	if listeners > 0 {
		rep.Dropped = append(rep.Dropped, fmt.Sprintf("%d stored channel listeners: the foundation keeps listening for the session only", listeners))
	}
	var textures int
	db.QueryRow(`SELECT count(*) FROM users WHERE server_id = ? AND texture IS NOT NULL AND length(texture) > 0`, srv).Scan(&textures)
	if textures > 0 {
		rep.Dropped = append(rep.Dropped, fmt.Sprintf("%d avatars: they come over with -import-textures (ADR-0041)", textures))
	}
	rep.Channels, rep.Users, rep.Bans = len(out.Channels), len(out.Users), len(out.Bans)
	return out, rep, nil
}

// parseTime reads Murmur's dates ("2026-12-10 10:58:11", or ISO with "T" and "Z"); 0 when empty or unreadable.
func parseTime(s string) int64 {
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05.000Z", "2006-01-02T15:04:05Z", "2006-01-02T15:04:05"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UnixMilli()
		}
	}
	return 0
}

// TLS returns the certificate and private key the first virtual server of a Murmur database presents to clients,
// in PEM as Murmur keeps them (table config, keys "certificate" and "key"). Clients have accepted this certificate,
// so a node that takes Murmur's place presents the same one. Opens the file read-only.
func TLS(path string) (cert, key []byte, err error) {
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		return nil, nil, err
	}
	defer db.Close()
	var srv int64
	if err := db.QueryRow(`SELECT min(server_id) FROM servers`).Scan(&srv); err != nil {
		return nil, nil, err
	}
	var c, k string
	if err := db.QueryRow(`SELECT value FROM config WHERE server_id = ? AND key = 'certificate'`, srv).Scan(&c); err != nil {
		return nil, nil, fmt.Errorf("%s: no certificate of server %d: %w", path, srv, err)
	}
	if err := db.QueryRow(`SELECT value FROM config WHERE server_id = ? AND key = 'key'`, srv).Scan(&k); err != nil {
		return nil, nil, fmt.Errorf("%s: no key of server %d: %w", path, srv, err)
	}
	return []byte(c), []byte(k), nil
}
