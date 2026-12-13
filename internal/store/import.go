package store

import (
	"database/sql"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
)

// importMurmur takes over a Murmur database (ADR-0037), into a fresh store only: nothing but the root, its default
// ACL and no users or bans. Ids are kept.
func importMurmur(tx *sql.Tx, c *storev1.ImportMurmur) (*storev1.Result, Change, error) {
	var channels, users, bans int
	tx.QueryRow(`SELECT count(*) FROM channels`).Scan(&channels)
	tx.QueryRow(`SELECT count(*) FROM users`).Scan(&users)
	tx.QueryRow(`SELECT count(*) FROM bans`).Scan(&bans)
	if channels > 1 || users > 0 || bans > 0 {
		return nil, Change{}, refuse("the import goes into a fresh cluster only; this one has %d channels, %d users and %d bans", channels-1, users, bans)
	}
	known := map[uint32]bool{0: true}
	for _, ch := range c.Channels {
		known[ch.Id] = true
	}
	for _, ch := range c.Channels {
		if ch.Id == 0 {
			// The root keeps its description too: Ruumble's plugin reads the service's address from it.
			if _, err := tx.Exec(`UPDATE channels SET name = ?, description = ?, position = ?, max_users = ? WHERE id = 0`,
				c.RootName, ch.Description, ch.Position, ch.MaxUsers); err != nil {
				return nil, Change{}, err
			}
			continue
		}
		if !known[ch.ParentId] {
			return nil, Change{}, refuse("channel %d has no parent %d", ch.Id, ch.ParentId)
		}
		if _, err := tx.Exec(`INSERT INTO channels (id, parent, name, description, position, max_users) VALUES (?, ?, ?, ?, ?, ?)`,
			ch.Id, ch.ParentId, ch.Name, ch.Description, ch.Position, ch.MaxUsers); err != nil {
			return nil, Change{}, err
		}
	}
	for _, ch := range c.Channels {
		groups := map[string]acl.Group{}
		for _, g := range ch.Groups {
			ng := acl.Group{Name: g.Name, Inherit: g.Inherit, Inheritable: g.Inheritable}
			for _, id := range g.Add {
				ng.Add = append(ng.Add, int32(id))
			}
			for _, id := range g.Remove {
				ng.Remove = append(ng.Remove, int32(id))
			}
			groups[g.Name] = ng
		}
		var entries []acl.Entry
		for _, e := range ch.Acls {
			entries = append(entries, EntryFrom(e))
		}
		if err := writeACL(tx, ch.Id, ch.InheritAcls, groups, entries); err != nil {
			return nil, Change{}, err
		}
		for _, l := range ch.Links {
			if !known[l] {
				continue
			}
			if _, err := tx.Exec(`INSERT OR IGNORE INTO links (a, b) VALUES (?, ?)`, min(ch.Id, l), max(ch.Id, l)); err != nil {
				return nil, Change{}, err
			}
		}
	}
	for _, u := range c.Users {
		if _, err := tx.Exec(`INSERT INTO users (id, name, cert_hash, comment, last_seen, last_channel) VALUES (?, ?, ?, ?, ?, ?)`,
			u.Id, u.Name, u.CertHash, u.Comment, u.LastSeenUnixMs, u.LastChannel); err != nil {
			return nil, Change{}, refuse("user %d %q: %v", u.Id, u.Name, err)
		}
	}
	for _, b := range c.Bans {
		if err := insertBan(tx, b); err != nil {
			return nil, Change{}, err
		}
	}
	return &storev1.Result{}, Change{Reset: true}, nil
}
