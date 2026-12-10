package store

import (
	"database/sql"
	"fmt"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/acl"
)

const aclSchema = `
CREATE TABLE IF NOT EXISTS acl_entries (
	channel INTEGER NOT NULL,
	pos INTEGER NOT NULL,
	apply_here INTEGER NOT NULL,
	apply_subs INTEGER NOT NULL,
	user_id INTEGER NOT NULL,
	grp TEXT NOT NULL,
	grant_bits INTEGER NOT NULL,
	deny_bits INTEGER NOT NULL,
	PRIMARY KEY (channel, pos)
);
CREATE TABLE IF NOT EXISTS acl_groups (
	channel INTEGER NOT NULL,
	name TEXT NOT NULL,
	inherit INTEGER NOT NULL,
	inheritable INTEGER NOT NULL,
	PRIMARY KEY (channel, name)
);
CREATE TABLE IF NOT EXISTS acl_members (
	channel INTEGER NOT NULL,
	name TEXT NOT NULL,
	user_id INTEGER NOT NULL,
	removed INTEGER NOT NULL,
	PRIMARY KEY (channel, name, user_id, removed)
);
`

// seedACL gives a new store the default root of spec/rules/mumble-acl.md 10.1, once. Every node does the same, so the
// stores stay equal.
func seedACL(db *sql.DB) error {
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM meta WHERE key = 'acl_seeded'`).Scan(&n); err != nil || n > 0 {
		return err
	}
	// Stores from before ACLs have no inherit_acls column yet.
	var cols int
	if err := db.QueryRow(`SELECT count(*) FROM pragma_table_info('channels') WHERE name = 'inherit_acls'`).Scan(&cols); err != nil {
		return err
	}
	if cols == 0 {
		for _, q := range []string{
			`ALTER TABLE channels ADD COLUMN inherit_acls INTEGER NOT NULL DEFAULT 1`,
			`ALTER TABLE channels ADD COLUMN temporary INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE channels ADD COLUMN max_users INTEGER NOT NULL DEFAULT 0`,
		} {
			if _, err := db.Exec(q); err != nil {
				return err
			}
		}
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	root := acl.DefaultRoot()
	if err := writeACL(tx, acl.Root, root.InheritACLs, root.Groups, root.ACL); err != nil {
		tx.Rollback()
		return err
	}
	if _, err := tx.Exec(`INSERT INTO meta (key, value) VALUES ('acl_seeded', 1)`); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

func writeACL(tx *sql.Tx, ch uint32, inherit bool, groups map[string]acl.Group, entries []acl.Entry) error {
	for _, q := range []string{`DELETE FROM acl_entries WHERE channel = ?`, `DELETE FROM acl_groups WHERE channel = ?`, `DELETE FROM acl_members WHERE channel = ?`} {
		if _, err := tx.Exec(q, ch); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`UPDATE channels SET inherit_acls = ? WHERE id = ?`, inherit, ch); err != nil {
		return err
	}
	for _, g := range groups {
		if _, err := tx.Exec(`INSERT INTO acl_groups (channel, name, inherit, inheritable) VALUES (?, ?, ?, ?)`, ch, g.Name, g.Inherit, g.Inheritable); err != nil {
			return err
		}
		for _, list := range []struct {
			ids     []int32
			removed bool
		}{{g.Add, false}, {g.Remove, true}} {
			for _, id := range list.ids {
				if _, err := tx.Exec(`INSERT OR IGNORE INTO acl_members (channel, name, user_id, removed) VALUES (?, ?, ?, ?)`, ch, g.Name, id, list.removed); err != nil {
					return err
				}
			}
		}
	}
	for i, e := range entries {
		if _, err := tx.Exec(`INSERT INTO acl_entries (channel, pos, apply_here, apply_subs, user_id, grp, grant_bits, deny_bits) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			ch, i, e.ApplyHere, e.ApplySubs, e.UserID, e.Group, e.Grant, e.Deny); err != nil {
			return err
		}
	}
	return nil
}

func registered(tx *sql.Tx, id int32) (bool, error) {
	var n int
	err := tx.QueryRow(`SELECT count(*) FROM users WHERE id = ?`, id).Scan(&n)
	return n > 0, err
}

// EntryFrom turns a log entry into an ACL entry, with Mumble's mask on the bits (7.2, step 5).
func EntryFrom(e *storev1.ACLEntry) acl.Entry {
	uid := e.UserId
	group := e.Group
	if uid >= 0 {
		group = ""
	} else {
		uid = acl.NoUser
	}
	return acl.Entry{ApplyHere: e.ApplyHere, ApplySubs: e.ApplySubs, UserID: uid, Group: group, Grant: e.Grant & acl.All, Deny: e.Deny & acl.All}
}

func setACL(tx *sql.Tx, c *storev1.SetACL) (*storev1.Result, Change, error) {
	ok, err := exists(tx, c.ChannelId)
	if err != nil {
		return nil, Change{}, err
	}
	if !ok {
		return nil, Change{}, refuse("no channel %d", c.ChannelId)
	}
	groups := map[string]acl.Group{}
	for _, g := range c.Groups {
		ng := acl.Group{Name: g.Name, Inherit: g.Inherit, Inheritable: g.Inheritable}
		// Ids that are not registered users are dropped (7.2, step 4).
		for _, list := range []struct {
			in  []uint32
			out *[]int32
		}{{g.Add, &ng.Add}, {g.Remove, &ng.Remove}} {
			for _, id := range list.in {
				if ok, err := registered(tx, int32(id)); err != nil {
					return nil, Change{}, err
				} else if ok {
					*list.out = append(*list.out, int32(id))
				}
			}
		}
		groups[g.Name] = ng
	}
	var entries []acl.Entry
	for _, e := range c.Acls {
		ne := EntryFrom(e)
		if ne.UserID != acl.NoUser {
			if ok, err := registered(tx, ne.UserID); err != nil {
				return nil, Change{}, err
			} else if !ok {
				continue // 7.2, step 5
			}
		}
		entries = append(entries, ne)
	}
	if err := writeACL(tx, c.ChannelId, c.InheritAcls, groups, entries); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{ACL: true}, nil
}

// creatorACL gives a channel just created the creator's admin group and entry (6.5).
func creatorACL(tx *sql.Tx, ch uint32, c *storev1.CreateChannel) error {
	if c.AdminUserId != nil {
		if _, err := tx.Exec(`INSERT INTO acl_groups (channel, name, inherit, inheritable) VALUES (?, 'admin', 1, 1)`, ch); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO acl_members (channel, name, user_id, removed) VALUES (?, 'admin', ?, 0)`, ch, c.GetAdminUserId()); err != nil {
			return err
		}
	}
	if c.CreatorEntry != nil {
		e := EntryFrom(c.CreatorEntry)
		if _, err := tx.Exec(`INSERT INTO acl_entries (channel, pos, apply_here, apply_subs, user_id, grp, grant_bits, deny_bits) VALUES (?, 0, ?, ?, ?, ?, ?, ?)`,
			ch, e.ApplyHere, e.ApplySubs, e.UserID, e.Group, e.Grant, e.Deny); err != nil {
			return err
		}
	}
	return nil
}

// forgetUser removes a user that was unregistered from every ACL entry and group (6.9).
func forgetUser(tx *sql.Tx, id uint32) error {
	if _, err := tx.Exec(`DELETE FROM acl_entries WHERE user_id = ?`, id); err != nil {
		return err
	}
	_, err := tx.Exec(`DELETE FROM acl_members WHERE user_id = ?`, id)
	return err
}

// forgetChannel removes a removed channel's ACL and groups.
func forgetChannel(tx *sql.Tx, id uint32) error {
	for _, q := range []string{`DELETE FROM acl_entries WHERE channel = ?`, `DELETE FROM acl_groups WHERE channel = ?`, `DELETE FROM acl_members WHERE channel = ?`} {
		if _, err := tx.Exec(q, id); err != nil {
			return err
		}
	}
	return nil
}

// Tree reads the channels with their ACLs and groups, for evaluation.
func (s *Store) Tree() (acl.Tree, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := acl.Tree{}
	rows, err := s.db.Query(`SELECT id, parent, inherit_acls FROM channels`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		c := &acl.Channel{Groups: map[string]acl.Group{}}
		if err := rows.Scan(&c.ID, &c.Parent, &c.InheritACLs); err != nil {
			rows.Close()
			return nil, err
		}
		t[c.ID] = c
	}
	rows.Close()
	rows, err = s.db.Query(`SELECT channel, apply_here, apply_subs, user_id, grp, grant_bits, deny_bits FROM acl_entries ORDER BY channel, pos`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var ch uint32
		var e acl.Entry
		if err := rows.Scan(&ch, &e.ApplyHere, &e.ApplySubs, &e.UserID, &e.Group, &e.Grant, &e.Deny); err != nil {
			rows.Close()
			return nil, err
		}
		if c := t[ch]; c != nil {
			c.ACL = append(c.ACL, e)
		}
	}
	rows.Close()
	rows, err = s.db.Query(`SELECT channel, name, inherit, inheritable FROM acl_groups`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var ch uint32
		var g acl.Group
		if err := rows.Scan(&ch, &g.Name, &g.Inherit, &g.Inheritable); err != nil {
			rows.Close()
			return nil, err
		}
		if c := t[ch]; c != nil {
			c.Groups[g.Name] = g
		}
	}
	rows.Close()
	rows, err = s.db.Query(`SELECT channel, name, user_id, removed FROM acl_members ORDER BY channel, name, user_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var ch uint32
		var name string
		var id int32
		var removed bool
		if err := rows.Scan(&ch, &name, &id, &removed); err != nil {
			return nil, err
		}
		c := t[ch]
		if c == nil {
			continue
		}
		g, ok := c.Groups[name]
		if !ok {
			return nil, fmt.Errorf("member of group %q without the group on channel %d", name, ch)
		}
		if removed {
			g.Remove = append(g.Remove, id)
		} else {
			g.Add = append(g.Add, id)
		}
		c.Groups[name] = g
	}
	return t, rows.Err()
}
