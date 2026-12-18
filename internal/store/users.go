package store

import (
	"database/sql"
	"errors"
	"strings"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// Lengths Mumble clients accept.
const (
	maxUserName = 128
	maxComment  = 5000
)

// User is a registered user (ADR-0036).
type User struct {
	ID             uint32
	Name           string
	CertHash       string
	Comment        string
	LastSeenUnixMs int64
	LastChannel    uint32
}

const usersSchema = `
CREATE TABLE IF NOT EXISTS users (
	id INTEGER PRIMARY KEY,
	name TEXT NOT NULL UNIQUE COLLATE NOCASE,
	cert_hash TEXT NOT NULL UNIQUE,
	comment TEXT NOT NULL DEFAULT '',
	last_seen INTEGER NOT NULL DEFAULT 0,
	last_channel INTEGER NOT NULL DEFAULT 0
);
`

func checkUserName(tx *sql.Tx, name string, self int64) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > maxUserName {
		return "", refuse("a user name needs 1 to %d characters", maxUserName)
	}
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM users WHERE name = ? AND id != ?`, name, self).Scan(&n); err != nil {
		return "", err
	}
	if n > 0 {
		return "", refuse("the name %q is registered already", name)
	}
	return name, nil
}

func registerUser(tx *sql.Tx, c *storev1.RegisterUser) (*storev1.Result, Change, error) {
	if c.CertHash == "" {
		return nil, Change{}, refuse("only a client with a certificate can be registered")
	}
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM users WHERE cert_hash = ?`, c.CertHash).Scan(&n); err != nil {
		return nil, Change{}, err
	}
	if n > 0 {
		return nil, Change{}, refuse("this certificate is registered already")
	}
	name, err := checkUserName(tx, c.Name, -1)
	if err != nil {
		return nil, Change{}, err
	}
	if len(c.Comment) > maxComment {
		return nil, Change{}, refuse("the comment is longer than %d characters", maxComment)
	}
	// User 0 is Mumble's SuperUser, which the foundation does not have (ADR-0036): numbers start at 1.
	var id uint32
	if err := tx.QueryRow(`SELECT coalesce(max(id), 0) + 1 FROM users`).Scan(&id); err != nil {
		return nil, Change{}, err
	}
	if _, err := tx.Exec(`INSERT INTO users (id, name, cert_hash, comment) VALUES (?, ?, ?, ?)`, id, name, c.CertHash, c.Comment); err != nil {
		return nil, Change{}, err
	}
	u, err := user(tx, `id = ?`, id)
	if err != nil {
		return nil, Change{}, err
	}
	change := Change{Users: []User{u}}
	if len(c.Texture) > 0 {
		if err := putTexture(tx, id, c.Texture); err != nil {
			return nil, Change{}, err
		}
		change.Textures = []uint32{id}
	}
	return &storev1.Result{UserId: id}, change, nil
}

func updateUser(tx *sql.Tx, c *storev1.UpdateUser) (*storev1.Result, Change, error) {
	u, err := user(tx, `id = ?`, c.UserId)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, Change{}, refuse("no registered user %d", c.UserId)
	}
	if err != nil {
		return nil, Change{}, err
	}
	if c.Name != nil {
		if u.Name, err = checkUserName(tx, c.GetName(), int64(c.UserId)); err != nil {
			return nil, Change{}, err
		}
	}
	if c.Comment != nil {
		if len(c.GetComment()) > maxComment {
			return nil, Change{}, refuse("the comment is longer than %d characters", maxComment)
		}
		u.Comment = c.GetComment()
	}
	if c.LastSeenUnixMs != nil {
		u.LastSeenUnixMs = c.GetLastSeenUnixMs()
	}
	if c.LastChannel != nil {
		u.LastChannel = c.GetLastChannel()
	}
	if _, err := tx.Exec(`UPDATE users SET name = ?, comment = ?, last_seen = ?, last_channel = ? WHERE id = ?`,
		u.Name, u.Comment, u.LastSeenUnixMs, u.LastChannel, u.ID); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{Users: []User{u}}, nil
}

func unregisterUser(tx *sql.Tx, c *storev1.UnregisterUser) (*storev1.Result, Change, error) {
	res, err := tx.Exec(`DELETE FROM users WHERE id = ?`, c.UserId)
	if err != nil {
		return nil, Change{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, Change{}, refuse("no registered user %d", c.UserId)
	}
	if err := forgetUser(tx, c.UserId); err != nil {
		return nil, Change{}, err
	}
	if err := putTexture(tx, c.UserId, nil); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{UsersRemoved: []uint32{c.UserId}, ACL: true, Textures: []uint32{c.UserId}}, nil
}

func user(q querier, where string, arg any) (User, error) {
	var u User
	err := q.QueryRow(`SELECT id, name, cert_hash, comment, last_seen, last_channel FROM users WHERE `+where, arg).
		Scan(&u.ID, &u.Name, &u.CertHash, &u.Comment, &u.LastSeenUnixMs, &u.LastChannel)
	return u, err
}

// UserByCert is the user registered with a certificate hash.
func (s *Store) UserByCert(hash string) (User, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := user(s.db, `cert_hash = ?`, hash)
	return u, err == nil
}

// UserByName is the user registered under a name, in any case.
func (s *Store) UserByName(name string) (User, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := user(s.db, `name = ?`, strings.TrimSpace(name))
	return u, err == nil
}

// UserByID is a registered user by number.
func (s *Store) UserByID(id uint32) (User, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := user(s.db, `id = ?`, id)
	return u, err == nil
}

// Users lists the registered users by number.
func (s *Store) Users() ([]User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT id, name, cert_hash, comment, last_seen, last_channel FROM users ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []User
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.Name, &u.CertHash, &u.Comment, &u.LastSeenUnixMs, &u.LastChannel); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}
