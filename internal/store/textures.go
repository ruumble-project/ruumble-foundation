package store

import (
	"database/sql"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// Avatars of registered users (site office ADR-0041, spec/rules/mumble-textures.md): the image bytes as the client
// sent them, one row per user that has one. A user's row goes with the registration.

const texturesSchema = `
CREATE TABLE IF NOT EXISTS user_textures (
	user_id INTEGER PRIMARY KEY,
	texture BLOB NOT NULL
);
`

// MaxTexture bounds what the store keeps for one avatar, whatever the building's limit; the node checks the
// building's limit before it proposes.
const MaxTexture = 8 << 20

func putTexture(tx *sql.Tx, userID uint32, texture []byte) error {
	if len(texture) == 0 {
		_, err := tx.Exec(`DELETE FROM user_textures WHERE user_id = ?`, userID)
		return err
	}
	_, err := tx.Exec(`INSERT INTO user_textures (user_id, texture) VALUES (?, ?)
		ON CONFLICT (user_id) DO UPDATE SET texture = excluded.texture`, userID, texture)
	return err
}

func registeredID(tx *sql.Tx, id uint32) (bool, error) {
	var n int
	err := tx.QueryRow(`SELECT count(*) FROM users WHERE id = ?`, id).Scan(&n)
	return n > 0, err
}

func setTexture(tx *sql.Tx, c *storev1.SetTexture) (*storev1.Result, Change, error) {
	ok, err := registeredID(tx, c.UserId)
	if err != nil {
		return nil, Change{}, err
	}
	if !ok {
		return nil, Change{}, refuse("no registered user %d", c.UserId)
	}
	if len(c.Texture) > MaxTexture {
		return nil, Change{}, refuse("an avatar has at most %d bytes", MaxTexture)
	}
	if err := putTexture(tx, c.UserId, c.Texture); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{Textures: []uint32{c.UserId}}, nil
}

func importTextures(tx *sql.Tx, c *storev1.ImportTextures) (*storev1.Result, Change, error) {
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM user_textures`).Scan(&n); err != nil {
		return nil, Change{}, err
	}
	if n > 0 {
		return nil, Change{}, refuse("avatars are stored already; the import goes into a store without any")
	}
	var change Change
	for _, t := range c.Textures {
		ok, err := registeredID(tx, t.UserId)
		if err != nil {
			return nil, Change{}, err
		}
		if !ok || len(t.Texture) == 0 || len(t.Texture) > MaxTexture {
			continue
		}
		if err := putTexture(tx, t.UserId, t.Texture); err != nil {
			return nil, Change{}, err
		}
		change.Textures = append(change.Textures, t.UserId)
	}
	return &storev1.Result{Imported: uint32(len(change.Textures))}, change, nil
}

// Textures is every stored avatar by user id.
func (s *Store) Textures() (map[uint32][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT user_id, texture FROM user_textures`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[uint32][]byte{}
	for rows.Next() {
		var id uint32
		var b []byte
		if err := rows.Scan(&id, &b); err != nil {
			return nil, err
		}
		out[id] = b
	}
	return out, rows.Err()
}

// Texture is one user's avatar; nil without one.
func (s *Store) Texture(userID uint32) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b []byte
	err := s.db.QueryRow(`SELECT texture FROM user_textures WHERE user_id = ?`, userID).Scan(&b)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return b, err
}
