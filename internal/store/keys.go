package store

import (
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// Keys of paired browsers (ADR-0004, ADR-0015 and ADR-0017 in the server, site office ADR-0038): one row per device
// token, by the token's SHA-256. noticed is the JSON list of plugin addresses told about the key, NULL for keys from
// before ADR-0017, which are never told.

const keysSchema = `
CREATE TABLE IF NOT EXISTS device_keys (
	token_sha256 TEXT PRIMARY KEY,
	cert_hash TEXT NOT NULL,
	name TEXT NOT NULL,
	created_ms INTEGER NOT NULL,
	device TEXT NOT NULL DEFAULT '',
	last_used_ms INTEGER NOT NULL DEFAULT 0,
	noticed TEXT
);
CREATE INDEX IF NOT EXISTS device_keys_cert ON device_keys (cert_hash);
`

// The rules of keys, the same as the server's pairing.ts had them.
const (
	// KeyTouchMs: last used is written at most this often per key.
	KeyTouchMs = 60 * 60 * 1000
	// KeyNoticeMs: a new key is announced to plugin connections from further addresses for this long.
	KeyNoticeMs = 30 * 24 * 60 * 60 * 1000
	// KeyNoticedMax: at most this many addresses are remembered per key.
	KeyNoticedMax = 5
	// keyDeviceChars and keyAddressChars bound what a key keeps.
	keyDeviceChars  = 64
	keyAddressChars = 64
)

// Key is one paired browser.
type Key struct {
	TokenSHA256 string
	CertHash    string
	Name        string
	CreatedMs   int64
	Device      string
	LastUsedMs  int64
	// Noticed are the plugin addresses told about the key; nil: from before ADR-0017, never told.
	Noticed []string
}

// ID is the key's public name: the first 16 hex digits of its token hash.
func (k Key) ID() string { return k.TokenSHA256[:16] }

// Proto is the key as the API has it.
func (k Key) Proto() *foundationv1.DeviceKey {
	return &foundationv1.DeviceKey{TokenSha256: k.TokenSHA256, CertHash: k.CertHash, Name: k.Name, CreatedUnixMs: k.CreatedMs, Device: k.Device, LastUsedUnixMs: k.LastUsedMs}
}

// NeedsTouch says whether a web UI connecting at nowMs with device changes the key.
func (k Key) NeedsTouch(device string, nowMs int64) bool {
	return nowMs-k.LastUsedMs >= KeyTouchMs || (k.Device == "" && device != "")
}

// Unnoticed says whether a plugin connection from address at nowMs is to be told about the key.
func (k Key) Unnoticed(address string, nowMs int64) bool {
	return k.Noticed != nil && !slices.Contains(k.Noticed, address) && nowMs-k.CreatedMs <= KeyNoticeMs
}

// ValidTokenHash says whether h is a SHA-256 in hex.
func ValidTokenHash(h string) bool {
	b, err := hex.DecodeString(h)
	return err == nil && len(b) == 32 && hex.EncodeToString(b) == h
}

func validCertHash(h string) bool {
	b, err := hex.DecodeString(h)
	return err == nil && len(b) == 20
}

func cut(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}

type rowScanner interface{ Scan(...any) error }

func scanKey(r rowScanner) (Key, error) {
	var k Key
	var noticed sql.NullString
	if err := r.Scan(&k.TokenSHA256, &k.CertHash, &k.Name, &k.CreatedMs, &k.Device, &k.LastUsedMs, &noticed); err != nil {
		return Key{}, err
	}
	if noticed.Valid {
		k.Noticed = []string{}
		if err := json.Unmarshal([]byte(noticed.String), &k.Noticed); err != nil {
			return Key{}, err
		}
	}
	return k, nil
}

const keyColumns = `token_sha256, cert_hash, name, created_ms, device, last_used_ms, noticed`

func readKey(tx *sql.Tx, hash string) (Key, bool, error) {
	k, err := scanKey(tx.QueryRow(`SELECT `+keyColumns+` FROM device_keys WHERE token_sha256 = ?`, hash))
	if errors.Is(err, sql.ErrNoRows) {
		return Key{}, false, nil
	}
	return k, err == nil, err
}

func putKey(tx *sql.Tx, k Key) error {
	var noticed any
	if k.Noticed != nil {
		b, _ := json.Marshal(k.Noticed)
		noticed = string(b)
	}
	_, err := tx.Exec(`INSERT INTO device_keys (`+keyColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (token_sha256) DO UPDATE SET cert_hash = excluded.cert_hash, name = excluded.name, created_ms = excluded.created_ms,
		device = excluded.device, last_used_ms = excluded.last_used_ms, noticed = excluded.noticed`,
		k.TokenSHA256, k.CertHash, k.Name, k.CreatedMs, k.Device, k.LastUsedMs, noticed)
	return err
}

func keyIssue(tx *sql.Tx, cmd *storev1.Command, c *storev1.KeyIssue) (*storev1.Result, Change, error) {
	if !ValidTokenHash(c.TokenSha256) || !validCertHash(c.CertHash) {
		return nil, Change{}, refuse("a key needs a token hash of 64 and a certificate hash of 40 hex digits")
	}
	if _, ok, err := readKey(tx, c.TokenSha256); err != nil || ok {
		if err != nil {
			return nil, Change{}, err
		}
		return nil, Change{}, refuseCode("exists", "the key is stored already")
	}
	at := cmd.ProposedAtUnixMs
	k := Key{TokenSHA256: c.TokenSha256, CertHash: c.CertHash, Name: cut(c.Name, maxName), CreatedMs: at, Device: cut(c.Device, keyDeviceChars), LastUsedMs: at, Noticed: []string{}}
	if err := putKey(tx, k); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{Keys: []*foundationv1.DeviceKey{k.Proto()}}, Change{Keys: true}, nil
}

func keyTouch(tx *sql.Tx, cmd *storev1.Command, c *storev1.KeyTouch) (*storev1.Result, Change, error) {
	k, ok, err := readKey(tx, c.TokenSha256)
	if err != nil {
		return nil, Change{}, err
	}
	if !ok {
		return nil, Change{}, refuseCode("not-found", "no such key")
	}
	at := cmd.ProposedAtUnixMs
	if !k.NeedsTouch(c.Device, at) {
		return &storev1.Result{Keys: []*foundationv1.DeviceKey{k.Proto()}}, Change{}, nil
	}
	if at-k.LastUsedMs >= KeyTouchMs {
		k.LastUsedMs = at
	}
	if k.Device == "" {
		k.Device = cut(c.Device, keyDeviceChars)
	}
	if err := putKey(tx, k); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{Keys: []*foundationv1.DeviceKey{k.Proto()}}, Change{Keys: true}, nil
}

func keyNotice(tx *sql.Tx, cmd *storev1.Command, c *storev1.KeyNotice) (*storev1.Result, Change, error) {
	address := cut(c.Address, keyAddressChars)
	rows, err := tx.Query(`SELECT `+keyColumns+` FROM device_keys WHERE cert_hash = ? ORDER BY created_ms, token_sha256`, c.CertHash)
	if err != nil {
		return nil, Change{}, err
	}
	var found []Key
	for rows.Next() {
		k, err := scanKey(rows)
		if err != nil {
			rows.Close()
			return nil, Change{}, err
		}
		if k.Unnoticed(address, cmd.ProposedAtUnixMs) {
			found = append(found, k)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, Change{}, err
	}
	res := &storev1.Result{}
	for _, k := range found {
		k.Noticed = append(k.Noticed, address)
		if len(k.Noticed) > KeyNoticedMax {
			k.Noticed = k.Noticed[len(k.Noticed)-KeyNoticedMax:]
		}
		if err := putKey(tx, k); err != nil {
			return nil, Change{}, err
		}
		res.Keys = append(res.Keys, k.Proto())
	}
	// The addresses are not in the snapshot: nothing anyone sees changed.
	return res, Change{}, nil
}

func keyRevoke(tx *sql.Tx, c *storev1.KeyRevoke) (*storev1.Result, Change, error) {
	k, ok, err := readKey(tx, c.TokenSha256)
	if err != nil {
		return nil, Change{}, err
	}
	if !ok {
		return nil, Change{}, refuseCode("not-found", "no such key")
	}
	if _, err := tx.Exec(`DELETE FROM device_keys WHERE token_sha256 = ?`, c.TokenSha256); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{Keys: []*foundationv1.DeviceKey{k.Proto()}}, Change{Keys: true}, nil
}

func keyImport(tx *sql.Tx, c *storev1.KeyImport) (*storev1.Result, Change, error) {
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM device_keys`).Scan(&n); err != nil {
		return nil, Change{}, err
	}
	if n > 0 {
		return nil, Change{}, refuse("keys are stored already; the import goes into a store without any")
	}
	var imported uint32
	for _, ik := range c.Keys {
		p := ik.GetKey()
		if !ValidTokenHash(p.GetTokenSha256()) || !validCertHash(p.GetCertHash()) {
			continue
		}
		k := Key{TokenSHA256: p.TokenSha256, CertHash: p.CertHash, Name: cut(p.Name, maxName), CreatedMs: p.CreatedUnixMs, Device: cut(p.Device, keyDeviceChars), LastUsedMs: p.LastUsedUnixMs}
		if !ik.NeverNotice {
			k.Noticed = []string{}
			for _, a := range ik.Noticed {
				k.Noticed = append(k.Noticed, cut(a, keyAddressChars))
			}
			if len(k.Noticed) > KeyNoticedMax {
				k.Noticed = k.Noticed[len(k.Noticed)-KeyNoticedMax:]
			}
		}
		if _, ok, err := readKey(tx, k.TokenSHA256); err != nil || ok {
			if err != nil {
				return nil, Change{}, err
			}
			continue
		}
		if err := putKey(tx, k); err != nil {
			return nil, Change{}, err
		}
		imported++
	}
	return &storev1.Result{Imported: imported}, Change{Keys: imported > 0}, nil
}

// Keys is every key of a paired browser, oldest first.
func (s *Store) Keys() ([]Key, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT ` + keyColumns + ` FROM device_keys ORDER BY created_ms, token_sha256`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Key
	for rows.Next() {
		k, err := scanKey(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}
