package store

import (
	"database/sql"
	"net"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

const bansSchema = `
CREATE TABLE IF NOT EXISTS bans (
	pos INTEGER PRIMARY KEY,
	address BLOB NOT NULL,
	mask INTEGER NOT NULL,
	name TEXT NOT NULL,
	cert_hash TEXT NOT NULL,
	reason TEXT NOT NULL,
	start INTEGER NOT NULL,
	duration INTEGER NOT NULL
);
`

func insertBan(tx *sql.Tx, b *storev1.Ban) error {
	if len(b.Address) != 0 && len(b.Address) != 16 {
		return refuse("a ban address has 16 bytes")
	}
	if b.Mask > 128 {
		return refuse("a ban mask has at most 128 bits")
	}
	if len(b.Address) == 0 && b.CertHash == "" {
		return refuse("a ban needs an address or a certificate")
	}
	addr := b.Address
	if addr == nil {
		addr = []byte{} // a ban by certificate only; NULL is not an address
	}
	_, err := tx.Exec(`INSERT INTO bans (address, mask, name, cert_hash, reason, start, duration) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		addr, b.Mask, b.Name, b.CertHash, b.Reason, b.StartUnixMs, b.Duration)
	return err
}

func setBans(tx *sql.Tx, c *storev1.SetBans) (*storev1.Result, Change, error) {
	if _, err := tx.Exec(`DELETE FROM bans`); err != nil {
		return nil, Change{}, err
	}
	for _, b := range c.Bans {
		if err := insertBan(tx, b); err != nil {
			return nil, Change{}, err
		}
	}
	return &storev1.Result{}, Change{}, nil
}

func addBan(tx *sql.Tx, c *storev1.AddBan) (*storev1.Result, Change, error) {
	if c.Ban == nil {
		return nil, Change{}, refuse("no ban")
	}
	return &storev1.Result{}, Change{}, insertBan(tx, c.Ban)
}

// Bans returns the list in the order it was set.
func (s *Store) Bans() ([]*storev1.Ban, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT address, mask, name, cert_hash, reason, start, duration FROM bans ORDER BY pos`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*storev1.Ban
	for rows.Next() {
		b := &storev1.Ban{}
		if err := rows.Scan(&b.Address, &b.Mask, &b.Name, &b.CertHash, &b.Reason, &b.StartUnixMs, &b.Duration); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// Banned is the first ban that matches a client, by certificate or by address, and is not over at nowMs.
func Banned(bans []*storev1.Ban, certHash string, ip net.IP, nowMs int64) (*storev1.Ban, bool) {
	addr := ip.To16()
	for _, b := range bans {
		if b.Duration > 0 && b.StartUnixMs+int64(b.Duration)*1000 < nowMs {
			continue
		}
		if b.CertHash != "" && b.CertHash == certHash {
			return b, true
		}
		if len(b.Address) == 16 && addr != nil {
			mask := net.CIDRMask(int(b.Mask), 128)
			if net.IP(b.Address).Mask(mask).Equal(addr.Mask(mask)) {
				return b, true
			}
		}
	}
	return nil, false
}
