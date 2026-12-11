package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// Statuses (ADR-0018 in the server, ADR-0038): a short free text per certificate hash, with an expiry or none, and
// the last texts used. An expired status stays in the table until it is cleared, set anew or pruned; readers compare
// its expiry with their clock.

// The limits of a status, the same as the server's STATUS_LIMITS.
const (
	StatusTextChars  = 80
	StatusMaxMinutes = 7 * 24 * 60
	StatusRecent     = 5
	// StatusKeepDays: an entry without a status is forgotten this long after it last changed.
	StatusKeepDays = 90
)

const statusesSchema = `
CREATE TABLE IF NOT EXISTS statuses (
	cert_hash TEXT PRIMARY KEY,
	text TEXT NOT NULL DEFAULT '',
	until_ms INTEGER NOT NULL DEFAULT 0,
	recent TEXT NOT NULL DEFAULT '[]',
	updated_ms INTEGER NOT NULL
);
`

// Status is a person's status. Text empty: none.
type Status struct {
	Text string
	// UntilMs is when it expires, in milliseconds since the epoch; 0: never.
	UntilMs int64
}

// LiveAt says whether the status is set and has not expired at nowMs.
func (s Status) LiveAt(nowMs int64) bool {
	return s.Text != "" && (s.UntilMs == 0 || s.UntilMs > nowMs)
}

// StatusEntry is what is kept for one person.
type StatusEntry struct {
	Current Status
	// Newest first.
	Recent []string
}

// NormalizeStatus makes a status one line with single spaces and cuts it to StatusTextChars characters, as the
// server's normalizeStatus does: control characters and white space become one space, the ends are trimmed.
func NormalizeStatus(text string) string {
	var b strings.Builder
	space := false
	for _, r := range text {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == 0xfeff {
			space = true
			continue
		}
		if space && b.Len() > 0 {
			b.WriteByte(' ')
		}
		space = false
		b.WriteRune(r)
	}
	out := b.String()
	if utf8.RuneCountInString(out) > StatusTextChars {
		out = strings.TrimRightFunc(string([]rune(out)[:StatusTextChars]), unicode.IsSpace)
	}
	return out
}

func readStatus(q interface {
	QueryRow(string, ...any) *sql.Row
}, certHash string) (StatusEntry, int64, error) {
	var e StatusEntry
	var recent string
	var updated int64
	err := q.QueryRow(`SELECT text, until_ms, recent, updated_ms FROM statuses WHERE cert_hash = ?`, certHash).
		Scan(&e.Current.Text, &e.Current.UntilMs, &recent, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return StatusEntry{}, 0, nil
	}
	if err != nil {
		return StatusEntry{}, 0, err
	}
	if err := json.Unmarshal([]byte(recent), &e.Recent); err != nil {
		return StatusEntry{}, 0, err
	}
	return e, updated, nil
}

func writeStatus(tx *sql.Tx, certHash string, e StatusEntry, updatedMs int64) error {
	if e.Recent == nil {
		e.Recent = []string{}
	}
	recent, _ := json.Marshal(e.Recent)
	_, err := tx.Exec(`INSERT INTO statuses (cert_hash, text, until_ms, recent, updated_ms) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (cert_hash) DO UPDATE SET text = excluded.text, until_ms = excluded.until_ms, recent = excluded.recent, updated_ms = excluded.updated_ms`,
		certHash, e.Current.Text, e.Current.UntilMs, string(recent), updatedMs)
	return err
}

func setStatus(tx *sql.Tx, cmd *storev1.Command, c *storev1.SetStatus) (*storev1.Result, Change, error) {
	hash := cmd.GetActor().GetCertHash()
	if hash == "" {
		return nil, Change{}, refuse("a status belongs to a certificate")
	}
	n := utf8.RuneCountInString(c.Text)
	if n == 0 || n > StatusTextChars || strings.ContainsAny(c.Text, "\r\n\t") {
		return nil, Change{}, refuse("a status is one line of 1 to %d characters", StatusTextChars)
	}
	if c.Minutes != nil && (c.GetMinutes() < 1 || c.GetMinutes() > StatusMaxMinutes) {
		return nil, Change{}, refuse("a status expires after 1 to %d minutes, or never", StatusMaxMinutes)
	}
	e, _, err := readStatus(tx, hash)
	if err != nil {
		return nil, Change{}, err
	}
	e.Current = Status{Text: c.Text}
	if c.Minutes != nil {
		e.Current.UntilMs = cmd.ProposedAtUnixMs + int64(c.GetMinutes())*60_000
	}
	recent := []string{c.Text}
	for _, r := range e.Recent {
		if r != c.Text && len(recent) < StatusRecent {
			recent = append(recent, r)
		}
	}
	e.Recent = recent
	if err := writeStatus(tx, hash, e, cmd.ProposedAtUnixMs); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{Statuses: true}, nil
}

func clearStatus(tx *sql.Tx, cmd *storev1.Command) (*storev1.Result, Change, error) {
	hash := cmd.GetActor().GetCertHash()
	e, _, err := readStatus(tx, hash)
	if err != nil || e.Current.Text == "" {
		return &storev1.Result{}, Change{}, err
	}
	e.Current = Status{}
	if err := writeStatus(tx, hash, e, cmd.ProposedAtUnixMs); err != nil {
		return nil, Change{}, err
	}
	return &storev1.Result{}, Change{Statuses: true}, nil
}

func pruneStatuses(tx *sql.Tx, cmd *storev1.Command) (*storev1.Result, Change, error) {
	now := cmd.ProposedAtUnixMs
	res, err := tx.Exec(`DELETE FROM statuses WHERE (text = '' OR (until_ms != 0 AND until_ms <= ?)) AND updated_ms < ?`,
		now, now-StatusKeepDays*24*60*60_000)
	if err != nil {
		return nil, Change{}, err
	}
	n, _ := res.RowsAffected()
	return &storev1.Result{Removed: uint32(n)}, Change{}, nil
}

// StatusOf is a person's entry; the zero entry when there is none.
func (s *Store) StatusOf(certHash string) (StatusEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, _, err := readStatus(s.db, certHash)
	return e, err
}

// Statuses are the statuses set, by certificate hash, expired ones included.
func (s *Store) Statuses() (map[string]Status, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT cert_hash, text, until_ms FROM statuses WHERE text != ''`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]Status{}
	for rows.Next() {
		var hash string
		var st Status
		if err := rows.Scan(&hash, &st.Text, &st.UntilMs); err != nil {
			return nil, err
		}
		out[hash] = st
	}
	return out, rows.Err()
}
