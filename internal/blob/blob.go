// Package blob keeps files by their SHA-256 under the node's data directory (ADR-0029, ADR-0038): outside Raft, the
// same file once however often it is posted. A file goes in through a temporary file while it is hashed and is renamed
// into place only once complete, so an upload cut off leaves nothing behind.
package blob

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

// ErrTooLarge: more bytes than allowed or announced.
var ErrTooLarge = errors.New("blob: larger than allowed")

// ErrShort: fewer bytes than announced.
var ErrShort = errors.New("blob: fewer bytes than announced")

var hashRE = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ValidHash says whether h is a SHA-256 in lower-case hex.
func ValidHash(h string) bool { return hashRE.MatchString(h) }

// Store is one node's files.
type Store struct {
	dir string
}

// Open opens the files in dir, creating it, and drops uploads cut off by a restart.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	s := &Store{dir: dir}
	os.RemoveAll(s.tmpDir())
	return s, nil
}

func (s *Store) tmpDir() string { return filepath.Join(s.dir, "tmp") }

// Path is where the file with hash h lies; "" for a hash that is not one.
func (s *Store) Path(h string) string {
	if !ValidHash(h) {
		return ""
	}
	return filepath.Join(s.dir, h[:2], h)
}

// Put reads exactly size bytes from r (at most max) and keeps them. It returns the hash.
func (s *Store) Put(r io.Reader, size, max uint64) (string, error) {
	if size > max {
		return "", ErrTooLarge
	}
	if err := os.MkdirAll(s.tmpDir(), 0o700); err != nil {
		return "", err
	}
	name := make([]byte, 16)
	rand.Read(name)
	tmp := filepath.Join(s.tmpDir(), hex.EncodeToString(name))
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp)
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(r, int64(size)+1))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	switch {
	case err != nil:
		return "", err
	case uint64(n) > size:
		return "", ErrTooLarge
	case uint64(n) < size:
		return "", ErrShort
	}
	hash := hex.EncodeToString(h.Sum(nil))
	dest := s.Path(hash)
	if _, err := os.Stat(dest); err == nil {
		// Known already; touch it, so a fresh upload of an old file is not dropped as unreferenced right away.
		now := time.Now()
		os.Chtimes(dest, now, now)
		return hash, nil
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return "", err
	}
	return hash, os.Rename(tmp, dest)
}

// Open returns the file with hash h and its size; fs.ErrNotExist when the node does not hold it.
func (s *Store) Open(h string) (*os.File, int64, error) {
	p := s.Path(h)
	if p == "" {
		return nil, 0, fs.ErrNotExist
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, 0, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	return f, st.Size(), nil
}

// Has says whether the node holds the file.
func (s *Store) Has(h string) bool {
	p := s.Path(h)
	if p == "" {
		return false
	}
	_, err := os.Stat(p)
	return err == nil
}

// Sweep removes files nothing refers to that were stored (or uploaded again) before olderThan; it returns how many.
func (s *Store) Sweep(referenced func(hash string) bool, olderThan time.Time) (int, error) {
	removed := 0
	err := filepath.WalkDir(s.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p == s.tmpDir() {
				return filepath.SkipDir
			}
			return nil
		}
		h := d.Name()
		if !ValidHash(h) || referenced(h) {
			return nil
		}
		info, err := d.Info()
		if err != nil || !info.ModTime().Before(olderThan) {
			return nil
		}
		if err := os.Remove(p); err != nil {
			return fmt.Errorf("removing %s: %w", h, err)
		}
		removed++
		return nil
	})
	return removed, err
}
