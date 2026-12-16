package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"

	"google.golang.org/protobuf/proto"

	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
)

// Seeding a fresh cluster from the store of a node that ran on its own (ADR-0039).

// MaxSeed is the largest store file a seed carries.
const MaxSeed = 16 << 20

// emptyLocked says whether the store holds nothing a building is made of: the root channel only, no users, bans,
// keys or posts. Housekeeping on an empty store changes nothing, so it may have run before the seed. Called with
// s.mu held.
func (s *Store) emptyLocked() bool {
	var n int
	err := s.db.QueryRow(`SELECT (SELECT count(*) FROM channels) - 1 + (SELECT count(*) FROM users) + (SELECT count(*) FROM bans)
		+ (SELECT count(*) FROM device_keys) + (SELECT count(*) FROM board_posts) + (SELECT count(*) FROM equipment)
		+ (SELECT count(*) FROM statuses)`).Scan(&n)
	return err == nil && n == 0
}

// CheckSeed says whether b is a store file a seed can carry: not too large, SQLite, with the store's meta table.
func CheckSeed(b []byte, dir string) error {
	if len(b) == 0 || len(b) > MaxSeed {
		return fmt.Errorf("a seed is a store file of 1 byte to %d MB", MaxSeed>>20)
	}
	f, err := os.CreateTemp(dir, ".seed-check-*.db")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	_, err = f.Write(b)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return checkSeedFile(name)
}

func checkSeedFile(name string) error {
	db, err := sql.Open("sqlite", "file:"+name+"?mode=ro")
	if err != nil {
		return err
	}
	defer db.Close()
	var applied uint64
	if err := db.QueryRow(`SELECT value FROM meta WHERE key = 'applied_index'`).Scan(&applied); err != nil {
		return fmt.Errorf("not a store: %w", err)
	}
	var channels int
	if err := db.QueryRow(`SELECT count(*) FROM channels WHERE id = 0`).Scan(&channels); err != nil || channels != 1 {
		return errors.New("not a store: no root channel")
	}
	return nil
}

// seed replaces an empty store with the file b at index. done is false when the store is not empty or b is not a
// store, so the caller records a refusal like for any other command. Called with s.mu held; unlocks when done.
func (s *Store) seed(index uint64, cmd *storev1.Command, b []byte) (done bool, res *storev1.Result, err error) {
	if !s.emptyLocked() || len(b) == 0 || len(b) > MaxSeed {
		return false, nil, nil
	}
	tmp := s.path + ".seed"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		s.mu.Unlock()
		return true, nil, err
	}
	if checkSeedFile(tmp) != nil {
		os.Remove(tmp)
		return false, nil, nil
	}
	// The file continues from this entry on every node; the command is remembered like any other.
	res = &storev1.Result{}
	db, err := sql.Open("sqlite", "file:"+tmp)
	if err == nil {
		rb, _ := proto.Marshal(res)
		if _, err = db.Exec(`UPDATE meta SET value = ? WHERE key = 'applied_index'`, index); err == nil && len(cmd.Id) > 0 {
			_, err = db.Exec(`INSERT OR REPLACE INTO commands (id, idx, result) VALUES (?, ?, ?)`, cmd.Id, index, rb)
		}
		if cerr := db.Close(); err == nil {
			err = cerr
		}
	}
	if err != nil {
		os.Remove(tmp)
		s.mu.Unlock()
		return true, nil, err
	}
	s.db.Close()
	for _, suffix := range []string{"-wal", "-shm"} {
		os.Remove(s.path + suffix)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		s.mu.Unlock()
		return true, nil, err
	}
	if err := s.open(); err != nil {
		s.mu.Unlock()
		return true, nil, err
	}
	s.applied = index
	watch := s.watch
	s.mu.Unlock()
	if watch != nil {
		watch(Change{Reset: true})
	}
	s.mu.Lock()
	s.release()
	s.mu.Unlock()
	return true, res, nil
}
