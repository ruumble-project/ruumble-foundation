package blob

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPutOpenSweep(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("ruumble "), 10000)
	sum := sha256.Sum256(data)
	h, err := s.Put(bytes.NewReader(data), uint64(len(data)), 1<<20)
	if err != nil || h != hex.EncodeToString(sum[:]) {
		t.Fatalf("put: %s %v", h, err)
	}
	// The same file again: the same hash, stored once.
	if h2, err := s.Put(bytes.NewReader(data), uint64(len(data)), 1<<20); err != nil || h2 != h {
		t.Fatalf("again: %s %v", h2, err)
	}
	f, size, err := s.Open(h)
	if err != nil || size != int64(len(data)) {
		t.Fatalf("open: %d %v", size, err)
	}
	got, _ := io.ReadAll(f)
	f.Close()
	if !bytes.Equal(got, data) {
		t.Error("content differs")
	}
	if _, err := s.Put(strings.NewReader("12345"), 5, 4); !errors.Is(err, ErrTooLarge) {
		t.Errorf("over the limit: %v", err)
	}
	if _, err := s.Put(strings.NewReader("123456"), 5, 10); !errors.Is(err, ErrTooLarge) {
		t.Errorf("more than announced: %v", err)
	}
	if _, err := s.Put(strings.NewReader("123"), 5, 10); !errors.Is(err, ErrShort) {
		t.Errorf("fewer than announced: %v", err)
	}
	if entries, _ := os.ReadDir(s.tmpDir()); len(entries) != 0 {
		t.Errorf("left in tmp: %d", len(entries))
	}
	if _, _, err := s.Open("../etc/passwd"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("not a hash: %v", err)
	}
	other, _ := s.Put(strings.NewReader("other"), 5, 10)
	// Fresh files stay; old unreferenced ones go, referenced ones stay.
	if n, _ := s.Sweep(func(string) bool { return false }, time.Now().Add(-time.Hour)); n != 0 {
		t.Errorf("swept %d fresh files", n)
	}
	n, err := s.Sweep(func(x string) bool { return x == h }, time.Now().Add(time.Minute))
	if err != nil || n != 1 || !s.Has(h) || s.Has(other) {
		t.Errorf("sweep: %d %v, kept %v, other %v", n, err, s.Has(h), s.Has(other))
	}
}
