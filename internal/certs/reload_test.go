package certs

import (
	"crypto/tls"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writePair(t *testing.T, name, certFile, keyFile string, at time.Time) tls.Certificate {
	t.Helper()
	c, err := SelfSigned(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := Write(c, certFile, keyFile); err != nil {
		t.Fatal(err)
	}
	os.Chtimes(certFile, at, at)
	os.Chtimes(keyFile, at, at)
	return c
}

func subject(t *testing.T, c *tls.Certificate) string {
	t.Helper()
	leaf := c.Leaf
	if leaf == nil {
		t.Fatal("no leaf")
	}
	return leaf.Subject.CommonName
}

func TestReloader(t *testing.T) {
	dir := t.TempDir()
	cf, kf := filepath.Join(dir, "c.pem"), filepath.Join(dir, "k.pem")
	t0 := time.Now().Add(-time.Hour)
	writePair(t, "first", cf, kf, t0)
	r, err := NewReloader(cf, kf, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if r.Check() {
		t.Error("reloaded without a change")
	}

	// Half a renewal: a new certificate with the old key does not load; the old one stays and is tried again.
	other, _ := SelfSigned("second")
	keep, _ := os.ReadFile(kf)
	Write(other, cf, kf)
	os.WriteFile(kf, keep, 0o600)
	os.Chtimes(cf, t0.Add(time.Minute), t0.Add(time.Minute))
	if r.Check() || subject(t, r.Certificate()) != "first" {
		t.Errorf("half a renewal taken: %s", subject(t, r.Certificate()))
	}

	// The whole renewal: taken.
	writePair(t, "second", cf, kf, t0.Add(2*time.Minute))
	if !r.Check() || subject(t, r.Certificate()) != "second" {
		t.Errorf("renewal not taken: %s", subject(t, r.Certificate()))
	}

	// A new connection sees the new certificate.
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{GetCertificate: r.GetCertificate})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err == nil {
			c.(*tls.Conn).Handshake()
			c.Close()
		}
	}()
	conn, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	if cn := conn.ConnectionState().PeerCertificates[0].Subject.CommonName; cn != "second" {
		t.Errorf("handshake shows %s", cn)
	}
	conn.Close()

	// Files gone: the certificate in use stays.
	os.Remove(cf)
	if r.Check() || subject(t, r.Certificate()) != "second" {
		t.Error("lost the certificate when the files went")
	}
}

// A node without a certificate of its own keeps the self-signed one it made, so clients see the same one after a restart.
func TestKept(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "tls")
	c1, k1, err := Kept(dir)
	if err != nil {
		t.Fatal(err)
	}
	a, err := tls.LoadX509KeyPair(c1, k1)
	if err != nil {
		t.Fatal(err)
	}
	c2, k2, _ := Kept(dir)
	b, _ := tls.LoadX509KeyPair(c2, k2)
	if string(a.Certificate[0]) != string(b.Certificate[0]) {
		t.Error("a second call made another certificate")
	}
	if a.Leaf != nil && a.Leaf.NotAfter.Before(time.Now().Add(19*365*24*time.Hour)) {
		t.Errorf("valid only until %v", a.Leaf.NotAfter)
	}
}
