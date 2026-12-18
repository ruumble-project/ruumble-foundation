package certs

import (
	"context"
	"crypto/tls"
	"log/slog"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

// Reloader serves the certificate from certFile and keyFile and takes a renewed one without a restart: it looks at the
// files every interval and loads them again when either changed and both make a valid pair (site office ADR-0039,
// Let's Encrypt renews every 60 to 90 days). Connections keep the certificate they started with; new ones get the
// newest. A pair that does not load is logged and the old certificate stays.
type Reloader struct {
	certFile, keyFile string
	log               *slog.Logger
	cur               atomic.Pointer[tls.Certificate]
	stamp             string
}

// NewReloader loads the pair once; it fails like Load when it cannot.
func NewReloader(certFile, keyFile string, log *slog.Logger) (*Reloader, error) {
	if log == nil {
		log = slog.Default()
	}
	r := &Reloader{certFile: certFile, keyFile: keyFile, log: log}
	cert, err := Load(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	r.cur.Store(&cert)
	r.stamp = r.files()
	return r, nil
}

// files is what tells a change: size and modification time of both files.
func (r *Reloader) files() string {
	s := ""
	for _, f := range []string{r.certFile, r.keyFile} {
		if st, err := os.Stat(f); err == nil {
			s += st.ModTime().String() + "/" + strconv.FormatInt(st.Size(), 10) + ";"
		} else {
			s += "missing;"
		}
	}
	return s
}

// Certificate is the newest certificate that loaded.
func (r *Reloader) Certificate() *tls.Certificate { return r.cur.Load() }

// GetCertificate is for tls.Config.
func (r *Reloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.cur.Load(), nil
}

// Check loads the pair again if the files changed since the last look; it reports whether a new certificate is in use.
func (r *Reloader) Check() bool {
	if r.certFile == "" && r.keyFile == "" {
		return false
	}
	stamp := r.files()
	if stamp == r.stamp {
		return false
	}
	cert, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		// A renewal may be half written (the certificate before the key): try again at the next look.
		r.log.Warn("certificate changed but does not load; keeping the old one", "err", err)
		return false
	}
	r.stamp = stamp
	r.cur.Store(&cert)
	if cert.Leaf != nil {
		r.log.Info("certificate reloaded", "subject", cert.Leaf.Subject.String(), "until", cert.Leaf.NotAfter)
	} else {
		r.log.Info("certificate reloaded")
	}
	return true
}

// Watch calls Check every interval until ctx ends.
func (r *Reloader) Watch(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.Check()
		}
	}
}
