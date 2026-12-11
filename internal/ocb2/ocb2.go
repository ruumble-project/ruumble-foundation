// Package ocb2 is the encryption of Mumble's UDP channel (spec/rules/mumble-udp.md in the site office, Sections 6
// and 7): OCB2 with AES-128, a 4-byte packet header carrying one byte of the nonce and three bytes of the tag, a
// receive window for late and lost packets, replay protection, and the countermeasure against the 2019 attacks.
//
// A State is one side of one connection; the server uses the client nonce to decrypt and the server nonce to
// encrypt. It is safe for concurrent use.
package ocb2

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/subtle"
	"errors"
	"sync"
	"time"
)

const (
	// KeySize and NonceSize are the lengths in CryptSetup (Section 5.1).
	KeySize   = 16
	NonceSize = 16
	// Overhead is what encryption adds: nonce byte and three tag bytes (Section 7.1).
	Overhead = 4
)

type block = [16]byte

// Stats are the counters of packets received (Section 7.4).
type Stats struct {
	Good, Late, Lost, Resync uint32
}

// State is the crypt state of one connection.
type State struct {
	aes cipher.Block

	mu    sync.Mutex
	enc   block
	dec   block
	stats Stats
	// history holds nonce byte 1 of the last packet accepted with each nonce byte 0; seen marks entries in use, so
	// an empty table rejects nothing (Section 7.5, [own]).
	history [256]byte
	seen    [256]bool
	// lastGood and lastRequest: the last packet decrypted, the last resync asked for (Section 7.6).
	lastGood, lastRequest time.Time
}

// New makes the server's state for a connection: key, the nonce the client encrypts with (decrypt) and the nonce
// the server encrypts with.
func New(key, clientNonce, serverNonce []byte, now time.Time) (*State, error) {
	if len(key) != KeySize || len(clientNonce) != NonceSize || len(serverNonce) != NonceSize {
		return nil, errors.New("ocb2: key and nonces have 16 bytes")
	}
	c, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	s := &State{aes: c, lastGood: now, lastRequest: now}
	copy(s.dec[:], clientNonce)
	copy(s.enc[:], serverNonce)
	return s, nil
}

// EncryptNonce is the current encrypt IV, which a client asking for a resync gets as server_nonce (Section 5.3).
func (s *State) EncryptNonce() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte{}, s.enc[:]...)
}

// SetDecryptNonce takes the client's current encrypt IV (client_nonce in CryptSetup) and counts a resync; a nonce
// of the wrong length only counts (Section 5.3).
func (s *State) SetDecryptNonce(n []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats.Resync++
	if len(n) == NonceSize {
		copy(s.dec[:], n)
	}
}

// Stats are the counters of packets received from the peer.
func (s *State) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// ShouldRequestResync says, after a packet failed to decrypt, whether to ask the peer for a resync: more than 5
// seconds since the last good packet and since the last request. A true answer counts as a request (Section 7.6).
func (s *State) ShouldRequestResync(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Sub(s.lastGood) > 5*time.Second && now.Sub(s.lastRequest) > 5*time.Second {
		s.lastRequest = now
		return true
	}
	return false
}

// Encrypt advances the encrypt IV and returns the datagram for plain (Sections 7.1, 7.2).
func (s *State) Encrypt(plain []byte) []byte {
	s.mu.Lock()
	for i := range s.enc {
		s.enc[i]++
		if s.enc[i] != 0 {
			break
		}
	}
	nonce := s.enc
	s.mu.Unlock()
	out := make([]byte, Overhead+len(plain))
	tag := s.seal(out[Overhead:], plain, &nonce)
	out[0] = nonce[0]
	copy(out[1:4], tag[:3])
	return out
}

// Decrypt checks and decrypts a datagram, moving the receive window. A packet that fails leaves the state as it
// was (Section 7.3).
func (s *State) Decrypt(packet []byte, now time.Time) ([]byte, bool) {
	if len(packet) < Overhead {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	iv := s.dec
	b := packet[0]
	nonce := iv
	keep := true
	var late, lost int
	if b == iv[0]+1 {
		nonce[0] = b
		if b == 0 {
			inc(nonce[1:])
		}
	} else {
		diff := int(b) - int(iv[0])
		if diff > 128 {
			diff -= 256
		} else if diff < -128 {
			diff += 256
		}
		switch {
		case b < iv[0] && diff > -30 && diff < 0:
			nonce[0], keep, late = b, false, 1
		case b > iv[0] && diff > -30 && diff < 0:
			nonce[0], keep, late = b, false, 1
			dec(nonce[1:])
		case b > iv[0] && diff > 0:
			nonce[0], lost = b, int(b)-int(iv[0])-1
		case b < iv[0] && diff > 0:
			nonce[0], lost = b, 256-int(iv[0])+int(b)-1
			inc(nonce[1:])
		default:
			return nil, false
		}
		if s.seen[nonce[0]] && s.history[nonce[0]] == nonce[1] {
			return nil, false
		}
	}
	plain := make([]byte, len(packet)-Overhead)
	tag, ok := s.open(plain, packet[Overhead:], &nonce)
	if !ok || subtle.ConstantTimeCompare(tag[:3], packet[1:4]) != 1 {
		return nil, false
	}
	s.history[nonce[0]], s.seen[nonce[0]] = nonce[1], true
	if keep {
		s.dec = nonce
	}
	s.stats.Good++
	if late > 0 {
		s.stats.Late++
		if s.stats.Lost > 1 {
			s.stats.Lost--
		}
	}
	s.stats.Lost += uint32(lost)
	s.lastGood = now
	return plain, true
}

// inc and dec count a little-endian number up or down by one.
func inc(b []byte) {
	for i := range b {
		b[i]++
		if b[i] != 0 {
			return
		}
	}
}

func dec(b []byte) {
	for i := range b {
		b[i]--
		if b[i] != 0xff {
			return
		}
	}
}

// double multiplies by x in GF(2^128), byte 0 most significant (Section 6.1).
func double(x *block) {
	carry := x[0] >> 7
	for i := 0; i < 15; i++ {
		x[i] = x[i]<<1 | x[i+1]>>7
	}
	x[15] = x[15]<<1 ^ 0x87*carry
}

func xor(dst, a, b *block) {
	for i := range dst {
		dst[i] = a[i] ^ b[i]
	}
}

func lenblock(r int) block {
	var b block
	b[15] = byte(8 * r)
	return b
}

// seal encrypts plain into dst (same length) with nonce and returns the full tag (Sections 6.3, 6.5).
func (s *State) seal(dst, plain []byte, nonce *block) block {
	var delta, checksum, tmp, p block
	s.aes.Encrypt(delta[:], nonce[:])
	n := len(plain)
	full := 0
	if n > 16 {
		full = (n+15)/16 - 1
	}
	for i := 0; i < full; i++ {
		copy(p[:], plain[16*i:])
		if i == full-1 {
			zero := true
			for _, c := range p[:15] {
				if c != 0 {
					zero = false
					break
				}
			}
			if zero {
				p[0] ^= 1
			}
		}
		double(&delta)
		xor(&tmp, &p, &delta)
		s.aes.Encrypt(tmp[:], tmp[:])
		xor(&tmp, &tmp, &delta)
		copy(dst[16*i:], tmp[:])
		xor(&checksum, &checksum, &p)
	}
	r := n - 16*full
	double(&delta)
	pad := lenblock(r)
	xor(&pad, &pad, &delta)
	s.aes.Encrypt(pad[:], pad[:])
	x := pad
	copy(x[:r], plain[16*full:])
	for i := 0; i < r; i++ {
		dst[16*full+i] = plain[16*full+i] ^ pad[i]
	}
	xor(&checksum, &checksum, &x)
	t := delta
	double(&t)
	xor(&delta, &t, &delta)
	var tag block
	xor(&tag, &checksum, &delta)
	s.aes.Encrypt(tag[:], tag[:])
	return tag
}

// open decrypts cipherText into dst and returns the full tag; false when the countermeasure check rejects the
// packet (Sections 6.4, 6.5).
func (s *State) open(dst, cipherText []byte, nonce *block) (block, bool) {
	var delta, checksum, tmp block
	s.aes.Encrypt(delta[:], nonce[:])
	n := len(cipherText)
	full := 0
	if n > 16 {
		full = (n+15)/16 - 1
	}
	for i := 0; i < full; i++ {
		copy(tmp[:], cipherText[16*i:])
		double(&delta)
		xor(&tmp, &tmp, &delta)
		s.aes.Decrypt(tmp[:], tmp[:])
		xor(&tmp, &tmp, &delta)
		copy(dst[16*i:], tmp[:])
		xor(&checksum, &checksum, &tmp)
	}
	r := n - 16*full
	double(&delta)
	pad := lenblock(r)
	xor(&pad, &pad, &delta)
	s.aes.Encrypt(pad[:], pad[:])
	x := pad
	for i := 0; i < r; i++ {
		x[i] = cipherText[16*full+i] ^ pad[i]
		dst[16*full+i] = x[i]
	}
	xor(&checksum, &checksum, &x)
	if subtle.ConstantTimeCompare(x[:15], delta[:15]) == 1 {
		return block{}, false
	}
	t := delta
	double(&t)
	xor(&delta, &t, &delta)
	var tag block
	xor(&tag, &checksum, &delta)
	s.aes.Encrypt(tag[:], tag[:])
	return tag, true
}
