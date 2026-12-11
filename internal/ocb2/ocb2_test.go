package ocb2

import (
	"bytes"
	"encoding/hex"
	"testing"
	"time"
)

func h(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

var key = "000102030405060708090a0b0c0d0e0f"

// state makes a server state whose encrypt IV is enc and decrypt IV is dec.
func state(t *testing.T, enc, dec string) *State {
	t.Helper()
	s, err := New(h(t, key), h(t, dec), h(t, enc), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The published OCB2 vectors (spec Section 13.1): full tags.
func TestPublishedVectors(t *testing.T) {
	s := state(t, key, key)
	var nonce block
	copy(nonce[:], h(t, key))
	plain := make([]byte, 40)
	for i := range plain {
		plain[i] = byte(i)
	}
	for _, v := range []struct {
		plain       []byte
		cipher, tag string
	}{
		{nil, "", "bf3108130773ad5ec70ec69e7875a7b0"},
		{plain, "f75d6bc8b4dc8d66b836a2b08b32a6369f1cd3c5228d79fd6c267f5f6aa7b231c7dfb9d59951ae9c", "9db0cdf880f73e3e10d4eb3217766688"},
	} {
		out := make([]byte, len(v.plain))
		tag := s.seal(out, v.plain, &nonce)
		if hex.EncodeToString(out) != v.cipher || hex.EncodeToString(tag[:]) != v.tag {
			t.Errorf("%d bytes: %x tag %x", len(v.plain), out, tag)
		}
		back := make([]byte, len(out))
		tag2, ok := s.open(back, out, &nonce)
		if !ok || tag2 != tag || !bytes.Equal(back, v.plain) {
			t.Errorf("%d bytes: open %x %v", len(v.plain), back, ok)
		}
	}
}

// The self-computed packet vectors of Section 13.2.
func TestPacketVectors(t *testing.T) {
	for _, v := range []struct{ name, iv, plain, datagram, decrypted string }{
		{"A ping", "00000000000000000000000000000000", "0108e807", "01f48d99e7c55b83", "0108e807"},
		{"B carry", "ffff0000000000000000000000000000", "8005a014a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3", "0035817191e99e109ff0745c5dcf19967a5661e13462d03cadce37a8", "8005a014a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3"},
		{"C countermeasure", "0f000000000000000000000000000000", "0000000000000000000000000000000001020304", "1091ab5a22a49cce5625652d848da98d2c02a0669e101daf", "0100000000000000000000000000000001020304"},
	} {
		sender := state(t, v.iv, v.iv)
		got := sender.Encrypt(h(t, v.plain))
		if hex.EncodeToString(got) != v.datagram {
			t.Errorf("%s: %x", v.name, got)
		}
		// A receiver whose decrypt IV is the sender's IV before the packet.
		receiver := state(t, v.iv, v.iv)
		plain, ok := receiver.Decrypt(got, time.Now())
		if !ok || hex.EncodeToString(plain) != v.decrypted {
			t.Errorf("%s: decrypted %x %v", v.name, plain, ok)
		}
	}
}

// Vector D: the basic forgery has a valid OCB2 tag, but the decrypt check rejects it.
func TestForgeryRejected(t *testing.T) {
	s := state(t, key, key)
	var nonce block
	copy(nonce[:], h(t, "01000000000000000000000000000000"))
	out := make([]byte, 16)
	if _, ok := s.open(out, h(t, "f7d19270ce7eee793f74060017c1a580"), &nonce); ok {
		t.Error("forgery passed the countermeasure check")
	}
	r := state(t, "00000000000000000000000000000000", "00000000000000000000000000000000")
	if _, ok := r.Decrypt(append(h(t, "01d9e334"), h(t, "f7d19270ce7eee793f74060017c1a580")...), time.Now()); ok {
		t.Error("forged datagram accepted")
	}
}

// The receive window (Section 7.3) and the counters (7.4).
func TestReceiveWindow(t *testing.T) {
	zero := "00000000000000000000000000000000"
	sender, receiver := state(t, zero, zero), state(t, zero, zero)
	now := time.Now()
	var packets [][]byte
	for i := 0; i < 600; i++ {
		packets = append(packets, sender.Encrypt([]byte{1, byte(i), byte(i >> 8)}))
	}
	ok := func(i int) bool {
		p, ok := receiver.Decrypt(packets[i], now)
		if ok && (p[1] != byte(i) || p[2] != byte(i>>8)) {
			t.Fatalf("packet %d decrypted to %x", i, p)
		}
		return ok
	}
	for i := 0; i < 10; i++ {
		if !ok(i) {
			t.Fatalf("in order %d", i)
		}
	}
	if ok(5) {
		t.Error("repeat accepted")
	}
	// Five lost, then two of them arrive late.
	if !ok(15) || !ok(12) || !ok(11) || ok(12) {
		t.Error("lost and late")
	}
	if st := receiver.Stats(); st.Good != 13 || st.Late != 2 || st.Lost != 3 {
		t.Errorf("stats %+v", st)
	}
	// Gaps of up to 128, one across the wrap of nonce byte 0, then late packets from both sides of the wrap.
	if !ok(100) || !ok(200) || !ok(250) || !ok(260) || !ok(255) || !ok(253) || !ok(261) {
		t.Error("across the wrap")
	}
	// 29 positions back is late, 30 is too old (packet i has nonce i+1).
	if !ok(232) || ok(231) {
		t.Error("window edge")
	}
	// A jump of more than 128 cannot be bridged; a resync puts the receiver back.
	if ok(261 + 200) {
		t.Error("jump of 200 accepted")
	}
	if receiver.ShouldRequestResync(now) {
		t.Error("resync asked for although a packet was good just now")
	}
	receiver.SetDecryptNonce(sender.EncryptNonce())
	if p, good := receiver.Decrypt(sender.Encrypt([]byte{9}), now); !good || p[0] != 9 {
		t.Error("after resync")
	}
	if st := receiver.Stats(); st.Resync != 1 {
		t.Errorf("resync count %+v", st)
	}
	if !receiver.ShouldRequestResync(now.Add(6*time.Second)) || receiver.ShouldRequestResync(now.Add(7*time.Second)) {
		t.Error("resync request timing")
	}
	// A failed packet changes nothing: the next in-order one still works.
	bad := sender.Encrypt([]byte{1, 2, 3})
	bad[5] ^= 1
	if _, good := receiver.Decrypt(bad, now); good {
		t.Error("tampered packet accepted")
	}
	if _, good := receiver.Decrypt(sender.Encrypt([]byte{4}), now); !good {
		t.Error("packet after a failed one")
	}
}

func TestDoubleAndLengths(t *testing.T) {
	x := block{0x80}
	double(&x)
	if x != (block{15: 0x87}) {
		t.Errorf("double %x", x)
	}
	s := state(t, key, key)
	r := state(t, key, key)
	for n := 0; n <= 70; n++ {
		p := bytes.Repeat([]byte{0xab}, n)
		got, ok := r.Decrypt(s.Encrypt(p), time.Now())
		if !ok || !bytes.Equal(got, p) {
			t.Fatalf("length %d: %x %v", n, got, ok)
		}
	}
}
