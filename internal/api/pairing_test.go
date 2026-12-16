package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1/foundationv1connect"
	"github.com/ruumble-project/ruumble-foundation/internal/consensus"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

func tokenHash(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

func TestPairingService(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	clock := time.UnixMilli(1_800_000_000_000)
	bob := strings.Repeat("b", 40)
	sessions := &fakeSessions{st: st, people: map[uint32]fakeSession{
		7: {hash: anna.CertHash, name: "anna", write: map[uint32]bool{0: true}},
		8: {hash: bob, name: "bob"},
	}}
	hc := dial(t, Config{Live: &fakeLive{snap: &foundationv1.Snapshot{}}, State: &consensus.Local{Store: st}, Sessions: sessions, Applied: st.Applied, Now: func() time.Time { return clock }})
	c := foundationv1connect.NewPairingServiceClient(hc, "http://foundation")
	ctx := context.Background()
	keys := func() []store.Key {
		k, err := st.Keys()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}

	issue := func(token, cert, name string) (*foundationv1.DeviceKey, error) {
		r, err := c.IssueKey(ctx, connect.NewRequest(&foundationv1.IssueKeyRequest{TokenSha256: tokenHash(token), CertHash: cert, Name: name, Device: "Firefox on Linux"}))
		if err != nil {
			return nil, err
		}
		return r.Msg.Key, nil
	}
	k, err := issue("t-anna", anna.CertHash, "anna")
	if err != nil || k.CreatedUnixMs != clock.UnixMilli() || k.LastUsedUnixMs != clock.UnixMilli() || k.Device != "Firefox on Linux" {
		t.Fatalf("issue: %v %v", k, err)
	}
	if _, err := issue("t-anna", anna.CertHash, "anna"); codeOf(err) != connect.CodeAlreadyExists {
		t.Errorf("issue twice: %v", err)
	}
	if _, err := c.IssueKey(ctx, connect.NewRequest(&foundationv1.IssueKeyRequest{TokenSha256: "abc", CertHash: anna.CertHash})); codeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("bad hash: %v", err)
	}
	if _, err := issue("t-bob", bob, "bob"); err != nil {
		t.Fatal(err)
	}

	// Touch: nothing within the hour, last used after it.
	applied := st.Applied()
	clock = clock.Add(30 * time.Minute)
	if _, err := c.TouchKey(ctx, connect.NewRequest(&foundationv1.TouchKeyRequest{TokenSha256: tokenHash("t-anna")})); err != nil {
		t.Fatal(err)
	}
	if st.Applied() != applied {
		t.Errorf("a touch within the hour went into the log")
	}
	clock = clock.Add(31 * time.Minute)
	r, err := c.TouchKey(ctx, connect.NewRequest(&foundationv1.TouchKeyRequest{TokenSha256: tokenHash("t-anna")}))
	if err != nil || r.Msg.Key.LastUsedUnixMs != clock.UnixMilli() {
		t.Errorf("touch after an hour: %v %v", r, err)
	}
	if _, err := c.TouchKey(ctx, connect.NewRequest(&foundationv1.TouchKeyRequest{TokenSha256: tokenHash("nope")})); codeOf(err) != connect.CodeNotFound {
		t.Errorf("touch unknown: %v", err)
	}

	// Notice: once per address, and not for someone else's keys.
	notice := func(cert, addr string) int {
		r, err := c.NoticeKeys(ctx, connect.NewRequest(&foundationv1.NoticeKeysRequest{CertHash: cert, Address: addr}))
		if err != nil {
			t.Fatal(err)
		}
		return len(r.Msg.Keys)
	}
	if n := notice(anna.CertHash, "10.0.0.1"); n != 1 {
		t.Errorf("first notice: %d", n)
	}
	if n := notice(anna.CertHash, "10.0.0.1"); n != 0 {
		t.Errorf("same address again: %d", n)
	}
	if n := notice(anna.CertHash, "10.0.0.2"); n != 1 {
		t.Errorf("another address: %d", n)
	}
	clock = clock.Add(31 * 24 * time.Hour)
	if n := notice(bob, "10.0.0.9"); n != 0 {
		t.Errorf("after 30 days: %d", n)
	}

	// Revoke: own key by id, someone else's only with Write on the root.
	bobID := tokenHash("t-bob")[:16]
	annaID := tokenHash("t-anna")[:16]
	revoke := func(a *foundationv1.Actor, id string) error {
		_, err := c.RevokeKey(ctx, connect.NewRequest(&foundationv1.RevokeKeyRequest{Actor: a, Key: &foundationv1.RevokeKeyRequest_Id{Id: id}}))
		return err
	}
	if err := revoke(&foundationv1.Actor{CertHash: bob, Session: 8}, annaID); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("bob revokes anna's key: %v", err)
	}
	if err := revoke(&foundationv1.Actor{CertHash: anna.CertHash}, bobID); codeOf(err) != connect.CodePermissionDenied {
		t.Errorf("anna not connected revokes bob's key: %v", err)
	}
	if err := revoke(&foundationv1.Actor{CertHash: anna.CertHash, Session: 7}, bobID); err != nil {
		t.Errorf("admin revokes bob's key: %v", err)
	}
	if err := revoke(&foundationv1.Actor{CertHash: anna.CertHash, Session: 7}, bobID); codeOf(err) != connect.CodeNotFound {
		t.Errorf("revoke twice: %v", err)
	}
	if _, err := c.RevokeKey(ctx, connect.NewRequest(&foundationv1.RevokeKeyRequest{Key: &foundationv1.RevokeKeyRequest_TokenSha256{TokenSha256: tokenHash("t-anna")}})); err != nil {
		t.Errorf("logout: %v", err)
	}
	if len(keys()) != 0 {
		t.Errorf("keys left: %v", keys())
	}

	// Import: once, keys from before ADR-0017 never noticed.
	imp := &foundationv1.ImportKeysRequest{Keys: []*foundationv1.ImportedKey{
		{Key: &foundationv1.DeviceKey{TokenSha256: tokenHash("old"), CertHash: bob, Name: "bob", CreatedUnixMs: clock.UnixMilli()}, NeverNotice: true},
		{Key: &foundationv1.DeviceKey{TokenSha256: tokenHash("new"), CertHash: bob, Name: "bob", CreatedUnixMs: clock.UnixMilli(), Device: "Chrome on Android", LastUsedUnixMs: clock.UnixMilli()}, Noticed: []string{"10.0.0.9"}},
		{Key: &foundationv1.DeviceKey{TokenSha256: "broken", CertHash: bob}},
	}}
	ir, err := c.ImportKeys(ctx, connect.NewRequest(imp))
	if err != nil || ir.Msg.Imported != 2 {
		t.Fatalf("import: %v %v", ir, err)
	}
	if n := notice(bob, "10.0.0.9"); n != 0 {
		t.Errorf("noticed before the import: %d", n)
	}
	if n := notice(bob, "10.0.0.10"); n != 1 {
		t.Errorf("only the newer key is told: %d", n)
	}
	if _, err := c.ImportKeys(ctx, connect.NewRequest(imp)); codeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("import twice: %v", err)
	}
}
