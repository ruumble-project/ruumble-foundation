package api

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
	"github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1/foundationv1connect"
	storev1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/store/v1"
	"github.com/ruumble-project/ruumble-foundation/internal/consensus"
	"github.com/ruumble-project/ruumble-foundation/internal/store"
)

func statusClient(t *testing.T, live *fakeLive, now func() time.Time) foundationv1connect.StatusServiceClient {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	hc := dial(t, Config{Live: live, State: &consensus.Local{Store: st}, Applied: st.Applied, Now: now})
	return foundationv1connect.NewStatusServiceClient(hc, "http://foundation")
}

var anna = &foundationv1.Actor{CertHash: strings.Repeat("a", 40)}

func TestStatusSetGetClear(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	c := statusClient(t, &fakeLive{snap: &foundationv1.Snapshot{}}, clock)
	ctx := context.Background()

	got, err := c.GetStatus(ctx, connect.NewRequest(&foundationv1.GetStatusRequest{Actor: anna}))
	if err != nil || got.Msg.View.Current != nil || len(got.Msg.View.Recent) != 0 {
		t.Fatalf("nothing set yet: %v %v", got, err)
	}
	set, err := c.SetStatus(ctx, connect.NewRequest(&foundationv1.SetStatusRequest{Actor: anna, Text: "  In a\n meeting\t\u0007until 2 ", Minutes: proto.Uint32(60)}))
	if err != nil {
		t.Fatal(err)
	}
	cur := set.Msg.View.Current
	if cur.GetText() != "In a meeting until 2" || cur.UntilUnixMs == nil || set.Msg.Position.AppliedIndex != 1 {
		t.Errorf("after set %v", set.Msg)
	}
	if d := time.UnixMilli(cur.GetUntilUnixMs()).Sub(now); d < 59*time.Minute || d > 61*time.Minute {
		t.Errorf("expires in %v", d)
	}
	for _, text := range []string{"Focus", "Lunch", "Call", "Review", "Travel", "Call"} {
		if _, err := c.SetStatus(ctx, connect.NewRequest(&foundationv1.SetStatusRequest{Actor: anna, Text: text})); err != nil {
			t.Fatal(err)
		}
	}
	got, _ = c.GetStatus(ctx, connect.NewRequest(&foundationv1.GetStatusRequest{Actor: anna}))
	if got.Msg.View.Current.GetText() != "Call" || got.Msg.View.Current.UntilUnixMs != nil || !slices.Equal(got.Msg.View.Recent, []string{"Call", "Travel", "Review", "Lunch", "Focus"}) {
		t.Errorf("recent texts %v", got.Msg.View)
	}
	cleared, err := c.ClearStatus(ctx, connect.NewRequest(&foundationv1.ClearStatusRequest{Actor: anna}))
	if err != nil || cleared.Msg.View.Current != nil || len(cleared.Msg.View.Recent) != 5 {
		t.Errorf("after clear %v %v", cleared, err)
	}
	// An expired status reads as none.
	c.SetStatus(ctx, connect.NewRequest(&foundationv1.SetStatusRequest{Actor: anna, Text: "Short", Minutes: proto.Uint32(1)}))
	now = now.Add(2 * time.Minute)
	got, _ = c.GetStatus(ctx, connect.NewRequest(&foundationv1.GetStatusRequest{Actor: anna}))
	if got.Msg.View.Current != nil || got.Msg.View.Recent[0] != "Short" {
		t.Errorf("expired %v", got.Msg.View)
	}
}

func TestStatusRefused(t *testing.T) {
	live := &fakeLive{snap: &foundationv1.Snapshot{}}
	c := statusClient(t, live, nil)
	ctx := context.Background()
	code := func(err error) connect.Code {
		var ce *connect.Error
		if errors.As(err, &ce) {
			return ce.Code()
		}
		return connect.CodeUnknown
	}
	for name, req := range map[string]*foundationv1.SetStatusRequest{
		"no actor":     {Text: "Lunch"},
		"bad hash":     {Actor: &foundationv1.Actor{CertHash: "abc"}, Text: "Lunch"},
		"empty text":   {Actor: anna, Text: " \n\t "},
		"zero minutes": {Actor: anna, Text: "Lunch", Minutes: proto.Uint32(0)},
		"over a week":  {Actor: anna, Text: "Lunch", Minutes: proto.Uint32(store.StatusMaxMinutes + 1)},
	} {
		if _, err := c.SetStatus(ctx, connect.NewRequest(req)); code(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A long text is cut, not refused.
	set, err := c.SetStatus(ctx, connect.NewRequest(&foundationv1.SetStatusRequest{Actor: anna, Text: strings.Repeat("ä", 100)}))
	if err != nil || set.Msg.View.Current.GetText() != strings.Repeat("ä", store.StatusTextChars) {
		t.Errorf("long text %v %v", set, err)
	}
	live.mu.Lock()
	live.minority = true
	live.mu.Unlock()
	if _, err := c.ClearStatus(ctx, connect.NewRequest(&foundationv1.ClearStatusRequest{Actor: anna})); code(err) != connect.CodeUnavailable {
		t.Errorf("in the minority: %v", err)
	}
	if got, err := c.GetStatus(ctx, connect.NewRequest(&foundationv1.GetStatusRequest{Actor: anna})); err != nil || !got.Msg.Position.Minority || got.Msg.View.Current == nil {
		t.Errorf("reads go on in the minority: %v %v", got, err)
	}
}

// GetTexture serves a registered user's avatar from the store (ADR-0041).
func TestGetTexture(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	local := &consensus.Local{Store: st}
	ctx := context.Background()
	res, _ := local.Propose(ctx, &storev1.Command{Command: &storev1.Command_RegisterUser{RegisterUser: &storev1.RegisterUser{CertHash: anna.CertHash, Name: "anna", Texture: []byte("png bytes")}}})
	hc := dial(t, Config{Live: &fakeLive{snap: &foundationv1.Snapshot{}}, State: local})
	c := foundationv1connect.NewLiveServiceClient(hc, "http://foundation")
	r, err := c.GetTexture(ctx, connect.NewRequest(&foundationv1.GetTextureRequest{UserId: res.UserId}))
	if err != nil || string(r.Msg.Texture) != "png bytes" {
		t.Fatalf("texture %q %v", r.Msg.GetTexture(), err)
	}
	if r, err := c.GetTexture(ctx, connect.NewRequest(&foundationv1.GetTextureRequest{UserId: 99})); err != nil || len(r.Msg.Texture) != 0 {
		t.Errorf("unknown user: %v %v", r, err)
	}
}
