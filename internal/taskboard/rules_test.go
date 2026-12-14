package taskboard

import (
	"encoding/json"
	"os"
	"slices"
	"testing"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
)

// The cases of spec/rules/taskboard.json (copied by the site office's tools/sync-spec.sh).
type ruleCase struct {
	Name    string `json:"name"`
	Request struct {
		State      string   `json:"state"`
		Asker      string   `json:"asker"`
		Helper     *string  `json:"helper"`
		Plus       []string `json:"plus"`
		SelfSolved bool     `json:"selfSolved"`
	} `json:"request"`
	Action  string `json:"action"`
	Actor   string `json:"actor"`
	Refusal string `json:"refusal"`
	Result  *struct {
		State        string   `json:"state"`
		Helper       *string  `json:"helper"`
		Plus         []string `json:"plus"`
		SelfSolved   bool     `json:"selfSolved"`
		DoneAtNow    bool     `json:"doneAtNow"`
		ChangedAtNow bool     `json:"changedAtNow"`
		Event        *string  `json:"event"`
	} `json:"result"`
}

var states = map[string]foundationv1.TaskState{"open": 1, "helping": 2, "done": 3}
var actions = map[string]foundationv1.TaskAction{"plus": 1, "unplus": 2, "take": 3, "back": 4, "done": 5, "solved": 6, "reopen": 7}
var events = map[string]foundationv1.TaskEventKind{"plus": 2, "taken": 3, "back": 4, "done": 5, "solved": 6, "reopened": 7}

// A person of the cases: the role is the certificate hash and the name.
func who(role string) *foundationv1.Person { return &foundationv1.Person{CertHash: role, Name: role} }

func TestRuleCases(t *testing.T) {
	b, err := os.ReadFile("testdata/taskboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Cases []ruleCase `json:"cases"`
	}
	if err := json.Unmarshal(b, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Cases) < 100 {
		t.Fatalf("only %d cases", len(file.Cases))
	}
	for _, c := range file.Cases {
		r := &foundationv1.TaskRequest{Id: "r", State: states[c.Request.State], Asker: who(c.Request.Asker), SelfSolved: c.Request.SelfSolved,
			CreatedAtUnixMs: 1, ChangedAtUnixMs: 1}
		if c.Request.Helper != nil {
			r.Helper = who(*c.Request.Helper)
		}
		if c.Request.State == "done" {
			r.DoneAtUnixMs = 1
		}
		for _, p := range c.Request.Plus {
			r.Plus = append(r.Plus, who(p))
		}
		out, kind, refusal := Apply(r, actions[c.Action], who(c.Actor), 10)
		if c.Refusal != "" {
			if string(refusal) != c.Refusal {
				t.Errorf("%s: %q, want refusal %q", c.Name, refusal, c.Refusal)
			}
			continue
		}
		if refusal != "" {
			t.Errorf("%s: refused %q", c.Name, refusal)
			continue
		}
		w := c.Result
		var plus []string
		for _, p := range out.Plus {
			plus = append(plus, p.CertHash)
		}
		helper := (*string)(nil)
		if out.Helper != nil {
			helper = &out.Helper.CertHash
		}
		wantKind := foundationv1.TaskEventKind(0)
		if w.Event != nil {
			wantKind = events[*w.Event]
		}
		switch {
		case out.State != states[w.State]:
			t.Errorf("%s: state %v", c.Name, out.State)
		case (helper == nil) != (w.Helper == nil) || helper != nil && *helper != *w.Helper:
			t.Errorf("%s: helper %v", c.Name, out.Helper)
		case !slices.Equal(plus, w.Plus) && !(len(plus) == 0 && len(w.Plus) == 0):
			t.Errorf("%s: plus %v, want %v", c.Name, plus, w.Plus)
		case out.SelfSolved != w.SelfSolved:
			t.Errorf("%s: selfSolved %v", c.Name, out.SelfSolved)
		case (out.DoneAtUnixMs == 10) != w.DoneAtNow || w.State != "done" && out.DoneAtUnixMs != 0:
			t.Errorf("%s: doneAt %d", c.Name, out.DoneAtUnixMs)
		case (out.ChangedAtUnixMs == 10) != w.ChangedAtNow:
			t.Errorf("%s: changedAt %d", c.Name, out.ChangedAtUnixMs)
		case kind != wantKind:
			t.Errorf("%s: event %v, want %v", c.Name, kind, wantKind)
		}
	}
}

func TestOneLine(t *testing.T) {
	if got := OneLine("  Printer\n  on 2F\tjammed  ", 280); got != "Printer on 2F jammed" {
		t.Errorf("%q", got)
	}
	if got := OneLine("abcdef", 3); got != "abc" {
		t.Errorf("%q", got)
	}
}
