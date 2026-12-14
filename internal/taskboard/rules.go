// Package taskboard holds the rules of the task board (server ADR-0033, site office ADR-0031): what each action does
// to a request, by state and by who acts. The foundation is their authority; spec/rules/taskboard.json in the site
// office holds the cases this package and the web UI's copy (applyTaskAction) must both pass.
package taskboard

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	foundationv1 "github.com/ruumble-project/ruumble-foundation/gen/ruumble/foundation/v1"
)

// Limits, the same as the server's TASK_LIMITS.
const (
	TextChars    = 280
	ThanksChars  = 140
	OpenPerBoard = 50
)

// Refusal says why an action is not carried out.
type Refusal string

const (
	NotFound  Refusal = "not-found"
	Forbidden Refusal = "forbidden"
	Invalid   Refusal = "invalid"
)

// Who is someone in a request.
func same(p *foundationv1.Person, certHash string) bool { return p != nil && p.CertHash == certHash }

func hasPlus(r *foundationv1.TaskRequest, certHash string) bool {
	for _, p := range r.Plus {
		if p.CertHash == certHash {
			return true
		}
	}
	return false
}

// Involved: the asker, the helper or someone with +1.
func Involved(r *foundationv1.TaskRequest, certHash string) bool {
	return same(r.Asker, certHash) || same(r.Helper, certHash) || hasPlus(r, certHash)
}

func withoutPlus(plus []*foundationv1.Person, certHash string) []*foundationv1.Person {
	var out []*foundationv1.Person
	for _, p := range plus {
		if p.CertHash != certHash {
			out = append(out, p)
		}
	}
	return out
}

// Apply returns the request after action by actor at now (Unix ms), and the event it makes (UNSPECIFIED for taking
// back a +1, which is quiet), or why not. r is not changed.
func Apply(r *foundationv1.TaskRequest, action foundationv1.TaskAction, actor *foundationv1.Person, now int64) (*foundationv1.TaskRequest, foundationv1.TaskEventKind, Refusal) {
	me := actor.GetCertHash()
	isAsker, isHelper := same(r.Asker, me), same(r.Helper, me)
	out := proto.Clone(r).(*foundationv1.TaskRequest)
	const (
		open    = foundationv1.TaskState_TASK_STATE_OPEN
		helping = foundationv1.TaskState_TASK_STATE_HELPING
		done    = foundationv1.TaskState_TASK_STATE_DONE
	)
	switch action {
	case foundationv1.TaskAction_TASK_ACTION_PLUS:
		if r.State == done || isAsker || isHelper {
			return nil, 0, Forbidden
		}
		if hasPlus(r, me) {
			return nil, 0, Invalid
		}
		out.Plus = append(out.Plus, proto.Clone(actor).(*foundationv1.Person))
		return out, foundationv1.TaskEventKind_TASK_EVENT_KIND_PLUS, ""
	case foundationv1.TaskAction_TASK_ACTION_UNPLUS:
		if !hasPlus(r, me) {
			return nil, 0, Invalid
		}
		out.Plus = withoutPlus(out.Plus, me)
		return out, foundationv1.TaskEventKind_TASK_EVENT_KIND_UNSPECIFIED, ""
	case foundationv1.TaskAction_TASK_ACTION_TAKE:
		if r.State != open {
			return nil, 0, Invalid
		}
		if isAsker {
			return nil, 0, Forbidden
		}
		out.State, out.Helper, out.Plus, out.ChangedAtUnixMs = helping, proto.Clone(actor).(*foundationv1.Person), withoutPlus(out.Plus, me), now
		return out, foundationv1.TaskEventKind_TASK_EVENT_KIND_TAKEN, ""
	case foundationv1.TaskAction_TASK_ACTION_BACK:
		if r.State != helping {
			return nil, 0, Invalid
		}
		if !isAsker && !isHelper {
			return nil, 0, Forbidden
		}
		out.State, out.Helper, out.ChangedAtUnixMs = open, nil, now
		return out, foundationv1.TaskEventKind_TASK_EVENT_KIND_BACK, ""
	case foundationv1.TaskAction_TASK_ACTION_DONE:
		if r.State != helping {
			return nil, 0, Invalid
		}
		if !isAsker && !isHelper {
			return nil, 0, Forbidden
		}
		out.State, out.ChangedAtUnixMs, out.DoneAtUnixMs = done, now, now
		return out, foundationv1.TaskEventKind_TASK_EVENT_KIND_DONE, ""
	case foundationv1.TaskAction_TASK_ACTION_SOLVED:
		if r.State == done {
			return nil, 0, Invalid
		}
		if !isAsker {
			return nil, 0, Forbidden
		}
		out.State, out.Helper, out.SelfSolved, out.ChangedAtUnixMs, out.DoneAtUnixMs = done, nil, true, now, now
		return out, foundationv1.TaskEventKind_TASK_EVENT_KIND_SOLVED, ""
	case foundationv1.TaskAction_TASK_ACTION_REOPEN:
		if r.State != done {
			return nil, 0, Invalid
		}
		if !Involved(r, me) {
			return nil, 0, Forbidden
		}
		out.State, out.Helper, out.DoneAtUnixMs, out.SelfSolved, out.ChangedAtUnixMs = open, nil, 0, false, now
		return out, foundationv1.TaskEventKind_TASK_EVENT_KIND_REOPENED, ""
	}
	return nil, 0, Invalid
}

// OneLine makes text one line with single spaces, as the server's oneLine, and cuts it to max characters.
func OneLine(text string, max int) string {
	var b strings.Builder
	space := false
	for _, r := range text {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == 0xfeff {
			space = true
			continue
		}
		if space && b.Len() > 0 {
			b.WriteByte(' ')
		}
		space = false
		b.WriteRune(r)
	}
	out := b.String()
	if utf8.RuneCountInString(out) > max {
		out = strings.TrimRightFunc(string([]rune(out)[:max]), unicode.IsSpace)
	}
	return out
}
