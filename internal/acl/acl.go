// Package acl evaluates Mumble's permissions: channel ACLs, groups and selectors, as the site office's
// spec/rules/mumble-acl.md describes them (ADR-0036). It is written from that document only. The section numbers in
// the comments refer to it.
package acl

import (
	"strconv"
	"strings"
)

// Permission bits (Section 2).
const (
	Write            uint32 = 0x1
	Traverse         uint32 = 0x2
	Enter            uint32 = 0x4
	Speak            uint32 = 0x8
	MuteDeafen       uint32 = 0x10
	Move             uint32 = 0x20
	MakeChannel      uint32 = 0x40
	LinkChannel      uint32 = 0x80
	Whisper          uint32 = 0x100
	TextMessage      uint32 = 0x200
	MakeTempChannel  uint32 = 0x400
	Listen           uint32 = 0x800
	Kick             uint32 = 0x10000
	Ban              uint32 = 0x20000
	Register         uint32 = 0x40000
	SelfRegister     uint32 = 0x80000
	ResetUserContent uint32 = 0x100000
	Cached           uint32 = 0x8000000

	// All is every bit but Cached.
	All uint32 = 0x1F0FFF
	// Default is what every user starts with in every channel.
	Default = Traverse | Enter | Speak | Whisper | TextMessage | Listen
	// RootOnly bits are granted only by root entries that apply here, evaluated for root (Section 2.1).
	RootOnly = Kick | Ban | Register | SelfRegister | ResetUserContent
	// implied are the bits Write adds after the evaluation; impliedRoot those it adds on root as well (Section 2.2).
	implied     = Traverse | Enter | MuteDeafen | Move | MakeChannel | LinkChannel | TextMessage | MakeTempChannel | Listen
	impliedRoot = RootOnly
)

// Root is the root channel's id.
const Root uint32 = 0

// NoUser is the user id of an entry that names a group, and of an unregistered user.
const NoUser int32 = -1

// Entry is one ACL entry of a channel (Section 1).
type Entry struct {
	ApplyHere bool
	ApplySubs bool
	UserID    int32 // NoUser when the entry names a group
	Group     string
	Grant     uint32
	Deny      uint32
}

// Group is a group defined on a channel (Section 1).
type Group struct {
	Name        string
	Inherit     bool
	Inheritable bool
	Add         []int32
	Remove      []int32
}

// Channel is what evaluation needs of a channel.
type Channel struct {
	ID          uint32
	Parent      uint32 // ignored for the root
	InheritACLs bool
	ACL         []Entry
	Groups      map[string]Group
}

// Tree is the channels by id; the root has id 0.
type Tree map[uint32]*Channel

// User is what evaluation needs of a user.
type User struct {
	ID       int32 // registered id, NoUser when unregistered
	CertHash string
	Tokens   []string
	Strong   bool
	Channel  uint32 // the channel the user is in
}

// Chain is the channels from the root down to id, both included; nil when id is unknown or not below the root.
func (t Tree) Chain(id uint32) []*Channel {
	var rev []*Channel
	seen := map[uint32]bool{}
	for c := t[id]; c != nil; c = t[c.Parent] {
		if seen[c.ID] {
			return nil
		}
		seen[c.ID] = true
		rev = append(rev, c)
		if c.ID == Root {
			out := make([]*Channel, len(rev))
			for i, ch := range rev {
				out[len(rev)-1-i] = ch
			}
			return out
		}
	}
	return nil
}

// Effective is u's permissions in channel target, without the Cached bit (Section 3). An unknown channel gives 0.
func (t Tree) Effective(u User, target uint32) uint32 {
	chain := t.Chain(target)
	if chain == nil {
		return 0
	}
	granted, traverseOK, writeSeen := Default, true, false
	for _, c := range chain {
		if !c.InheritACLs {
			granted = Default
		}
		here := c.ID == target
		for _, e := range c.ACL {
			if !t.matches(e, u, target, c.ID) {
				continue
			}
			applies := (here && e.ApplyHere) || (!here && e.ApplySubs)
			traverseApplies := applies || e.ApplyHere
			if traverseApplies {
				if e.Grant&Traverse != 0 {
					traverseOK = true
				}
				if e.Deny&Traverse != 0 {
					traverseOK = false
				}
			}
			if applies {
				if e.Grant&Write != 0 {
					writeSeen = true
				}
				if e.Deny&Write != 0 {
					writeSeen = false
				}
			}
			if c.ID == Root && here && e.ApplyHere {
				granted |= e.Grant & RootOnly
			}
			if applies {
				granted |= e.Grant &^ (RootOnly | Cached)
				granted &^= e.Deny
			}
		}
		if !traverseOK && !writeSeen {
			return 0
		}
	}
	if granted&Write != 0 {
		granted |= implied
		if target == Root {
			granted |= impliedRoot
		}
	}
	return granted
}

// matches says whether entry e of the ACL channel aclChan applies to u, evaluated for target (Section 3, step 5.2.1).
func (t Tree) matches(e Entry, u User, target, aclChan uint32) bool {
	if e.UserID != NoUser && e.UserID == u.ID && u.ID != NoUser {
		return true
	}
	return e.Group != "" && t.Applies(e.Group, u, target, aclChan)
}

// Applies evaluates a group specification for u with current channel cur and ACL channel aclChan (Section 5).
func (t Tree) Applies(spec string, u User, cur, aclChan uint32) bool {
	invert, useACL, token, hash := false, false, false, false
	name := spec
loop:
	for len(name) > 0 {
		switch name[0] {
		case '!':
			invert = true
		case '~':
			useACL = true
		case '#':
			token = true
		case '$':
			hash = true
		default:
			break loop
		}
		name = name[1:]
	}
	if name == "" {
		return false // nobody, and not inverted (Section 5.1)
	}
	ctx := cur
	if useACL {
		ctx = aclChan
	}
	var m bool
	switch {
	case token:
		for _, tok := range u.Tokens {
			if strings.EqualFold(tok, name) {
				m = true
				break
			}
		}
	case hash:
		m = u.CertHash != "" && u.CertHash == name
	case name == "none":
		m = false
	case name == "all":
		m = true
	case name == "auth":
		m = u.ID != NoUser
	case name == "strong":
		m = u.Strong
	case name == "in":
		m = u.Channel == ctx
	case name == "out":
		m = u.Channel != ctx
	case name == "sub" || strings.HasPrefix(name, "sub,"):
		var early bool
		m, early = t.sub(name, u, cur, ctx)
		if early {
			return m != invert // the early "false" honours "!" (Section 5.3, step 2)
		}
	default:
		m = t.member(name, u, ctx)
	}
	return m != invert
}

// sub evaluates the sub selector (Section 5.3). early is true when the result came from step 2 (beyond the target).
func (t Tree) sub(name string, u User, cur, ctx uint32) (match, early bool) {
	args := strings.Split(name, ",")[1:]
	arg := func(i, def int) int {
		if i >= len(args) || strings.TrimSpace(args[i]) == "" {
			return def
		}
		n, err := strconv.Atoi(strings.TrimSpace(args[i]))
		if err != nil {
			return 0
		}
		return n
	}
	offset, mindepth, maxdepth := arg(0, 0), arg(1, 1), arg(2, 1000)
	path := t.Chain(cur)
	idx := -1
	for i, c := range path {
		if c.ID == ctx {
			idx = i
		}
	}
	if idx < 0 {
		return false, false
	}
	r := idx + offset
	if r >= len(path) {
		return false, true
	}
	if r < 0 {
		r = 0
	}
	rid := path[r].ID
	userPath := t.Chain(u.Channel)
	onPath := false
	for _, c := range userPath {
		if c.ID == rid {
			onPath = true
		}
	}
	if !onPath {
		return false, false
	}
	d := len(userPath) - 1
	return r+mindepth <= d && d <= r+maxdepth, false
}

// member says whether u is in the group called name as seen from channel ctx (Section 4).
func (t Tree) member(name string, u User, ctx uint32) bool {
	chain := t.groupChain(name, ctx)
	in := false
	for i := len(chain) - 1; i >= 0; i-- {
		g := chain[i]
		if u.ID != NoUser && contains(g.Add, u.ID) {
			in = true
		}
		if u.ID != NoUser && contains(g.Remove, u.ID) {
			in = false
		}
	}
	return in
}

// groupChain is the definitions of name that count for ctx, from ctx upwards (Section 4.1).
func (t Tree) groupChain(name string, ctx uint32) []Group {
	var out []Group
	for c := t[ctx]; c != nil; {
		if g, ok := c.Groups[name]; ok {
			if c.ID != ctx && !g.Inheritable {
				break
			}
			out = append(out, g)
			if !g.Inherit {
				break
			}
		}
		if c.ID == Root {
			break
		}
		c = t[c.Parent]
	}
	return out
}

// Members is a group's member set as seen from ctx, for the ACL dialog (Section 4.2).
func (t Tree) Members(name string, ctx uint32) []int32 {
	chain := t.groupChain(name, ctx)
	set := map[int32]bool{}
	for i := len(chain) - 1; i >= 0; i-- {
		for _, id := range chain[i].Add {
			set[id] = true
		}
		for _, id := range chain[i].Remove {
			delete(set, id)
		}
	}
	var out []int32
	for id := range set {
		out = append(out, id)
	}
	sortInts(out)
	return out
}

func contains(list []int32, v int32) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func sortInts(a []int32) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

// DefaultRoot is the root of a new server (Section 10.1): group admin, and entries for admin (Write), auth
// (MakeTempChannel) and all (SelfRegister), all applying here and to subs.
func DefaultRoot() *Channel {
	return &Channel{
		ID:          Root,
		InheritACLs: true,
		Groups:      map[string]Group{"admin": {Name: "admin", Inherit: true, Inheritable: true}},
		ACL: []Entry{
			{ApplyHere: true, ApplySubs: true, UserID: NoUser, Group: "admin", Grant: Write},
			{ApplyHere: true, ApplySubs: true, UserID: NoUser, Group: "auth", Grant: MakeTempChannel},
			{ApplyHere: true, ApplySubs: true, UserID: NoUser, Group: "all", Grant: SelfRegister},
		},
	}
}
