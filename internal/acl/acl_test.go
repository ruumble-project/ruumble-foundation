package acl

import "testing"

// The worked examples of Section 12 of spec/rules/mumble-acl.md. Users: u unregistered without certificate, r5 to r8
// registered, a3 registered and in root's admin group. Results are without the Cached bit.

const (
	MD = MuteDeafen
	MC = MakeChannel
	MT = MakeTempChannel
	SR = SelfRegister
)

func all(here, subs bool, grant, deny uint32) Entry {
	return Entry{ApplyHere: here, ApplySubs: subs, UserID: NoUser, Group: "all", Grant: grant, Deny: deny}
}

func grp(name string, here, subs bool, grant, deny uint32) Entry {
	return Entry{ApplyHere: here, ApplySubs: subs, UserID: NoUser, Group: name, Grant: grant, Deny: deny}
}

func usr(id int32, here, subs bool, grant, deny uint32) Entry {
	return Entry{ApplyHere: here, ApplySubs: subs, UserID: id, Grant: grant, Deny: deny}
}

// tree builds a tree with the default root and channels given as id to parent.
func tree(parents map[uint32]uint32) Tree {
	t := Tree{Root: DefaultRoot()}
	adm := t[Root].Groups["admin"]
	adm.Add = []int32{3}
	t[Root].Groups["admin"] = adm
	for id, p := range parents {
		t[id] = &Channel{ID: id, Parent: p, InheritACLs: true, Groups: map[string]Group{}}
	}
	return t
}

var (
	u  = User{ID: NoUser}
	r5 = User{ID: 5}
	r6 = User{ID: 6}
	r7 = User{ID: 7}
	r8 = User{ID: 8}
	a3 = User{ID: 3}
)

func check(t *testing.T, tr Tree, who string, usr User, ch uint32, want uint32) {
	t.Helper()
	if got := tr.Effective(usr, ch); got != want {
		t.Errorf("%s in %d: %#x, want %#x", who, ch, got, want)
	}
}

func TestExample1And2FreshServer(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0})
	check(t, tr, "u", u, 0, 0x80B0E)
	check(t, tr, "u", u, 1, 0xB0E)
	check(t, tr, "r5", r5, 0, 0x80F0E)
	check(t, tr, "r5", r5, 1, 0xF0E)
	check(t, tr, "a3", a3, 0, 0x1F0FFF)
	check(t, tr, "a3", a3, 1, 0xFFF)
}

func TestExample3OrderInsideAChannel(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0})
	tr[1].ACL = []Entry{all(true, true, 0, Speak), grp("auth", true, true, Speak, 0)}
	check(t, tr, "u", u, 1, 0xB06)
	check(t, tr, "r5", r5, 1, 0xF0E)
	tr[1].ACL = []Entry{grp("auth", true, true, Speak, 0), all(true, true, 0, Speak)}
	check(t, tr, "r5 swapped", r5, 1, 0xF06)
}

func TestExample4GrantAndDenyInOneEntry(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0})
	tr[1].ACL = []Entry{all(true, true, Speak, Speak)}
	check(t, tr, "u", u, 1, 0xB06)
	check(t, tr, "r5", r5, 1, 0xF06)
}

func TestExample5InheritOff(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0, 2: 0, 3: 2})
	tr[Root].ACL = append(tr[Root].ACL, all(false, true, 0, Enter))
	tr[2].InheritACLs = false
	check(t, tr, "u", u, 0, 0x80B0E)
	check(t, tr, "u", u, 1, 0xB0A)
	check(t, tr, "u", u, 2, 0xB0E)
	check(t, tr, "u", u, 3, 0xB0E)
	check(t, tr, "r5", r5, 2, 0xB0E)
}

func TestExample6To8Traverse(t *testing.T) {
	parents := map[uint32]uint32{1: 0, 2: 1, 3: 2}
	tr := tree(parents)
	tr[1].ACL = []Entry{all(true, false, 0, Traverse)}
	for _, c := range []uint32{1, 2, 3} {
		check(t, tr, "u (6)", u, c, 0)
		check(t, tr, "r5 (6)", r5, c, 0)
		check(t, tr, "a3 (6)", a3, c, 0xFFF)
	}
	check(t, tr, "a3 (6)", a3, 0, 0x1F0FFF)

	tr = tree(parents)
	tr[1].ACL = []Entry{all(false, true, 0, Traverse)}
	check(t, tr, "u (7)", u, 0, 0x80B0E)
	check(t, tr, "u (7)", u, 1, 0xB0E)
	check(t, tr, "u (7)", u, 2, 0)
	check(t, tr, "u (7)", u, 3, 0)

	tr = tree(parents)
	tr[1].ACL = []Entry{all(true, true, 0, Traverse)}
	tr[2].InheritACLs = false
	for _, c := range []uint32{1, 2, 3} {
		check(t, tr, "u (8)", u, c, 0)
	}
}

func TestExample9WriteSeenSurvivesInheritOff(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0, 2: 1})
	tr[Root].ACL = append(tr[Root].ACL, usr(5, true, true, Write, 0))
	tr[1].InheritACLs = false
	tr[1].ACL = []Entry{all(true, true, 0, Traverse)}
	check(t, tr, "r5", r5, 0, 0x1F0FFF)
	check(t, tr, "r5", r5, 1, 0xB0C)
	check(t, tr, "r5", r5, 2, 0xB0C)
	check(t, tr, "r6", r6, 0, 0x80F0E)
	check(t, tr, "r6", r6, 1, 0)
	check(t, tr, "r6", r6, 2, 0)
}

func TestExample10InVersusTildeIn(t *testing.T) {
	for _, tc := range []struct {
		spec  string
		in    uint32
		wantA uint32
		wantB uint32
	}{
		{"in", 2, 0xF0E, 0xF1E},
		{"~in", 2, 0xF0E, 0xF0E},
		{"in", 1, 0xF1E, 0xF0E},
		{"~in", 1, 0xF1E, 0xF1E},
	} {
		tr := tree(map[uint32]uint32{1: 0, 2: 1})
		tr[1].ACL = []Entry{grp(tc.spec, true, true, MD, 0)}
		user := User{ID: 5, Channel: tc.in}
		check(t, tr, tc.spec, user, 1, tc.wantA)
		check(t, tr, tc.spec, user, 2, tc.wantB)
	}
}

func TestExample11Negation(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0})
	tr[1].ACL = []Entry{grp("!auth", true, true, 0, Speak)}
	check(t, tr, "u", User{ID: NoUser, Channel: 1}, 1, 0xB06)
	check(t, tr, "r5", User{ID: 5, Channel: 1}, 1, 0xF0E)
	if !tr.Applies("!none", u, 1, 1) || tr.Applies("!", u, 1, 1) || !tr.Applies("!sub,1", u, 1, 1) {
		t.Error("!none should match, ! alone should not, !sub,1 should")
	}
}

func TestExample12Sub(t *testing.T) {
	// Root(0) > A(1) > B(2) > C(3); A > D(4, depth 2); Root > E(5).
	tr := tree(map[uint32]uint32{1: 0, 2: 1, 3: 2, 4: 1, 5: 0})
	const A, B, C, D, E = 1, 2, 3, 4, 5
	for _, tc := range []struct {
		spec   string
		in     uint32
		target uint32
		match  bool
	}{
		{"~sub", B, A, true}, {"~sub", B, C, true}, {"~sub", A, A, false}, {"~sub", A, C, false}, {"~sub", E, A, false},
		{"sub", B, A, true}, {"sub", B, B, false}, {"sub", B, C, false},
		{"sub,-1", D, B, true}, {"sub,-1", D, A, true}, {"sub,-1", D, C, false},
		{"~sub,1,0,0", B, C, true}, {"~sub,1,0,0", C, C, false}, {"~sub,1,0,0", B, A, false},
		{"sub,1", B, A, false}, {"sub,1", C, C, false},
	} {
		tr[A].ACL = []Entry{grp(tc.spec, true, true, MC, 0)}
		want := uint32(0xF0E)
		if tc.match {
			want = 0xF4E
		}
		check(t, tr, tc.spec+" user in "+string(rune('0'+tc.in)), User{ID: 5, Channel: tc.in}, tc.target, want)
	}
}

func TestExample13GroupMembers(t *testing.T) {
	// Root > A(1) > B(2); A > C(3); Root > D(4).
	tr := tree(map[uint32]uint32{1: 0, 2: 1, 3: 1, 4: 0})
	tr[Root].Groups["staff"] = Group{Name: "staff", Inherit: true, Inheritable: true, Add: []int32{5, 6}}
	tr[1].Groups["staff"] = Group{Name: "staff", Inherit: true, Inheritable: true, Add: []int32{7}, Remove: []int32{6}}
	tr[3].Groups["staff"] = Group{Name: "staff", Inherit: false, Inheritable: true, Add: []int32{8}}
	tr[Root].ACL = append(tr[Root].ACL, grp("staff", true, true, MD, 0))
	for _, tc := range []struct {
		ch      uint32
		members []int32
	}{{0, []int32{5, 6}}, {1, []int32{5, 7}}, {2, []int32{5, 7}}, {3, []int32{8}}, {4, []int32{5, 6}}} {
		got := tr.Members("staff", tc.ch)
		if len(got) != len(tc.members) {
			t.Errorf("members in %d: %v, want %v", tc.ch, got, tc.members)
			continue
		}
		for i := range got {
			if got[i] != tc.members[i] {
				t.Errorf("members in %d: %v, want %v", tc.ch, got, tc.members)
			}
		}
	}
	check(t, tr, "r6", r6, 4, 0xF1E)
	for _, c := range []uint32{1, 2, 3} {
		check(t, tr, "r6", r6, c, 0xF0E)
	}
	check(t, tr, "r7", r7, 2, 0xF1E)
	check(t, tr, "r8", r8, 3, 0xF1E)
	tr[2].Groups["staff"] = Group{Name: "staff", Inherit: true, Inheritable: true, Add: []int32{6}}
	if got := tr.Members("staff", 2); len(got) != 3 {
		t.Errorf("B with its own staff: %v", got)
	}
}

func TestExample14NonInheritableAndTilde(t *testing.T) {
	for _, tc := range []struct {
		spec    string
		root, a uint32
	}{{"mods", 0x80F2E, 0xF0E}, {"~mods", 0x80F2E, 0xF2E}} {
		tr := tree(map[uint32]uint32{1: 0})
		tr[Root].Groups["mods"] = Group{Name: "mods", Inherit: true, Inheritable: false, Add: []int32{5}}
		tr[Root].ACL = append(tr[Root].ACL, grp(tc.spec, true, true, Move, 0))
		check(t, tr, tc.spec, r5, 0, tc.root)
		check(t, tr, tc.spec, r5, 1, tc.a)
	}
}

func TestExample16Hash(t *testing.T) {
	const h = "0123abcd0123abcd0123abcd0123abcd0123abcd"
	tr := tree(map[uint32]uint32{1: 0, 2: 1})
	tr[1].ACL = []Entry{grp("$"+h, true, false, Write, 0)}
	withCert := User{ID: NoUser, CertHash: h}
	check(t, tr, "u with the cert", withCert, 1, 0xFFF)
	check(t, tr, "u with the cert", withCert, 2, 0xB0E)
	tr[1].ACL = []Entry{grp("$0123ABCD0123ABCD0123ABCD0123ABCD0123ABCD", true, false, Write, 0)}
	check(t, tr, "uppercase", withCert, 1, 0xB0E)
	check(t, tr, "no cert", u, 1, 0xB0E)
}

func TestExample17PasswordChannel(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0, 2: 1})
	bits := Enter | Speak | Whisper | TextMessage | LinkChannel | Traverse
	tr[1].ACL = []Entry{all(true, false, 0, bits), grp("#secret", true, false, bits, 0)}
	check(t, tr, "u", u, 1, 0)
	check(t, tr, "u", u, 2, 0)
	tok := User{ID: NoUser, Tokens: []string{"SeCreT"}}
	check(t, tr, "u with token", tok, 1, 0xB8E)
	check(t, tr, "u with token", tok, 2, 0xB0E)
}

func TestExample18RootOnly(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0})
	tr[Root].ACL = append(tr[Root].ACL, all(true, true, Kick, 0))
	if tr.Effective(u, 0)&Kick == 0 {
		t.Error("root entry here: no Kick on root")
	}
	tr = tree(map[uint32]uint32{1: 0})
	tr[1].ACL = []Entry{all(true, true, Kick, 0)}
	if tr.Effective(u, 0)&Kick != 0 || tr.Effective(u, 1)&Kick != 0 {
		t.Error("entry on A gave Kick")
	}
	tr = tree(map[uint32]uint32{1: 0})
	tr[Root].ACL = append(tr[Root].ACL, all(false, true, Kick, 0))
	if tr.Effective(u, 0)&Kick != 0 {
		t.Error("root entry for subs only gave Kick")
	}
	tr = tree(map[uint32]uint32{1: 0})
	tr[Root].ACL = append(tr[Root].ACL, usr(5, true, false, Write, 0))
	check(t, tr, "r5", r5, 0, 0x1F0FFF)
	check(t, tr, "r5", r5, 1, 0xF0E)
}

func TestExample19WriteButNoSpeak(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0})
	tr[1].ACL = []Entry{usr(5, true, true, Write, 0), all(true, true, 0, Enter|Speak)}
	check(t, tr, "r5", r5, 1, 0xFF7)
}

func TestExample20CreatorsAdminGroup(t *testing.T) {
	tr := tree(map[uint32]uint32{1: 0})
	tr[1].Groups["admin"] = Group{Name: "admin", Inherit: true, Inheritable: true, Add: []int32{5}}
	check(t, tr, "r5", r5, 1, 0xFFF)
	check(t, tr, "r6", r6, 1, 0xF0E)
}
