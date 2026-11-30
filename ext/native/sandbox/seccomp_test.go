package sandbox

import "testing"

// runBPF interprets the subset of classic BPF buildSeccomp emits.
func runBPF(t *testing.T, prog []bpfInsn, arch, nr uint32, arg0 uint32) uint32 {
	t.Helper()
	var a uint32
	for pc := 0; pc < len(prog); pc++ {
		in := prog[pc]
		switch in.Code {
		case bpfLdAbsW:
			switch in.K {
			case offArch:
				a = arch
			case offNr:
				a = nr
			case offArg0:
				a = arg0
			default:
				t.Fatalf("unexpected load offset %d", in.K)
			}
		case bpfJeqK:
			if a == in.K {
				pc += int(in.Jt)
			} else {
				pc += int(in.Jf)
			}
		case bpfJsetK:
			if a&in.K != 0 {
				pc += int(in.Jt)
			} else {
				pc += int(in.Jf)
			}
		case bpfRetK:
			return in.K
		default:
			t.Fatalf("unexpected opcode %#x", in.Code)
		}
	}
	t.Fatal("program fell off the end")
	return 0
}

func testPolicy() seccompPolicy {
	return seccompPolicy{
		Arch:   0xC000003E,
		Allow:  []uint32{0, 1, 3, 257},
		Errno:  map[uint32]uint32{435: errnoNosys},
		Clone:  56,
		Socket: 41,
	}
}

func TestBuildSeccompVerdicts(t *testing.T) {
	p := testPolicy()
	prog, err := buildSeccomp(p)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name         string
		arch, nr, a0 uint32
		want         uint32
	}{
		{"allowed", p.Arch, 1, 0, seccompRetAllow},
		{"allowed high", p.Arch, 257, 0, seccompRetAllow},
		{"unlisted killed", p.Arch, 165, 0, seccompRetKillProcess},
		{"wrong arch killed", 0x40000003, 1, 0, seccompRetKillProcess},
		{"errno rule", p.Arch, 435, 0, seccompRetErrno | errnoNosys},
		{"clone thread flags", p.Arch, 56, 0x3d0f00, seccompRetAllow},
		{"clone newns", p.Arch, 56, 0x00020000, seccompRetErrno | errnoPerm},
		{"clone newuser", p.Arch, 56, 0x10000011, seccompRetErrno | errnoPerm},
		{"clone newnet", p.Arch, 56, 0x40000000, seccompRetErrno | errnoPerm},
		{"socket unix", p.Arch, 41, afUnix, seccompRetAllow},
		{"socket inet", p.Arch, 41, afInet, seccompRetAllow},
		{"socket inet6", p.Arch, 41, afInet6, seccompRetAllow},
		{"socket netlink", p.Arch, 41, 16, seccompRetErrno | errnoPerm},
		{"socket packet", p.Arch, 41, 17, seccompRetErrno | errnoPerm},
		// A rule after a conditional group must still be reachable.
		{"other after groups", p.Arch, 999, 0, seccompRetKillProcess},
	}
	for _, c := range cases {
		if got := runBPF(t, prog, c.arch, c.nr, c.a0); got != c.want {
			t.Errorf("%s: verdict %#x, want %#x", c.name, got, c.want)
		}
	}
}

func TestBuildSeccompJumpOffsetsFit(t *testing.T) {
	p := testPolicy()
	for i := uint32(1000); i < 1400; i++ {
		p.Allow = append(p.Allow, i)
	}
	prog, err := buildSeccomp(p)
	if err != nil {
		t.Fatal(err)
	}
	if got := runBPF(t, prog, p.Arch, 1399, 0); got != seccompRetAllow {
		t.Fatalf("last allowed syscall verdict %#x", got)
	}
	if got := runBPF(t, prog, p.Arch, 56, 0x20000000); got != seccompRetErrno|errnoPerm {
		t.Fatalf("clone newpid verdict %#x after long list", got)
	}
}

func TestBuildSeccompTooLong(t *testing.T) {
	p := testPolicy()
	for i := uint32(0); i < 3000; i++ {
		p.Allow = append(p.Allow, 2000+i)
	}
	if _, err := buildSeccomp(p); err == nil {
		t.Fatal("expected error for oversized program")
	}
}
