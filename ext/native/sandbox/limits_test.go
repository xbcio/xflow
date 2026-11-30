package sandbox

import (
	"testing"
)

func TestCPUMaxValue(t *testing.T) {
	cases := map[float64]string{
		0:      "max 100000",
		-1:     "max 100000",
		1:      "100000 100000",
		0.5:    "50000 100000",
		2.5:    "250000 100000",
		0.0001: "1000 100000",
	}
	for in, want := range cases {
		if got := cpuMaxValue(in); got != want {
			t.Errorf("cpuMaxValue(%v) = %q, want %q", in, got, want)
		}
	}
}

func TestCgroupFiles(t *testing.T) {
	got := cgroupFiles(Limits{CPU: 1, MemoryBytes: 1 << 20, Pids: 32})
	want := [][2]string{
		{"cpu.max", "100000 100000"},
		{"memory.max", "1048576"},
		{"memory.swap.max", "0"},
		{"pids.max", "32"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("file %d = %v, want %v", i, got[i], want[i])
		}
	}
	unl := cgroupFiles(Limits{})
	if unl[1][1] != "max" || unl[3][1] != "max" || unl[2][1] != "0" {
		t.Errorf("unlimited values wrong: %v", unl)
	}
}

func TestFlatKeyed(t *testing.T) {
	data := "usage_usec 12345\nuser_usec 1\nsystem_usec 2\n"
	if n, ok := flatKeyed(data, "usage_usec"); !ok || n != 12345 {
		t.Fatalf("got %d %v", n, ok)
	}
	if _, ok := flatKeyed(data, "oom_kill"); ok {
		t.Fatal("missing key reported present")
	}
	if n, ok := flatKeyed("low 0\noom 2\noom_kill 3\n", "oom_kill"); !ok || n != 3 {
		t.Fatalf("oom_kill = %d %v", n, ok)
	}
}

func TestConfigNormalize(t *testing.T) {
	if _, err := (Config{}).normalize(); err == nil {
		t.Error("empty CgroupRoot accepted")
	}
	if _, err := (Config{CgroupRoot: "rel"}).normalize(); err == nil {
		t.Error("relative CgroupRoot accepted")
	}
	c, err := (Config{CgroupRoot: "/sys/fs/cgroup/x/"}).normalize()
	if err != nil || c.RootFS != RootFSHostLibs || c.CgroupRoot != "/sys/fs/cgroup/x" {
		t.Errorf("defaults: %+v %v", c, err)
	}
	if _, err := (Config{CgroupRoot: "/c", RootFS: RootFSDir}).normalize(); err == nil {
		t.Error("dir mode without path accepted")
	}
	if _, err := (Config{CgroupRoot: "/c", RootFS: "bogus"}).normalize(); err == nil {
		t.Error("unknown mode accepted")
	}
}
