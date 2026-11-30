//go:build linux

package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// unprivilegedID is the host uid/gid the sandbox's in-namespace root maps to
// when the runner is allowed to write arbitrary id maps.
const unprivilegedID = 65534

// nsSandbox is the Linux "ns" backend.
type nsSandbox struct {
	cfg Config
	// hostUID/hostGID are the host ids in-namespace 0 maps to. A process
	// without CAP_SETUID/CAP_SETGID may only map its own ids.
	hostUID, hostGID int

	enableOnce sync.Once
}

// New validates cfg and returns a Sandbox. SelfCheck is separate so a runner
// can decide whether to advertise the capability.
func New(cfg Config) (Sandbox, error) {
	cfg, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	if seccompArch == 0 {
		return nil, fmt.Errorf("%w: no seccomp policy for this architecture", ErrUnsupported)
	}
	s := &nsSandbox{cfg: cfg, hostUID: os.Geteuid(), hostGID: os.Getegid()}
	if hasCap(unix.CAP_SETUID) && hasCap(unix.CAP_SETGID) {
		s.hostUID, s.hostGID = unprivilegedID, unprivilegedID
	}
	return s, nil
}

// hasCap reports whether the effective capability set contains c.
func hasCap(c int) bool {
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var data [2]unix.CapUserData
	if err := unix.Capget(&hdr, &data[0]); err != nil {
		return false
	}
	return data[c/32].Effective&(1<<(uint(c)%32)) != 0
}

func unavailable(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnavailable, fmt.Sprintf(format, args...))
}

// Run implements Sandbox.
func (s *nsSandbox) Run(ctx context.Context, spec Spec) (Result, error) {
	var res Result
	if spec.BinaryPath == "" {
		return res, errors.New("sandbox: empty BinaryPath")
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	// Pdeathsig fires when the thread that forked exits, so keep this
	// goroutine on one thread for the whole run.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	bin, err := os.Open(spec.BinaryPath)
	if err != nil {
		return res, fmt.Errorf("sandbox: open binary: %w", err)
	}
	defer bin.Close()
	fi, err := bin.Stat()
	if err != nil {
		return res, fmt.Errorf("sandbox: stat binary: %w", err)
	}

	leaf, err := s.newLeaf(spec.Limits)
	if err != nil {
		return res, err
	}
	defer leaf.destroy()

	stage, err := os.MkdirTemp("", "xflow-native-")
	if err != nil {
		return res, unavailable("stage dir: %v", err)
	}
	defer os.Remove(stage)
	// The mapped uid must be able to traverse the stage directory.
	if err := os.Chmod(stage, 0o755); err != nil {
		return res, unavailable("stage dir: %v", err)
	}

	cfgR, cfgW, err := os.Pipe()
	if err != nil {
		return res, unavailable("pipe: %v", err)
	}
	defer cfgR.Close()
	defer cfgW.Close()
	stR, stW, err := os.Pipe()
	if err != nil {
		return res, unavailable("pipe: %v", err)
	}
	defer stR.Close()
	defer stW.Close()

	payload, err := json.Marshal(bootConfig{
		Stage:      stage,
		BinSize:    fi.Size(),
		Args:       spec.Args,
		Env:        spec.Env,
		RootFS:     s.cfg.RootFS,
		RootFSPath: s.cfg.RootFSPath,
		TmpBytes:   spec.Limits.TmpBytes,
		OpenFiles:  spec.Limits.OpenFiles,
	})
	if err != nil {
		return res, err
	}

	cmd := exec.Command("/proc/self/exe", "xflow-native-init")
	cmd.Env = []string{bootstrapEnv + "=1"}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = spec.Stdin, spec.Stdout, spec.Stderr
	cmd.ExtraFiles = []*os.File{cfgR, stW, bin} // fd 3, 4, 5
	cmd.WaitDelay = 5 * time.Second
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS | syscall.CLONE_NEWPID |
			syscall.CLONE_NEWNET | syscall.CLONE_NEWIPC | syscall.CLONE_NEWUTS | unix.CLONE_NEWCGROUP,
		UidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: s.hostUID, Size: 1}},
		GidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: s.hostGID, Size: 1}},
		GidMappingsEnableSetgroups: false,
		// Mapping alone does not change who the process is: it keeps the
		// parent's kernel uid, which the new namespace does not map. Assuming
		// in-namespace uid/gid 0 makes the kernel switch the process to the
		// mapped host id (65534, or the runner's own id).
		Credential:  &syscall.Credential{Uid: 0, Gid: 0, NoSetGroups: true},
		UseCgroupFD: true,
		CgroupFD:    int(leaf.dir.Fd()),
		Pdeathsig:   syscall.SIGKILL,
	}
	if err := cmd.Start(); err != nil {
		return res, unavailable("start sandbox: %v", err)
	}
	// The child owns its copies now; closing ours lets the status pipe reach
	// EOF when the child execs.
	stW.Close()
	cfgR.Close()

	go func() {
		_, _ = cfgW.Write(payload)
		cfgW.Close()
	}()

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			leaf.kill()
		case <-done:
		}
	}()
	waitErr := cmd.Wait()
	close(done)

	res.CPUUsage, res.MemoryPeak, res.OOMKilled = leaf.stats()
	if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok {
		if ws.Signaled() {
			res.ExitCode = -1
			res.Signal = signalName(ws.Signal())
		} else {
			res.ExitCode = ws.ExitStatus()
		}
	}

	msg, _ := io.ReadAll(io.LimitReader(stR, 4096))
	if err := ctx.Err(); err != nil {
		return res, err
	}
	switch m := string(msg); {
	case strings.HasPrefix(m, statusSetup):
		return res, unavailable("bootstrap: %s", strings.TrimPrefix(m, statusSetup))
	case strings.HasPrefix(m, statusExec):
		res.ExecFailed = true
	}
	var exitErr *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exitErr) {
		return res, fmt.Errorf("sandbox: %w", waitErr)
	}
	return res, nil
}

func signalName(s syscall.Signal) string {
	if n := unix.SignalName(s); n != "" {
		return n
	}
	return "SIG" + strconv.Itoa(int(s))
}

// leaf is one per-run cgroup.
type leaf struct {
	path string
	dir  *os.File // O_DIRECTORY fd handed to clone3(CLONE_INTO_CGROUP)
}

// newLeaf creates the run's cgroup and writes its limits before any process
// exists in it.
func (s *nsSandbox) newLeaf(l Limits) (*leaf, error) {
	s.enableOnce.Do(func() {
		// Best effort: fails harmlessly when already enabled, and with EBUSY
		// when the root has member processes (then the operator must set it
		// up, which SelfCheck reports).
		_ = os.WriteFile(filepath.Join(s.cfg.CgroupRoot, "cgroup.subtree_control"), []byte("+cpu +memory +pids"), 0)
	})
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, unavailable("random: %v", err)
	}
	path := filepath.Join(s.cfg.CgroupRoot, "run-"+hex.EncodeToString(id[:]))
	if err := os.Mkdir(path, 0o755); err != nil {
		return nil, unavailable("create cgroup: %v", err)
	}
	lf := &leaf{path: path}
	for _, kv := range cgroupFiles(l) {
		if err := os.WriteFile(filepath.Join(path, kv[0]), []byte(kv[1]), 0); err != nil {
			os.Remove(path)
			return nil, unavailable("write %s: %v", kv[0], err)
		}
	}
	d, err := os.OpenFile(path, os.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		os.Remove(path)
		return nil, unavailable("open cgroup: %v", err)
	}
	lf.dir = d
	return lf, nil
}

// kill terminates every process in the cgroup. cgroup.kill needs Linux 5.14;
// older kernels fall back to signalling each listed pid.
func (l *leaf) kill() {
	if err := os.WriteFile(filepath.Join(l.path, "cgroup.kill"), []byte("1"), 0); err == nil {
		return
	}
	b, _ := os.ReadFile(filepath.Join(l.path, "cgroup.procs"))
	for _, f := range strings.Fields(string(b)) {
		if pid, err := strconv.Atoi(f); err == nil {
			_ = unix.Kill(pid, unix.SIGKILL)
		}
	}
}

// stats reads usage after the process tree has exited and before rmdir.
func (l *leaf) stats() (cpu time.Duration, memPeak int64, oom bool) {
	if b, err := os.ReadFile(filepath.Join(l.path, "cpu.stat")); err == nil {
		if us, ok := flatKeyed(string(b), "usage_usec"); ok {
			cpu = time.Duration(us) * time.Microsecond
		}
	}
	if b, err := os.ReadFile(filepath.Join(l.path, "memory.peak")); err == nil {
		memPeak, _ = strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	}
	if b, err := os.ReadFile(filepath.Join(l.path, "memory.events")); err == nil {
		n, _ := flatKeyed(string(b), "oom_kill")
		oom = n > 0
	}
	return
}

// destroy kills leftovers and removes the cgroup. rmdir fails with EBUSY
// until the killed tasks are fully reaped, so it retries briefly.
func (l *leaf) destroy() {
	l.kill()
	if l.dir != nil {
		l.dir.Close()
	}
	for i := 0; i < 100; i++ {
		err := os.Remove(l.path)
		if err == nil || os.IsNotExist(err) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}
