//go:build linux

package sandbox

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// guestPath is where the guest executable lives inside the sandbox.
const guestPath = "/app/bin"

const (
	rootTmpfsBytes = 4 << 20 // holds only mount points and symlinks
	defaultTmpSize = 64 << 20
)

// statfs flag bits (ST_*) -> mount flag bits (MS_*) that must be preserved when
// remounting read-only inside a user namespace.
var lockedFlags = []struct{ st, ms uintptr }{
	{unix.ST_NOSUID, unix.MS_NOSUID},
	{unix.ST_NODEV, unix.MS_NODEV},
	{unix.ST_NOEXEC, unix.MS_NOEXEC},
	{unix.ST_NOATIME, unix.MS_NOATIME},
	{unix.ST_NODIRATIME, unix.MS_NODIRATIME},
	{unix.ST_RELATIME, unix.MS_RELATIME},
}

// setupFilesystem builds the guest root on cfg.Stage and pivots into it.
//
// The guest executable is copied from fdBinary into a private read-only tmpfs
// at /app instead of being bind-mounted. The sandbox maps in-namespace uid 0
// to the unprivileged host uid 65534 (or the runner's own uid), and that uid
// cannot execute a 0500 file owned by the runner: the file's owner is not
// mapped into the namespace, so not even in-namespace root may override its
// mode bits. The copy is charged to the run's memory cgroup.
func setupFilesystem(c bootConfig) error {
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		return fmt.Errorf("make / private: %w", err)
	}
	root := c.Stage
	if err := mountTmpfs(root, fmt.Sprintf("size=%d,mode=0755", rootTmpfsBytes), unix.MS_NOSUID|unix.MS_NODEV); err != nil {
		return err
	}
	for _, d := range []string{"app", "tmp", "dev", "proc", ".old"} {
		if err := os.Mkdir(filepath.Join(root, d), 0o755); err != nil {
			return err
		}
	}
	if err := setupApp(root, c.BinSize); err != nil {
		return err
	}
	tmp := c.TmpBytes
	if tmp <= 0 {
		tmp = defaultTmpSize
	}
	if err := mountTmpfs(filepath.Join(root, "tmp"), fmt.Sprintf("size=%d,mode=1777", tmp), unix.MS_NOSUID|unix.MS_NODEV); err != nil {
		return err
	}
	if err := setupDev(root); err != nil {
		return err
	}
	if err := unix.Mount("proc", filepath.Join(root, "proc"), "proc", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, ""); err != nil {
		return fmt.Errorf("mount /proc: %w", err)
	}
	entries, err := planRootFS(c.RootFS, c.RootFSPath, osRootFS{})
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := applyEntry(root, e); err != nil {
			return err
		}
	}
	return pivot(root)
}

func mountTmpfs(target, opts string, flags uintptr) error {
	if err := unix.Mount("tmpfs", target, "tmpfs", flags, opts); err != nil {
		return fmt.Errorf("mount tmpfs %s: %w", target, err)
	}
	return nil
}

func setupApp(root string, size int64) error {
	app := filepath.Join(root, "app")
	if err := mountTmpfs(app, fmt.Sprintf("size=%d,mode=0755", size+(64<<10)), unix.MS_NOSUID|unix.MS_NODEV); err != nil {
		return err
	}
	dst, err := os.OpenFile(filepath.Join(app, "bin"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o500)
	if err != nil {
		return err
	}
	src := os.NewFile(fdBinary, "binary")
	_, err = io.Copy(dst, src)
	src.Close()
	if cerr := dst.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("copy guest binary: %w", err)
	}
	return remountRO(app, 0)
}

func setupDev(root string) error {
	dev := filepath.Join(root, "dev")
	if err := mountTmpfs(dev, "size=64k,mode=0755", unix.MS_NOSUID); err != nil {
		return err
	}
	for _, n := range []string{"null", "zero", "urandom"} {
		dst := filepath.Join(dev, n)
		f, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY, 0o666)
		if err != nil {
			return err
		}
		f.Close()
		if err := unix.Mount("/dev/"+n, dst, "", unix.MS_BIND, ""); err != nil {
			return fmt.Errorf("bind /dev/%s: %w", n, err)
		}
	}
	for link, target := range map[string]string{
		"fd": "/proc/self/fd", "stdin": "/proc/self/fd/0",
		"stdout": "/proc/self/fd/1", "stderr": "/proc/self/fd/2",
	} {
		if err := os.Symlink(target, filepath.Join(dev, link)); err != nil {
			return err
		}
	}
	return nil
}

// applyEntry places one planned read-only entry in the new root.
func applyEntry(root string, e mountEntry) error {
	dst := filepath.Join(root, e.Dst)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	switch e.Kind {
	case kindSymlink:
		return os.Symlink(e.Target, dst)
	case kindDir:
		if err := os.MkdirAll(dst, 0o755); err != nil {
			return err
		}
	case kindFile:
		f, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY, 0o444)
		if err != nil {
			return err
		}
		f.Close()
	}
	if err := unix.Mount(e.Src, dst, "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
		return fmt.Errorf("bind %s: %w", e.Src, err)
	}
	return remountRO(dst, 0)
}

// remountRO makes an existing mount read-only, preserving the flags a user
// namespace locks (nosuid, nodev, noexec, atime). Only the top mount is
// remounted; submounts below a recursive bind keep their own flags.
func remountRO(path string, extra uintptr) error {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return fmt.Errorf("statfs %s: %w", path, err)
	}
	flags := uintptr(unix.MS_REMOUNT|unix.MS_BIND|unix.MS_RDONLY) | extra
	for _, f := range lockedFlags {
		if uintptr(st.Flags)&f.st != 0 {
			flags |= f.ms
		}
	}
	if err := unix.Mount("", path, "", flags, ""); err != nil {
		return fmt.Errorf("remount %s read-only: %w", path, err)
	}
	return nil
}

// pivot switches into root, detaches the old root and makes / read-only.
func pivot(root string) error {
	old := filepath.Join(root, ".old")
	if err := unix.PivotRoot(root, old); err != nil {
		return fmt.Errorf("pivot_root: %w", err)
	}
	if err := unix.Chdir("/"); err != nil {
		return err
	}
	if err := unix.Unmount("/.old", unix.MNT_DETACH); err != nil {
		return fmt.Errorf("detach old root: %w", err)
	}
	if err := os.Remove("/.old"); err != nil {
		return err
	}
	return remountRO("/", 0)
}
