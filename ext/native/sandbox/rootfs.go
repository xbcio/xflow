package sandbox

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// hostLibPaths are the host paths mounted read-only in RootFSHostLibs mode.
var hostLibPaths = []string{"/usr", "/lib", "/lib64", "/etc/ld.so.cache", "/etc/ssl/certs"}

// reservedRoot are top-level names the sandbox owns; a RootFSDir directory
// cannot shadow them.
var reservedRoot = map[string]bool{"app": true, "tmp": true, "proc": true, "dev": true, ".old": true}

type mountKind int

const (
	kindDir mountKind = iota
	kindFile
	kindSymlink
)

// mountEntry is one read-only entry of the guest root.
type mountEntry struct {
	Src    string // host path (unused for symlinks)
	Dst    string // absolute path inside the new root
	Kind   mountKind
	Target string // symlink target, kindSymlink only
}

// rootFS is the slice of the filesystem planRootFS needs, so it can be tested.
type rootFS interface {
	Lstat(string) (fs.FileInfo, error)
	ReadDir(string) ([]fs.DirEntry, error)
	Readlink(string) (string, error)
}

type osRootFS struct{}

func (osRootFS) Lstat(p string) (fs.FileInfo, error)     { return os.Lstat(p) }
func (osRootFS) ReadDir(p string) ([]fs.DirEntry, error) { return os.ReadDir(p) }
func (osRootFS) Readlink(p string) (string, error)       { return os.Readlink(p) }

// planRootFS lists the read-only entries to place in the new root for a mode.
// Missing host paths are skipped in host-libs mode and are an error in dir
// mode only when the directory itself is unreadable.
func planRootFS(mode RootFSMode, dir string, fsys rootFS) ([]mountEntry, error) {
	switch mode {
	case RootFSNone:
		return nil, nil
	case RootFSHostLibs:
		var out []mountEntry
		for _, p := range hostLibPaths {
			e, ok, err := planEntry(fsys, p, p)
			if err != nil {
				return nil, err
			}
			if ok {
				out = append(out, e)
			}
		}
		return out, nil
	case RootFSDir:
		ents, err := fsys.ReadDir(dir)
		if err != nil {
			return nil, fmt.Errorf("read rootfs dir: %w", err)
		}
		var out []mountEntry
		for _, de := range ents {
			if reservedRoot[de.Name()] {
				continue
			}
			e, ok, err := planEntry(fsys, filepath.Join(dir, de.Name()), "/"+de.Name())
			if err != nil {
				return nil, err
			}
			if ok {
				out = append(out, e)
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("unknown rootfs mode %q", mode)
}

func planEntry(fsys rootFS, src, dst string) (mountEntry, bool, error) {
	fi, err := fsys.Lstat(src)
	if err != nil {
		if os.IsNotExist(err) {
			return mountEntry{}, false, nil
		}
		return mountEntry{}, false, err
	}
	switch {
	case fi.Mode()&fs.ModeSymlink != 0:
		t, err := fsys.Readlink(src)
		if err != nil {
			return mountEntry{}, false, err
		}
		return mountEntry{Dst: dst, Kind: kindSymlink, Target: t}, true, nil
	case fi.IsDir():
		return mountEntry{Src: src, Dst: dst, Kind: kindDir}, true, nil
	default:
		return mountEntry{Src: src, Dst: dst, Kind: kindFile}, true, nil
	}
}
