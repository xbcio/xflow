package sandbox

import (
	"io/fs"
	"os"
	"path"
	"reflect"
	"testing"
	"testing/fstest"
	"time"
)

type fakeFS struct {
	files map[string]fstest.MapFile // keyed by absolute path without leading slash
	links map[string]string
	dirs  map[string][]string
}

type fakeInfo struct {
	name string
	mode fs.FileMode
}

func (i fakeInfo) Name() string       { return i.name }
func (i fakeInfo) Size() int64        { return 0 }
func (i fakeInfo) Mode() fs.FileMode  { return i.mode }
func (i fakeInfo) ModTime() time.Time { return time.Time{} }
func (i fakeInfo) IsDir() bool        { return i.mode.IsDir() }
func (i fakeInfo) Sys() any           { return nil }

func (f fakeFS) Lstat(p string) (fs.FileInfo, error) {
	if _, ok := f.links[p]; ok {
		return fakeInfo{path.Base(p), fs.ModeSymlink}, nil
	}
	if _, ok := f.dirs[p]; ok {
		return fakeInfo{path.Base(p), fs.ModeDir}, nil
	}
	if _, ok := f.files[p]; ok {
		return fakeInfo{path.Base(p), 0o644}, nil
	}
	return nil, os.ErrNotExist
}

func (f fakeFS) ReadDir(p string) ([]fs.DirEntry, error) {
	names, ok := f.dirs[p]
	if !ok {
		return nil, os.ErrNotExist
	}
	var out []fs.DirEntry
	for _, n := range names {
		fi, err := f.Lstat(p + "/" + n)
		if err != nil {
			return nil, err
		}
		out = append(out, fs.FileInfoToDirEntry(fi))
	}
	return out, nil
}

func (f fakeFS) Readlink(p string) (string, error) { return f.links[p], nil }

func TestPlanRootFSNone(t *testing.T) {
	got, err := planRootFS(RootFSNone, "", fakeFS{})
	if err != nil || got != nil {
		t.Fatalf("got %v %v", got, err)
	}
}

func TestPlanRootFSHostLibsSkipsMissing(t *testing.T) {
	f := fakeFS{
		dirs:  map[string][]string{"/usr": nil, "/etc/ssl/certs": nil},
		links: map[string]string{"/lib": "usr/lib"},
		files: map[string]fstest.MapFile{"/etc/ld.so.cache": {}},
	}
	got, err := planRootFS(RootFSHostLibs, "", f)
	if err != nil {
		t.Fatal(err)
	}
	want := []mountEntry{
		{Src: "/usr", Dst: "/usr", Kind: kindDir},
		{Dst: "/lib", Kind: kindSymlink, Target: "usr/lib"},
		{Src: "/etc/ld.so.cache", Dst: "/etc/ld.so.cache", Kind: kindFile},
		{Src: "/etc/ssl/certs", Dst: "/etc/ssl/certs", Kind: kindDir},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
}

func TestPlanRootFSDirSkipsReserved(t *testing.T) {
	f := fakeFS{
		dirs: map[string][]string{
			"/rootfs":     {"bin", "tmp", "proc", "app", "etc", "dev", "lib"},
			"/rootfs/bin": nil, "/rootfs/tmp": nil, "/rootfs/proc": nil,
			"/rootfs/app": nil, "/rootfs/etc": nil, "/rootfs/dev": nil,
		},
		links: map[string]string{"/rootfs/lib": "usr/lib"},
	}
	got, err := planRootFS(RootFSDir, "/rootfs", f)
	if err != nil {
		t.Fatal(err)
	}
	want := []mountEntry{
		{Src: "/rootfs/bin", Dst: "/bin", Kind: kindDir},
		{Src: "/rootfs/etc", Dst: "/etc", Kind: kindDir},
		{Dst: "/lib", Kind: kindSymlink, Target: "usr/lib"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
	if _, err := planRootFS(RootFSDir, "/missing", f); err == nil {
		t.Fatal("unreadable dir accepted")
	}
}
