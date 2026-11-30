package native

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const digestPrefix = "sha256:"

var errDigestMismatch = errors.New("native: artifact bytes do not match digest")

// parseDigest returns the lowercase hex of a sha256:<hex> digest.
func parseDigest(digest string) (string, bool) {
	if !strings.HasPrefix(digest, digestPrefix) {
		return "", false
	}
	h := digest[len(digestPrefix):]
	if len(h) != 64 {
		return "", false
	}
	for _, c := range h {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return "", false
		}
	}
	return h, true
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// materialize makes data available at cacheDir/native/<hex> with mode 0500 and
// returns that path. An existing file whose content hashes to hexDigest is
// reused. Otherwise the bytes are written to a temp file, fsynced, re-read to
// confirm the digest, and renamed into place.
func materialize(cacheDir, hexDigest string, data []byte) (string, error) {
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != hexDigest {
		return "", errDigestMismatch
	}
	dir := filepath.Join(cacheDir, "native")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create cache dir: %w", err)
	}
	final := filepath.Join(dir, hexDigest)

	if info, err := os.Lstat(final); err == nil {
		if info.Mode().IsRegular() && info.Mode().Perm() == 0o500 {
			if got, err := fileSHA256(final); err == nil && got == hexDigest {
				return final, nil
			}
		}
		// Present but wrong mode or content: replaced by the rename below.
	}

	tmp, err := os.CreateTemp(dir, ".tmp-"+hexDigest[:8]+"-")
	if err != nil {
		return "", fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }
	if _, err := io.Copy(tmp, bytes.NewReader(data)); err != nil {
		tmp.Close()
		cleanup()
		return "", fmt.Errorf("write artifact: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		cleanup()
		return "", fmt.Errorf("fsync artifact: %w", err)
	}
	if err := tmp.Chmod(0o500); err != nil {
		tmp.Close()
		cleanup()
		return "", fmt.Errorf("chmod artifact: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return "", fmt.Errorf("close artifact: %w", err)
	}
	got, err := fileSHA256(tmpPath)
	if err != nil {
		cleanup()
		return "", fmt.Errorf("re-read artifact: %w", err)
	}
	if got != hexDigest {
		cleanup()
		return "", errDigestMismatch
	}
	if err := os.Rename(tmpPath, final); err != nil {
		cleanup()
		return "", fmt.Errorf("install artifact: %w", err)
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
	return final, nil
}

// materializeStream installs the artifact at cacheDir/native/<hex> by streaming
// it: fill writes the bytes (typically Input.ArtifactStream) straight into a
// temp file while they are hashed, so the binary is never held in memory.
// validate runs on the finished temp file (ELF and architecture checks) before
// anything is installed. The temp file is fsynced, chmodded 0500 and renamed
// into place only when the digest matches and validate passes; on any failure
// it is removed and nothing is installed.
func materializeStream(cacheDir, hexDigest string, fill func(io.Writer) error, validate func(*os.File) error) (string, error) {
	dir := filepath.Join(cacheDir, "native")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create cache dir: %w", err)
	}
	final := filepath.Join(dir, hexDigest)

	tmp, err := os.CreateTemp(dir, ".tmp-"+hexDigest[:8]+"-")
	if err != nil {
		return "", fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	installed := false
	defer func() {
		if !installed {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	h := sha256.New()
	if err := fill(io.MultiWriter(tmp, h)); err != nil {
		return "", err
	}
	if hex.EncodeToString(h.Sum(nil)) != hexDigest {
		return "", errDigestMismatch
	}
	if validate != nil {
		if err := validate(tmp); err != nil {
			return "", err
		}
	}
	if err := tmp.Sync(); err != nil {
		return "", fmt.Errorf("fsync artifact: %w", err)
	}
	if err := tmp.Chmod(0o500); err != nil {
		return "", fmt.Errorf("chmod artifact: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("close artifact: %w", err)
	}
	if err := os.Rename(tmpPath, final); err != nil {
		return "", fmt.Errorf("install artifact: %w", err)
	}
	installed = true
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
	return final, nil
}

// cachedFileOK reports whether final is a regular 0500 file whose content
// hashes to hexDigest and which validate accepts. Re-hashing a large binary on
// every call would cost more than running many guests, so a successful check is
// remembered (keyed by size and mtime) in stamps and repeated only when the file
// changes on disk.
func cachedFileOK(final, hexDigest string, stamps *sync.Map, validate func(*os.File) error) bool {
	info, err := os.Lstat(final)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o500 {
		return false
	}
	stamp := fileStamp{size: info.Size(), mtime: info.ModTime().UnixNano()}
	if v, ok := stamps.Load(final); ok && v.(fileStamp) == stamp {
		return true
	}
	f, err := os.Open(final)
	if err != nil {
		return false
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil || hex.EncodeToString(h.Sum(nil)) != hexDigest {
		return false
	}
	if validate != nil && validate(f) != nil {
		return false
	}
	stamps.Store(final, stamp)
	return true
}

type fileStamp struct {
	size  int64
	mtime int64
}
