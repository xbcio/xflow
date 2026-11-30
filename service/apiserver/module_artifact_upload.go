package apiserver

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"time"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
)

// Artifact upload kinds accepted by POST /v1/artifacts.
const (
	ArtifactKindScript = "script"
	ArtifactKindNative = "native"
)

// ArtifactValidator inspects the first bytes of an upload before anything is
// stored. head holds up to artifactValidatorHeadBytes bytes (fewer for a short
// upload). A non-nil error rejects the upload with 422 and its message is
// returned to the caller, so it must not carry paths or other internals.
//
// apiserver does not know what a native binary is: the host supplies the check
// per kind (ArtifactValidators in Config), and cmd/server wires the ELF check
// from ext/native. A kind with no validator accepts any bytes, except native,
// which is refused outright when none is configured (see handleArtifactUpload).
type ArtifactValidator func(head []byte) error

const (
	// artifactValidatorHeadBytes is how much of an upload a validator sees.
	artifactValidatorHeadBytes = 64 << 10

	// artifactUploadIdleTimeout and artifactUploadMaxDuration replace the HTTP
	// server's 30 s ReadTimeout/WriteTimeout for this route only. Those apply to
	// the whole body, so a 512 MiB upload would be cut off below ~18 MB/s. The
	// read deadline is instead pushed out on every read (a stalled client is cut
	// after the idle timeout, a progressing one is not), bounded overall by the
	// max duration so a trickling client cannot hold a slot forever. Every other
	// route keeps the server-wide timeouts.
	artifactUploadIdleTimeout = 60 * time.Second
	artifactUploadMaxDuration = 30 * time.Minute

	// maxConcurrentNativeUploads bounds in-flight large uploads: each one spools
	// up to 512 MiB to local temporary storage while it hashes. Beyond the
	// bound a request is refused with a retryable 503 rather than queued.
	maxConcurrentNativeUploads = 4
)

// uploadSlots admits at most maxConcurrentNativeUploads large uploads at once.
var uploadSlots = make(chan struct{}, maxConcurrentNativeUploads)

// artifactUploadKind returns the kind a POST /v1/artifacts request asks for.
// An absent kind means script.
func artifactUploadKind(r *http.Request) string {
	if k := r.URL.Query().Get("kind"); k != "" {
		return k
	}
	return ArtifactKindScript
}

// artifactUploadLimit is the per-kind size ceiling: 512 MiB for native, the
// 16 MiB artifact limit for everything else.
func artifactUploadLimit(kind string) int64 {
	if kind == ArtifactKindNative {
		return store.MaxLargeArtifactBytes
	}
	return store.MaxArtifactBytes
}

// artifactUploadResponse is the data payload of a successful upload.
type artifactUploadResponse struct {
	Digest   string `json:"digest"`
	Size     int64  `json:"size"`
	Filename string `json:"filename"`
	Version  string `json:"version"`
	Kind     string `json:"kind"`
	Arch     string `json:"arch,omitempty"`
}

// handleArtifactUpload serves POST /v1/artifacts. It is reached only through
// authzWrapResolved, which has already authenticated the caller and checked
// artifact.write (kind=script) or artifact.native.write (kind=native).
//
// The namespace the artifact is bound to is the authenticated principal's,
// read from the request context where authzWrap put it. Nothing in the query or
// body can name another one: there is no namespace parameter, and the
// X-Xflow-Namespace header that lets a runner narrow a READ is not consulted
// here.
//
// script uploads go through ArtifactStore.Put, the same path the SDK publishes
// through, so the stored shape is identical to an in-process publish. The body
// is read under a 16 MiB bound, so the whole-buffer cost is the same as Put's
// everywhere else. native uploads go through PutStream, which spools to disk
// and never holds more than one chunk in memory.
func (m *artifactModule) handleArtifactUpload(w http.ResponseWriter, r *http.Request) {
	kind := artifactUploadKind(r)
	if kind != ArtifactKindScript && kind != ArtifactKindNative {
		writeFail(w, r, http.StatusBadRequest, "invalid_artifact_kind", "kind must be script or native")
		return
	}
	limit := artifactUploadLimit(kind)

	// FromContext returns the principal's namespace, or the default namespace
	// for a principal that has none; the read path resolves the same way, so what
	// is bound here is what a read of the same principal finds.
	ns := string(namespace.FromContext(r.Context()))

	if ct := r.Header.Get("Content-Type"); ct != "" {
		if mt, _, err := mime.ParseMediaType(ct); err != nil || mt != "application/octet-stream" {
			writeFail(w, r, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/octet-stream")
			return
		}
	}

	q := r.URL.Query()
	filename, err := store.ValidateFilename(q.Get("filename"))
	if err != nil {
		writeFail(w, r, http.StatusBadRequest, "invalid_filename", "filename must be a bare file name")
		return
	}
	version := q.Get("version")
	if version != "" {
		if _, err := store.ValidateVersion(version); err != nil {
			writeFail(w, r, http.StatusBadRequest, "invalid_version", "invalid version")
			return
		}
	}

	// Cheapest rejection first: a declared length over the ceiling is refused
	// before a single body byte is read or a slot is taken.
	if r.ContentLength > limit {
		writeFail(w, r, http.StatusRequestEntityTooLarge, "artifact_too_large", "artifact exceeds the size limit for this kind")
		return
	}
	if r.ContentLength == 0 {
		writeFail(w, r, http.StatusBadRequest, "empty_artifact", "artifact body is empty")
		return
	}

	validate := m.validators[kind]
	if kind == ArtifactKindNative && validate == nil {
		// Fail closed: with no validator the upload would store arbitrary bytes
		// that runners later execute.
		writeFail(w, r, http.StatusNotImplemented, "artifact_kind_unavailable", "native artifacts are not enabled on this server")
		return
	}

	if kind == ArtifactKindNative {
		select {
		case uploadSlots <- struct{}{}:
			defer func() { <-uploadSlots }()
		default:
			writeFail(w, r, http.StatusServiceUnavailable, "server_overloaded", "too many uploads in progress")
			return
		}
	}

	// The hard limit: MaxBytesReader errors once more than limit bytes are read
	// (covers a chunked body, or one longer than it declared) and tells the
	// server to close the connection.
	body := io.Reader(http.MaxBytesReader(w, r.Body, limit))
	body = newUploadDeadlineReader(w, body)

	var head []byte
	if validate != nil {
		head = make([]byte, artifactValidatorHeadBytes)
		n, rerr := io.ReadFull(body, head)
		if rerr != nil && !errors.Is(rerr, io.EOF) && !errors.Is(rerr, io.ErrUnexpectedEOF) {
			m.writeUploadReadError(w, r, rerr)
			return
		}
		head = head[:n]
		if n == 0 {
			writeFail(w, r, http.StatusBadRequest, "empty_artifact", "artifact body is empty")
			return
		}
		if verr := validate(head); verr != nil {
			writeFail(w, r, http.StatusUnprocessableEntity, "artifact_invalid", verr.Error())
			return
		}
		body = io.MultiReader(bytes.NewReader(head), body)
	}

	meta := store.ArtifactMeta{Filename: filename, Version: version, Namespace: ns}
	if kind == ArtifactKindNative {
		// The validator accepted the header, so the machine field is one of the
		// supported architectures. Recorded server-side, never taken from the
		// client: workflow admission trusts it to route the binary to a runner
		// that can execute it.
		meta.Kind = ArtifactKindNative
		meta.Arch = elfHeaderArch(head)
		if meta.Arch == "" {
			writeFail(w, r, http.StatusUnprocessableEntity, "artifact_invalid", "unsupported ELF architecture")
			return
		}
	}
	var ref store.ArtifactRef
	if kind == ArtifactKindNative {
		ref, err = m.artifacts.PutStream(r.Context(), body, r.ContentLength, meta)
	} else {
		var content []byte
		content, err = io.ReadAll(body)
		if err == nil {
			if len(content) == 0 {
				writeFail(w, r, http.StatusBadRequest, "empty_artifact", "artifact body is empty")
				return
			}
			if r.ContentLength >= 0 && int64(len(content)) != r.ContentLength {
				writeFail(w, r, http.StatusBadRequest, "size_mismatch", "body length does not match Content-Length")
				return
			}
			ref, err = m.artifacts.Put(r.Context(), content, meta)
		}
	}
	if err != nil {
		m.writeUploadError(w, r, err)
		return
	}

	if version == "" {
		version = store.DefaultVersion(ref.Digest)
	}
	writeData(w, r, http.StatusCreated, artifactUploadResponse{
		Digest: ref.Digest, Size: ref.Size, Filename: ref.Filename, Version: version, Kind: kind, Arch: meta.Arch,
	})
}

// elfHeaderArch returns the GOARCH-style architecture of an ELF header's
// e_machine field (little-endian, at offset 18), or "" for anything else.
// ext/native validated the header already; this only reads the one field the
// router needs, because apiserver must not import ext/native.
func elfHeaderArch(head []byte) string {
	if len(head) < 20 {
		return ""
	}
	switch binary.LittleEndian.Uint16(head[18:20]) {
	case 62: // EM_X86_64
		return "amd64"
	case 183: // EM_AARCH64
		return "arm64"
	}
	return ""
}

// writeUploadReadError maps a failure while reading the request body.
func (m *artifactModule) writeUploadReadError(w http.ResponseWriter, r *http.Request, err error) {
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig):
		writeFail(w, r, http.StatusRequestEntityTooLarge, "artifact_too_large", "artifact exceeds the size limit for this kind")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeFail(w, r, http.StatusRequestTimeout, "request_timeout", "upload was interrupted or timed out")
	default:
		// A dropped connection or a stalled client past its read deadline. The
		// transport error text is not returned: it can carry addresses.
		writeFail(w, r, http.StatusBadRequest, "upload_failed", "the request body could not be read")
	}
}

// writeUploadError maps a failure from the store. Backend errors are logged
// server-side and answered with a generic 500: they can carry SQL, driver text
// and file paths.
func (m *artifactModule) writeUploadError(w http.ResponseWriter, r *http.Request, err error) {
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig), errors.Is(err, store.ErrArtifactTooLarge):
		writeFail(w, r, http.StatusRequestEntityTooLarge, "artifact_too_large", "artifact exceeds the size limit for this kind")
	case errors.Is(err, store.ErrArtifactSizeMismatch):
		writeFail(w, r, http.StatusBadRequest, "size_mismatch", "body length does not match Content-Length")
	case errors.Is(err, store.ErrVersionConflict):
		writeFail(w, r, http.StatusConflict, "version_conflict", "this version is already bound to different content")
	case errors.Is(err, store.ErrInvalidFilename):
		writeFail(w, r, http.StatusBadRequest, "invalid_filename", "filename must be a bare file name")
	case errors.Is(err, store.ErrInvalidVersion):
		writeFail(w, r, http.StatusBadRequest, "invalid_version", "invalid version")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeFail(w, r, http.StatusRequestTimeout, "request_timeout", "upload was interrupted or timed out")
	default:
		if isBodyReadError(err) {
			writeFail(w, r, http.StatusBadRequest, "upload_failed", "the request body could not be read")
			return
		}
		log.Printf("apiserver: artifact upload failed: %v", err)
		writeFail(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

// isBodyReadError reports whether err came from reading the client's body
// (a reset connection, a deadline) rather than from the store.
func isBodyReadError(err error) bool {
	var re *uploadReadError
	return errors.As(err, &re)
}

// uploadReadError tags errors from the request body so they are not mistaken
// for storage failures.
type uploadReadError struct{ err error }

func (e *uploadReadError) Error() string { return e.err.Error() }
func (e *uploadReadError) Unwrap() error { return e.err }

// uploadDeadlineReader extends the connection's read deadline on every Read, so
// the idle timeout applies between reads instead of the server's fixed
// whole-request ReadTimeout. It also lifts the server WriteTimeout, which would
// otherwise expire during a long upload before the response is written.
type uploadDeadlineReader struct {
	r    io.Reader
	rc   *http.ResponseController
	hard time.Time
}

func newUploadDeadlineReader(w http.ResponseWriter, r io.Reader) *uploadDeadlineReader {
	u := &uploadDeadlineReader{r: r, rc: http.NewResponseController(w), hard: time.Now().Add(artifactUploadMaxDuration)}
	// Errors are ignored: a writer that cannot set deadlines (a test recorder)
	// just keeps the server-wide ones.
	_ = u.rc.SetWriteDeadline(u.hard.Add(time.Minute))
	return u
}

func (u *uploadDeadlineReader) Read(p []byte) (int, error) {
	deadline := time.Now().Add(artifactUploadIdleTimeout)
	if deadline.After(u.hard) {
		deadline = u.hard
	}
	_ = u.rc.SetReadDeadline(deadline)
	n, err := u.r.Read(p)
	if err != nil && err != io.EOF {
		var tooBig *http.MaxBytesError
		if !errors.As(err, &tooBig) {
			err = &uploadReadError{err}
		}
	}
	return n, err
}
