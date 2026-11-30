package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xbcio/xflow/store/objectstore"
)

// MaxArtifactBytes caps a single raw artifact at 16 MiB. The authoritative SQL
// store persists artifact bytes as base64 in LONGTEXT, so the largest artifact
// encodes to 22,369,624 bytes. Deployments must set max_allowed_packet to at
// least 32 MiB to accommodate the encoded value and protocol overhead.
const MaxArtifactBytes = 16 << 20

// MaxLargeArtifactBytes caps an artifact written through PutStream. Only the
// streaming path (chunked storage) may exceed MaxArtifactBytes; Put and Open
// keep the 16 MiB ceiling.
const MaxLargeArtifactBytes = 512 << 20

// ArtifactChunkBytes is the raw size of one stored chunk of a large artifact.
// Base64-encoded it is about 5.6 MiB, comfortably inside a 32 MiB
// max_allowed_packet.
const ArtifactChunkBytes = 4 << 20

// MaxVersionBytes caps a version at the width of the version column
// (db/xflow_schema.sql:99, VARCHAR(64)). Enforcing it here rather than letting
// MySQL truncate matters because uk_identity includes version: a truncated
// value is a *different identity* than the caller asked for, bound silently.
const MaxVersionBytes = 64

// reservedVersionPrefix is what DefaultVersion emits. A caller-supplied version
// must not start with it — a hand-typed "sha256-deadbeef1234" is unrelated to
// any digest, and an operator scanning a list has no way to tell it apart from
// a system-generated one. Reserving the prefix keeps it meaning exactly one thing.
const reservedVersionPrefix = "sha256-"

var (
	// ErrArtifactTooLarge is returned when content exceeds MaxArtifactBytes.
	ErrArtifactTooLarge = errors.New("store: artifact exceeds size limit")

	// ErrInvalidFilename is returned when a filename is not a bare base name.
	// Rejecting rather than silently sanitizing is deliberate: a caller that
	// passed a path wants to find out, not to have it quietly rewritten.
	ErrInvalidFilename = errors.New("store: invalid artifact filename")

	// ErrInvalidVersion is returned when a caller-supplied version is not a legal
	// version string. Like ErrInvalidFilename it rejects rather than sanitizes: a
	// caller whose version was quietly rewritten would bind an identity it never
	// asked for, and uk_identity would then hold a name nobody can reproduce.
	ErrInvalidVersion = errors.New("store: invalid artifact version")

	// ErrVersionConflict is returned when (namespace, filename, version) already
	// resolves to different content. A version binding is immutable once made —
	// the Docker "tag moved under me" failure mode is not reproduced here.
	ErrVersionConflict = errors.New("store: artifact version already bound to different content")

	// ErrDigestMismatch is returned by Open when the bytes a backend served do
	// not hash to the digest they were addressed by. It is a permanent
	// condition, not a transient one: the read is content-addressed, so
	// retrying the same digest against the same backend can only produce the
	// same wrong bytes.
	ErrDigestMismatch = errors.New("store: artifact content does not match its digest")

	// ErrArtifactSizeMismatch is returned by PutStream when the declared size
	// differs from the number of bytes the reader produced.
	ErrArtifactSizeMismatch = errors.New("store: artifact size does not match the declared size")
)

// ArtifactRef is the small descriptor that travels through node parameters,
// Graph snapshots and TaskLeases. It never carries bytes.
type ArtifactRef struct {
	// Digest is "sha256:<hex>" — the only addressing key, and by construction
	// also the version identity of the bytes.
	Digest string
	Size   int64
	// Filename is the original base name from upload. Purely descriptive:
	// addressing is entirely by Digest, and no filesystem path is ever derived
	// from this field. It is the only untrusted input in this design.
	Filename string
}

// ArtifactMeta is the naming information supplied at upload time.
type ArtifactMeta struct {
	// Filename must be a bare base name; see ValidateFilename.
	Filename string
	// Version defaults to DefaultVersion(digest) when empty.
	Version string
	// Namespace is the server-issued isolation scope and participates in the identity unique key.
	Namespace string
	// ContentType is advisory. Empty means "infer from the Filename suffix",
	// falling back to application/octet-stream.
	ContentType string
	// Kind and Arch describe what the bytes are, recorded on the identity row.
	// Kind is "native" for an uploaded ELF binary and empty otherwise; Arch is
	// its GOARCH-style architecture ("amd64" or "arm64") and is set only with
	// Kind native. The server derives both from the validated upload, so a
	// client cannot assert them.
	Kind string
	Arch string
}

// ArtifactIdentity is one (namespace, filename, version) -> digest binding.
type ArtifactIdentity struct {
	Namespace   string
	Filename    string
	Version     string
	Digest      string
	ContentType string
	// Kind and Arch mirror ArtifactMeta. Re-binding an existing triple to the
	// same digest is a no-op, so the attributes of the first binding stand.
	Kind string
	Arch string
}

// ArtifactAttrs is what an index records about the bytes behind a digest.
type ArtifactAttrs struct {
	Kind string
	Arch string
}

// ArtifactAttrIndex is the optional capability of an ArtifactIndex that can
// answer what a digest is within a namespace. The server uses it at workflow
// admission to resolve an xflow.native node's binary architecture without
// reading the binary.
type ArtifactAttrIndex interface {
	// LookupAttrs reports the attributes recorded for digest among the
	// identity rows of namespace. found is false when namespace has no row for
	// digest. When rows disagree (the same bytes bound once as a script and once
	// as native), the native row wins.
	LookupAttrs(ctx context.Context, namespace, digest string) (attrs ArtifactAttrs, found bool, err error)
}

// ArtifactVersion is one identity row as read back: the binding plus when it
// was made. It embeds the write shape rather than restating its fields —
// Bind takes an ArtifactIdentity and never sees CreatedAt.
type ArtifactVersion struct {
	ArtifactIdentity
	// CreatedAt is when this identity row was inserted, and it is the ordering
	// key for "latest". It is a property of the binding, not of the bytes: the
	// same digest can be bound under many versions at many times.
	CreatedAt time.Time
}

// ArtifactIndex is the identity layer: namespace-scoped names pointing at
// content-addressed bytes. It is separate from objectstore.Store because the
// two layers answer different questions — the object store deduplicates bytes
// globally and therefore cannot be namespace-aware, while the index is exactly
// what makes namespace authorization possible without breaking that
// deduplication.
//
// Only the authoritative (server-side) store has an index. A runner-side
// ArtifactStore resolves purely by digest and carries a nil index.
type ArtifactIndex interface {
	// Bind records that (namespace, filename, version) refers to id.Digest.
	// Re-binding the same triple to the same digest is a no-op success;
	// re-binding it to different content returns ErrVersionConflict.
	Bind(ctx context.Context, id ArtifactIdentity) error

	// HasReference reports whether digest is referenced by any identity row in
	// namespace. This is the authorization predicate for artifact retrieval.
	HasReference(ctx context.Context, namespace, digest string) (bool, error)

	// CountReferences returns how many identity rows point at digest across all
	// namespaces. Used for operator-facing reference reporting; there is no
	// automatic garbage collection.
	CountReferences(ctx context.Context, digest string) (int64, error)

	// ListLatestVersions returns, for each distinct filename in namespace, the
	// single most recently created identity row — the "what is in the library"
	// view.
	//
	// It deliberately does not answer "what is deployed": that lives in supply
	// content, not here, and the two diverge as a matter of course (uploaded but
	// not published; published but a runner has not converged yet). A page that
	// shows this list under a heading like "in effect" would be lying.
	//
	// namespace is a required scope, not an optional filter: it is matched
	// exactly, so the empty string selects only rows literally stored with an
	// empty namespace and never acts as a wildcard.
	ListLatestVersions(ctx context.Context, namespace string, opts ListOptions) ([]*ArtifactVersion, error)

	// ListVersions returns every identity row for one (namespace, filename),
	// most recently created first. Same namespace rule as ListLatestVersions.
	ListVersions(ctx context.Context, namespace, filename string, opts ListOptions) ([]*ArtifactVersion, error)
}

// ArtifactStore adds "content-addressed and immutable" semantics on top of any
// objectstore.Store. It is a concrete type rather than an interface because
// there is only one possible behaviour; everything that varies lives in the
// backend below it.
type ArtifactStore struct {
	objects objectstore.Store
	index   ArtifactIndex
}

// NewArtifactStore builds an authoritative store: bytes in objects, names in
// index. index may be nil, which yields a digest-only store — Open and Stat
// work, Put refuses to record a name, and there is no authorization predicate.
// That is the correct shape for a runner-side cache.
func NewArtifactStore(objects objectstore.Store, index ArtifactIndex) *ArtifactStore {
	return &ArtifactStore{objects: objects, index: index}
}

// Put stores content and, when an index is present, binds meta's name to it.
//
// It takes []byte rather than an io.Reader, deliberately breaking symmetry with
// objectstore.PutObject: the digest must be computed by this layer from the
// complete content, so a caller is structurally unable to supply its own digest
// and thus unable to claim a hash that does not match the bytes. Streaming would
// require either a temp file or after-the-fact verification, and the 16 MiB
// ceiling already bounds the memory cost.
func (s *ArtifactStore) Put(ctx context.Context, content []byte, meta ArtifactMeta) (ArtifactRef, error) {
	if int64(len(content)) > MaxArtifactBytes {
		return ArtifactRef{}, fmt.Errorf("%w: %d > %d", ErrArtifactTooLarge, len(content), int64(MaxArtifactBytes))
	}
	name, err := ValidateFilename(meta.Filename)
	if err != nil {
		return ArtifactRef{}, err
	}
	// Validated here, before any bytes are written: a version rejected further
	// down (at Bind) would leave the blob already in the object store, an orphan
	// the caller never learns about and nothing ever collects — store/objectstore
	// has no delete path by design (objectstore.go:79-83).
	//
	// The empty case is NOT validated: it is filled in from DefaultVersion below,
	// whose output deliberately carries the prefix ValidateVersion reserves.
	if meta.Version != "" {
		if _, err := ValidateVersion(meta.Version); err != nil {
			return ArtifactRef{}, err
		}
	}

	digest := ContentHash(content)
	ref := ArtifactRef{Digest: digest, Size: int64(len(content)), Filename: name}

	contentType := meta.ContentType
	if contentType == "" {
		contentType = inferContentType(name)
	}

	// IfNoneMatch: identical bytes already stored means there is nothing to
	// write. Deduplication is the expected outcome, not an error.
	_, err = s.objects.PutObject(ctx, ObjectKeyForDigest(digest), bytes.NewReader(content), ref.Size, objectstore.PutOptions{
		ContentType: contentType,
		Metadata:    map[string]string{"filename": name},
		IfNoneMatch: true,
	})
	if err != nil && !errors.Is(err, objectstore.ErrPreconditionFailed) {
		return ArtifactRef{}, err
	}
	return s.bindIdentity(ctx, ref, meta, name, contentType)
}

// bindIdentity records (namespace, filename, version) -> ref.Digest when an
// index is present. Shared by Put and PutStream so both bind identically.
func (s *ArtifactStore) bindIdentity(ctx context.Context, ref ArtifactRef, meta ArtifactMeta, name, contentType string) (ArtifactRef, error) {
	if s.index == nil {
		return ref, nil
	}
	version := meta.Version
	if version == "" {
		// Validated by the caller when non-empty. This branch must NOT
		// validate its own output: DefaultVersion emits "sha256-<hex[:12]>",
		// exactly the prefix ValidateVersion reserves, so a validation here
		// would reject every Put that omits a version — which today is every
		// non-test caller (sdk/xflow/artifact_resolve.go:117-120).
		version = DefaultVersion(ref.Digest)
	}
	if err := s.index.Bind(ctx, ArtifactIdentity{
		Namespace:   meta.Namespace,
		Filename:    name,
		Version:     version,
		Digest:      ref.Digest,
		ContentType: contentType,
		Kind:        meta.Kind,
		Arch:        meta.Arch,
	}); err != nil {
		return ArtifactRef{}, err
	}
	return ref, nil
}

// PutStream stores up to MaxLargeArtifactBytes read from r. size is the
// declared byte count, or -1 when unknown. Validation, deduplication and
// identity binding are those of Put; in particular the digest is computed here
// from the bytes actually read, so a caller still cannot name a digest.
//
// Staging approach. The object key is derived from the digest, which is only
// known after the last byte. So r is first spooled to a temporary file while
// being hashed (memory stays at one copy buffer), and only then written to the
// backend under its final, digest-derived key by re-reading the file. Compared
// with staging chunks in the backend under an upload id, this keeps every
// backend-side write idempotent and content-addressed: no upload-id table, no
// rename or garbage collection of staged rows, and a retry of the same content
// simply rewrites the same keys. The price is local disk of up to
// MaxLargeArtifactBytes in os.TempDir() (set TMPDIR to relocate it) and one
// extra sequential read of the file.
//
// Failure model. Nothing is visible until the backend's commit step (for
// ChunkedPutter backends, the final blob row). If r fails, ctx is cancelled, or
// the backend errors, no artifact becomes fetchable and no identity is bound.
// Chunks a failed attempt already wrote are invisible orphans keyed by the
// final digest; a retry of the same content overwrites them chunk by chunk, and
// they are not otherwise collected (there is no GC in this store by design).
func (s *ArtifactStore) PutStream(ctx context.Context, r io.Reader, size int64, meta ArtifactMeta) (ArtifactRef, error) {
	name, err := ValidateFilename(meta.Filename)
	if err != nil {
		return ArtifactRef{}, err
	}
	if meta.Version != "" {
		if _, err := ValidateVersion(meta.Version); err != nil {
			return ArtifactRef{}, err
		}
	}
	if size > MaxLargeArtifactBytes {
		return ArtifactRef{}, fmt.Errorf("%w: declared %d > %d", ErrArtifactTooLarge, size, int64(MaxLargeArtifactBytes))
	}

	tmp, err := os.CreateTemp("", "xflow-artifact-*")
	if err != nil {
		return ArtifactRef{}, fmt.Errorf("store: create spool file: %w", err)
	}
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}()

	h := sha256.New()
	// One byte past the ceiling, so a body of exactly the maximum passes and
	// only a larger one is rejected, whatever size the caller declared.
	n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(&ctxReader{ctx: ctx, r: r}, MaxLargeArtifactBytes+1))
	if err != nil {
		return ArtifactRef{}, fmt.Errorf("store: spool artifact: %w", err)
	}
	if n > MaxLargeArtifactBytes {
		return ArtifactRef{}, fmt.Errorf("%w: body is larger than %d", ErrArtifactTooLarge, int64(MaxLargeArtifactBytes))
	}
	if size >= 0 && n != size {
		return ArtifactRef{}, fmt.Errorf("%w: declared %d, read %d", ErrArtifactSizeMismatch, size, n)
	}
	digest := "sha256:" + hex.EncodeToString(h.Sum(nil))
	ref := ArtifactRef{Digest: digest, Size: n, Filename: name}

	contentType := meta.ContentType
	if contentType == "" {
		contentType = inferContentType(name)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return ArtifactRef{}, fmt.Errorf("store: rewind spool file: %w", err)
	}

	opts := objectstore.PutOptions{
		ContentType: contentType,
		Metadata:    map[string]string{"filename": name},
		IfNoneMatch: true,
	}
	key := ObjectKeyForDigest(digest)
	if cp, ok := s.objects.(objectstore.ChunkedPutter); ok {
		_, err = cp.PutObjectChunked(ctx, key, tmp, n, ArtifactChunkBytes, opts)
	} else {
		_, err = s.objects.PutObject(ctx, key, tmp, n, opts)
	}
	if err != nil && !errors.Is(err, objectstore.ErrPreconditionFailed) {
		return ArtifactRef{}, err
	}
	return s.bindIdentity(ctx, ref, meta, name, contentType)
}

// Fetch streams the artifact for digest into w and verifies the digest once the
// last byte has been written. It never holds the whole object in memory, and
// works for both inline (<= MaxArtifactBytes) and chunked artifacts.
//
// Bytes reach w before they can be verified: when Fetch returns any error,
// including ErrDigestMismatch, the caller must discard what it already wrote
// (delete the temp file, abort the response). This is the streaming counterpart
// of Open's buffer-then-verify, with the same guarantee that a successful return
// means the bytes hash to digest.
func (s *ArtifactStore) Fetch(ctx context.Context, digest string, w io.Writer) (ArtifactRef, error) {
	if err := ValidateDigest(digest); err != nil {
		return ArtifactRef{}, err
	}
	// Raise the backend read ceiling to the large-artifact limit for this call
	// only: Open keeps the 16 MiB default, so wasm/script artifacts do not.
	body, obj, err := s.objects.GetObject(objectstore.WithMaxObjectBytes(ctx, MaxLargeArtifactBytes), ObjectKeyForDigest(digest))
	if err != nil {
		if errors.Is(err, objectstore.ErrDigestMismatch) {
			return ArtifactRef{}, fmt.Errorf("%w: %v", ErrDigestMismatch, err)
		}
		return ArtifactRef{}, err
	}
	defer func() { _ = body.Close() }()

	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, h), io.LimitReader(&ctxReader{ctx: ctx, r: body}, MaxLargeArtifactBytes+1))
	if err != nil {
		return ArtifactRef{}, fmt.Errorf("store: read artifact %s: %w", digest, err)
	}
	if n > MaxLargeArtifactBytes {
		return ArtifactRef{}, fmt.Errorf("%w: %s is larger than %d", ErrArtifactTooLarge, digest, int64(MaxLargeArtifactBytes))
	}
	if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != digest {
		return ArtifactRef{}, fmt.Errorf("%w: %s resolved to content hashing %s", ErrDigestMismatch, digest, got)
	}
	ref := refFromObject(digest, obj)
	ref.Size = n
	return ref, nil
}

// ctxReader fails reads once ctx is done, so a stalled or abandoned upload or
// download stops at the next Read instead of running to completion.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// Open returns the content for digest. The caller closes the reader.
//
// The bytes are hashed and compared against digest before any of them are
// handed back — Put computes the digest from the complete content so that a
// caller cannot claim a hash that does not match its bytes, and this is the
// read-side half of that same guarantee. Without it the digest is only a name:
// ValidateDigest checks the shape of the requested string, objectstore derives
// Object.ETag by parsing the digest back out of the key, and nothing anywhere
// recomputes it. The runner resolves a script node's artifact_digest through
// here and feeds the result straight to the wasm compiler, so the digest is the
// only thing binding a workflow definition to the code that actually runs.
//
// The cost is one sha256 over at most MaxArtifactBytes, once per call. That is
// not the hot path: node/internal/code/script memoises resolved artifact bytes
// per (namespace, digest, language), so a runner hashes each module once per
// process, not once per message.
//
// Verification requires the whole body, so Open buffers rather than streams.
// Every backend already does: sqlstore reads and decodes the base64 LONGTEXT
// content into memory, objectstore.ReadThrough buffers the origin response to
// write it through to cache, and MaxArtifactBytes bounds all of it at 16 MiB.
func (s *ArtifactStore) Open(ctx context.Context, digest string) (io.ReadCloser, ArtifactRef, error) {
	if err := ValidateDigest(digest); err != nil {
		return nil, ArtifactRef{}, err
	}
	body, obj, err := s.objects.GetObject(ctx, ObjectKeyForDigest(digest))
	if err != nil {
		return nil, ArtifactRef{}, err
	}
	defer func() { _ = body.Close() }()

	// One byte past the ceiling, so content of exactly MaxArtifactBytes — which
	// Put admits — reads through cleanly and only a larger body is rejected.
	content, err := io.ReadAll(io.LimitReader(body, MaxArtifactBytes+1))
	if err != nil {
		return nil, ArtifactRef{}, fmt.Errorf("store: read artifact %s: %w", digest, err)
	}
	if int64(len(content)) > MaxArtifactBytes {
		return nil, ArtifactRef{}, fmt.Errorf("%w: %s is larger than %d", ErrArtifactTooLarge, digest, int64(MaxArtifactBytes))
	}
	if got := ContentHash(content); got != digest {
		// Name both digests so an operator can tell "the backend lost my bytes"
		// from "the backend has someone else's bytes", and never echo the
		// content: it is source or a compiled module, and this error is logged.
		return nil, ArtifactRef{}, fmt.Errorf("%w: %s resolved to content hashing %s", ErrDigestMismatch, digest, got)
	}

	ref := refFromObject(digest, obj)
	// The bytes are now known authentic, so their count is the authoritative
	// size regardless of what the backend reported (HTTPStore, for one, reports
	// -1 for a chunked response).
	ref.Size = int64(len(content))
	return io.NopCloser(bytes.NewReader(content)), ref, nil
}

// Stat returns metadata for digest without reading the content.
func (s *ArtifactStore) Stat(ctx context.Context, digest string) (ArtifactRef, error) {
	if err := ValidateDigest(digest); err != nil {
		return ArtifactRef{}, err
	}
	obj, err := s.objects.HeadObject(ctx, ObjectKeyForDigest(digest))
	if err != nil {
		return ArtifactRef{}, err
	}
	return refFromObject(digest, obj), nil
}

// LookupAttrs reports the kind and architecture recorded for digest in
// namespace. supported is false when the store's index cannot answer (no index,
// or one without ArtifactAttrIndex), which a caller must treat as "unknown",
// never as "not native".
func (s *ArtifactStore) LookupAttrs(ctx context.Context, namespace, digest string) (attrs ArtifactAttrs, found, supported bool, err error) {
	ai, ok := s.index.(ArtifactAttrIndex)
	if !ok {
		return ArtifactAttrs{}, false, false, nil
	}
	if err := ValidateDigest(digest); err != nil {
		return ArtifactAttrs{}, false, true, err
	}
	attrs, found, err = ai.LookupAttrs(ctx, namespace, digest)
	return attrs, found, true, err
}

// HasReference reports whether namespace may read digest. A store with no index
// has no authorization layer and answers false — failing closed.
func (s *ArtifactStore) HasReference(ctx context.Context, namespace, digest string) (bool, error) {
	if s.index == nil {
		return false, nil
	}
	if err := ValidateDigest(digest); err != nil {
		return false, err
	}
	return s.index.HasReference(ctx, namespace, digest)
}

func refFromObject(digest string, obj *objectstore.Object) ArtifactRef {
	ref := ArtifactRef{Digest: digest}
	if obj != nil {
		ref.Size = obj.Size
		ref.Filename = obj.Metadata["filename"]
	}
	return ref
}

// ObjectKeyForDigest maps a digest to its object key, sharding two levels deep
// the way git objects and most content-addressed stores do, so no single
// directory or index prefix accumulates millions of entries.
//
//	sha256:abcdef... -> artifacts/sha256/ab/cd/abcdef...
//
// The key derives solely from the digest. Filename never participates, which is
// why even a filename validation bypass could not influence file placement.
func ObjectKeyForDigest(digest string) string {
	alg, hex, ok := strings.Cut(digest, ":")
	if !ok || len(hex) < 4 {
		// ValidateDigest gates every caller; this branch keeps the function
		// total rather than panicking on a value that cannot reach it.
		return "artifacts/invalid/" + digest
	}
	return "artifacts/" + alg + "/" + hex[0:2] + "/" + hex[2:4] + "/" + hex
}

// DefaultVersion is the version assigned when the caller supplies none. It is a
// pure function of the digest, so publishing the same file twice produces the
// same identity row rather than a second one.
func DefaultVersion(digest string) string {
	_, hex, ok := strings.Cut(digest, ":")
	if !ok || len(hex) < 12 {
		return "sha256-unknown"
	}
	return "sha256-" + hex[:12]
}

// ValidateDigest accepts only the canonical "sha256:<64 lowercase hex>" form.
// Retrieval keys are derived from this value, so anything else is rejected
// before it can reach a backend.
func ValidateDigest(digest string) error {
	const prefix = "sha256:"
	hex, ok := strings.CutPrefix(digest, prefix)
	if !ok || len(hex) != 64 {
		return fmt.Errorf("store: invalid artifact digest %q: want sha256:<64 hex>", digest)
	}
	for i := 0; i < len(hex); i++ {
		c := hex[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return fmt.Errorf("store: invalid artifact digest %q: non-hex character", digest)
		}
	}
	return nil
}

// ValidateFilename accepts only a bare base name and returns it unchanged.
//
// It rejects rather than sanitizes so that a caller passing "build/tagger.wasm"
// learns about it instead of silently getting "tagger.wasm". Backslash is
// rejected explicitly: filepath.Base on Linux does not treat it as a separator,
// so a Windows-style path would otherwise pass through as one long "name".
func ValidateFilename(name string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("%w: empty", ErrInvalidFilename)
	}
	if len(name) > 255 {
		return "", fmt.Errorf("%w: longer than 255 bytes", ErrInvalidFilename)
	}
	if strings.ContainsAny(name, "\x00\\") {
		return "", fmt.Errorf("%w: %q contains a NUL or backslash", ErrInvalidFilename, name)
	}
	if name == "." || name == ".." {
		return "", fmt.Errorf("%w: %q is a directory reference", ErrInvalidFilename, name)
	}
	if filepath.Base(name) != name {
		return "", fmt.Errorf("%w: %q is not a bare base name", ErrInvalidFilename, name)
	}
	return name, nil
}

// ValidateVersion accepts a caller-supplied version and returns it unchanged.
//
// The version answers "which source built these bytes"; the digest already
// answers "which bytes". Cross-compilation is not reproducible, so nothing can
// recover a source revision from content — the version string is the only
// carrier. That is why '+' is admitted: it is semver's build-metadata
// separator, and the commit is the segment after it ("v1.4.0+g8f3a2c1").
//
// The charset is a whitelist, so whitespace anywhere — leading, trailing or
// interior — is already rejected by it and needs no separate rule.
//
// This is one layer of defence for rendering, NOT a substitute for it. The
// version is displayed beside the filename, and ValidateFilename admits every
// HTML-significant character — angle brackets, both quote forms, ampersand —
// because it guards path safety, not HTML safety. Any page showing either
// value must escape it regardless of this function.
func ValidateVersion(version string) (string, error) {
	if version == "" {
		return "", fmt.Errorf("%w: empty", ErrInvalidVersion)
	}
	if len(version) > MaxVersionBytes {
		return "", fmt.Errorf("%w: longer than %d bytes", ErrInvalidVersion, MaxVersionBytes)
	}
	for i := 0; i < len(version); i++ {
		c := version[i]
		ok := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '+' || c == '-'
		if !ok {
			// Echoing the whole value is safe and useful here: it is a short
			// caller-supplied name, never artifact content.
			return "", fmt.Errorf("%w: %q has a character outside [A-Za-z0-9._+-]", ErrInvalidVersion, version)
		}
	}
	// Case-insensitive: what this blocks is visual impersonation, and
	// "SHA256-" reads the same as "sha256-" to someone scanning a list.
	if strings.HasPrefix(strings.ToLower(version), reservedVersionPrefix) {
		return "", fmt.Errorf("%w: %q uses the %q prefix reserved for system-generated versions",
			ErrInvalidVersion, version, reservedVersionPrefix)
	}
	return version, nil
}

// inferContentType guesses a MIME type from the filename suffix. The value is
// advisory only — nothing in the platform interprets artifact content.
func inferContentType(name string) string {
	if ct := mime.TypeByExtension(filepath.Ext(name)); ct != "" {
		return ct
	}
	switch strings.ToLower(filepath.Ext(name)) {
	case ".wasm":
		return "application/wasm"
	case ".js", ".mjs":
		return "text/javascript"
	case ".py":
		return "text/x-python"
	}
	return "application/octet-stream"
}
