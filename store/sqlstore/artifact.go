package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/objectstore"
)

// compile-time interface assertions
var (
	_ objectstore.Store         = (*artifactBlobRepo)(nil)
	_ objectstore.ChunkedPutter = (*artifactBlobRepo)(nil)
	_ store.ArtifactIndex       = (*artifactIndexRepo)(nil)
	_ store.ArtifactAttrIndex   = (*artifactIndexRepo)(nil)
)

// ---------------------------------------------------------------------------
// artifactBlobRepo implements objectstore.Store against xflow_artifact_blobs.
// ---------------------------------------------------------------------------

type artifactBlobRepo struct {
	db *gorm.DB
}

// digestFromKey recovers the canonical "sha256:<hex>" digest from an object key
// like "artifacts/sha256/ab/cd/abcdef...", which is the shape
// store.ObjectKeyForDigest produces. The algorithm is the second segment and the
// full hex is the last; the two sharding segments in between are redundant with
// the hex prefix and are not consulted.
//
// A key this repo did not generate yields a digest that matches no row, so the
// caller sees store.ErrNotFound. That is the right outcome: this layer stores
// bytes and must not be the place that decides what a valid digest looks like
// (store.ValidateDigest owns that, above).
func digestFromKey(key string) string {
	parts := strings.Split(key, "/")
	if len(parts) < 3 {
		return key
	}
	return parts[1] + ":" + parts[len(parts)-1]
}

func (r *artifactBlobRepo) PutObject(ctx context.Context, key string, body io.Reader, size int64, opts objectstore.PutOptions) (*objectstore.Object, error) {
	content, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("put artifact blob: read body: %w", err)
	}
	// size is the caller's claim; content is the truth. Storing an unverified
	// claim would put a size in the column that a later HeadObject reports and
	// the runner-side cache validates against — a mismatch there would look like
	// corruption in the retrieval path rather than a bad write here.
	if int64(len(content)) != size {
		return nil, fmt.Errorf("put artifact blob %q: body is %d bytes, caller declared %d", key, len(content), size)
	}
	if int64(len(content)) > store.MaxArtifactBytes {
		return nil, fmt.Errorf("put artifact blob %q: %d bytes exceeds %d limit", key, len(content), int64(store.MaxArtifactBytes))
	}

	digest := digestFromKey(key)

	row := dbArtifactBlob{
		ContentHash: digest,
		Content:     b64Bytes(content),
		SizeBytes:   uint64(size),
	}

	if opts.IfNoneMatch {
		// INSERT ... ON DUPLICATE KEY UPDATE (no-op update) avoids rewriting
		// the at-cap base64-encoded content column when the row already exists. RowsAffected == 0 means
		// the row existed — signal deduplication via ErrPreconditionFailed.
		result := r.db.WithContext(ctx).
			Clauses(clause.OnConflict{DoNothing: true}).
			Create(&row)
		if result.Error != nil {
			return nil, fmt.Errorf("put artifact blob %q: %w", digest, result.Error)
		}
		if result.RowsAffected == 0 {
			return &objectstore.Object{
				Key:  key,
				Size: size,
				ETag: digest,
			}, objectstore.ErrPreconditionFailed
		}
	} else {
		if err := r.db.WithContext(ctx).Create(&row).Error; err != nil {
			return nil, fmt.Errorf("put artifact blob %q: %w", digest, err)
		}
	}

	return &objectstore.Object{
		Key:          key,
		Size:         size,
		ETag:         digest,
		LastModified: time.Now(),
	}, nil
}

func (r *artifactBlobRepo) GetObject(ctx context.Context, key string) (io.ReadCloser, *objectstore.Object, error) {
	digest := digestFromKey(key)
	var row dbArtifactBlob
	err := r.db.WithContext(ctx).
		Where("content_hash = ?", digest).
		First(&row).Error
	if err != nil {
		return nil, nil, wrapBlobErr(fmt.Sprintf("get artifact blob %q", digest), err)
	}
	obj := &objectstore.Object{
		Key:          key,
		Size:         int64(row.SizeBytes),
		ETag:         row.ContentHash,
		LastModified: row.CreatedAt,
	}
	if row.ChunkCount > 0 {
		return &chunkReader{ctx: ctx, db: r.db, digest: digest, count: row.ChunkCount}, obj, nil
	}
	return io.NopCloser(bytes.NewReader([]byte(row.Content))), obj, nil
}

// dbArtifactChunkWrite is the write-side shape of xflow_artifact_chunks: the
// same table as dbArtifactChunk but with Content as an already-encoded string
// and no b64Bytes encoding step (PutObjectChunked encodes into a reused buffer
// and passes one owned string). It must be a typed model, not a map: GORM cannot
// parse a map and formats it into an error message, which copies the whole
// chunk value twice per insert.
type dbArtifactChunkWrite struct {
	ContentHash string `gorm:"column:content_hash;primaryKey"`
	Seq         int    `gorm:"column:seq;primaryKey;autoIncrement:false"`
	Content     string `gorm:"column:content"`
	SizeBytes   uint64 `gorm:"column:size_bytes"`
}

func (dbArtifactChunkWrite) TableName() string { return "xflow_artifact_chunks" }

// chunkReader streams a chunked artifact, loading exactly one chunk at a time
// (never a SELECT over all chunks), so memory is bounded by one chunk whatever
// the object size. A missing or wrong-sized chunk is an error rather than a
// short read: the blob row promised chunk_count chunks.
type chunkReader struct {
	ctx    context.Context
	db     *gorm.DB
	digest string
	count  int
	next   int
	// buf is the decode target, allocated once and reused for every chunk;
	// cur is the not yet consumed tail of the chunk last decoded into it.
	buf []byte
	cur []byte
}

func (c *chunkReader) Read(p []byte) (int, error) {
	for len(c.cur) == 0 {
		if c.next >= c.count {
			return 0, io.EOF
		}
		if err := c.loadChunk(); err != nil {
			return 0, err
		}
	}
	n := copy(p, c.cur)
	c.cur = c.cur[n:]
	return n, nil
}

// loadChunk reads chunk c.next and decodes it straight into c.buf. The base64
// text is scanned as sql.RawBytes, which borrows the driver's row buffer and is
// valid only until the next rows.Next or rows.Close. It is fully consumed by the
// Decode below, before either runs (Close is deferred to function exit), so
// nothing retains it. So there is no string or []byte copy of the ~5.6 MiB
// encoded value and no fresh decode buffer per chunk: the only per-chunk
// allocation on the read side is the driver's own packet buffer.
func (c *chunkReader) loadChunk() error {
	rows, err := c.db.WithContext(c.ctx).
		Raw("SELECT content, size_bytes FROM xflow_artifact_chunks WHERE content_hash = ? AND seq = ?", c.digest, c.next).
		Rows()
	if err != nil {
		return fmt.Errorf("artifact %s: read chunk %d: %w", c.digest, c.next, err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return fmt.Errorf("artifact %s: read chunk %d: %w", c.digest, c.next, err)
		}
		return fmt.Errorf("artifact %s: chunk %d of %d is missing", c.digest, c.next, c.count)
	}
	var enc sql.RawBytes
	var recorded uint64
	if err := rows.Scan(&enc, &recorded); err != nil {
		return fmt.Errorf("artifact %s: read chunk %d: %w", c.digest, c.next, err)
	}
	if need := base64.StdEncoding.DecodedLen(len(enc)); cap(c.buf) < need {
		c.buf = make([]byte, need)
	}
	n, err := base64.StdEncoding.Decode(c.buf[:cap(c.buf)], enc)
	if err != nil {
		// Never echo the value: it is artifact content.
		return fmt.Errorf("artifact %s: chunk %d is not valid base64: %w", c.digest, c.next, err)
	}
	if uint64(n) != recorded {
		return fmt.Errorf("artifact %s: chunk %d holds %d bytes, recorded %d", c.digest, c.next, n, recorded)
	}
	c.cur = c.buf[:n]
	c.next++
	return nil
}

func (c *chunkReader) Close() error { return nil }

// PutObjectChunked stores body as rows of xflow_artifact_chunks and then, last,
// the xflow_artifact_blobs row with chunk_count = N. That blob row is the commit
// point: GetObject/HeadObject find nothing before it exists.
//
// Chunks are upserted, so a retry after a failed or cancelled attempt overwrites
// whatever orphan chunks the earlier attempt left for the same digest. Orphans
// are never deleted on failure: a concurrent upload of the same digest may be
// using the same rows, and a delete here could pull chunks out from under a row
// that is about to commit. Before committing, the stored chunk count and total
// bytes are checked against what this call wrote.
func (r *artifactBlobRepo) PutObjectChunked(ctx context.Context, key string, body io.Reader, size int64, chunkSize int, opts objectstore.PutOptions) (*objectstore.Object, error) {
	digest := digestFromKey(key)
	if chunkSize <= 0 {
		return nil, fmt.Errorf("put artifact blob %q: chunk size must be positive", digest)
	}
	if size < 0 || size > store.MaxLargeArtifactBytes {
		return nil, fmt.Errorf("put artifact blob %q: size %d outside 0..%d", digest, size, int64(store.MaxLargeArtifactBytes))
	}
	if opts.IfNoneMatch {
		if _, err := r.HeadObject(ctx, key); err == nil {
			return &objectstore.Object{Key: key, Size: size, ETag: digest}, objectstore.ErrPreconditionFailed
		} else if !errors.Is(err, objectstore.ErrNotFound) {
			return nil, err
		}
	}

	// buf and enc are allocated once and reused for every chunk. Content gets an
	// owned string copy of the encoded bytes (string(enc[:m])): GORM and the
	// driver document no guarantee about how long they keep an argument, so a
	// string aliasing enc could be read after the next chunk overwrote it and
	// silently store the wrong bytes.
	buf := make([]byte, chunkSize)
	enc := make([]byte, base64.StdEncoding.EncodedLen(chunkSize))
	var total int64
	seq := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, err := io.ReadFull(body, buf)
		if n > 0 {
			m := base64.StdEncoding.EncodedLen(n)
			base64.StdEncoding.Encode(enc[:m], buf[:n])
			werr := r.db.WithContext(ctx).Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "content_hash"}, {Name: "seq"}},
				DoUpdates: clause.AssignmentColumns([]string{"content", "size_bytes"}),
			}).Create(&dbArtifactChunkWrite{
				ContentHash: digest,
				Seq:         seq,
				Content:     string(enc[:m]),
				SizeBytes:   uint64(n),
			}).Error
			if werr != nil {
				return nil, fmt.Errorf("put artifact chunk %q#%d: %w", digest, seq, werr)
			}
			total += int64(n)
			seq++
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("put artifact blob %q: read body: %w", digest, err)
		}
	}
	if total != size {
		return nil, fmt.Errorf("put artifact blob %q: body is %d bytes, caller declared %d", digest, total, size)
	}

	// An empty object has no chunks and is committed as an inline row.
	row := dbArtifactBlob{ContentHash: digest, SizeBytes: uint64(size), ChunkCount: seq}
	var existed bool
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var stored struct {
			N int64
			S int64
		}
		if err := tx.Model(&dbArtifactChunk{}).
			Select("COUNT(*) AS n, COALESCE(SUM(size_bytes), 0) AS s").
			Where("content_hash = ? AND seq < ?", digest, seq).
			Scan(&stored).Error; err != nil {
			return err
		}
		if stored.N != int64(seq) || stored.S != size {
			return fmt.Errorf("stored chunks (%d, %d bytes) do not match written (%d, %d bytes)", stored.N, stored.S, seq, size)
		}
		res := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row)
		if res.Error != nil {
			return res.Error
		}
		existed = res.RowsAffected == 0
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("commit artifact blob %q: %w", digest, err)
	}
	obj := &objectstore.Object{Key: key, Size: size, ETag: digest, LastModified: time.Now()}
	if existed && opts.IfNoneMatch {
		return obj, objectstore.ErrPreconditionFailed
	}
	return obj, nil
}

func (r *artifactBlobRepo) HeadObject(ctx context.Context, key string) (*objectstore.Object, error) {
	digest := digestFromKey(key)
	var row dbArtifactBlob
	// Explicitly select only metadata columns — NEVER the content column.
	// This is a hard requirement: HeadObject must not pull the multi-MiB content column.
	err := r.db.WithContext(ctx).
		Select("content_hash", "size_bytes", "created_at").
		Where("content_hash = ?", digest).
		First(&row).Error
	if err != nil {
		return nil, wrapBlobErr(fmt.Sprintf("head artifact blob %q", digest), err)
	}
	return &objectstore.Object{
		Key:          key,
		Size:         int64(row.SizeBytes),
		ETag:         row.ContentHash,
		LastModified: row.CreatedAt,
	}, nil
}

// wrapBlobErr is wrapDBErr's counterpart for the blob repo. It maps a missing
// row to objectstore.ErrNotFound rather than store.ErrNotFound: what this repo
// implements is objectstore.Store, and a composition like objectstore.ReadThrough
// distinguishes "cache miss" from "backend broken" against that sentinel without
// knowing which backend it holds. Returning the store-level sentinel here would
// make a MySQL miss indistinguishable from a real failure to such a caller.
func wrapBlobErr(op string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return fmt.Errorf("%s: %w", op, objectstore.ErrNotFound)
	}
	return fmt.Errorf("%s: %w", op, err)
}

// ---------------------------------------------------------------------------
// artifactIndexRepo implements store.ArtifactIndex against xflow_artifacts.
// ---------------------------------------------------------------------------

type artifactIndexRepo struct {
	db *gorm.DB
}

// Bind records an identity binding. Same triple + same digest is idempotent;
// same triple + different digest returns ErrVersionConflict.
func (r *artifactIndexRepo) Bind(ctx context.Context, id store.ArtifactIdentity) error {
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var cur dbArtifact
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("namespace = ? AND filename = ? AND version = ?", id.Namespace, id.Filename, id.Version).
			First(&cur).Error

		if errors.Is(err, gorm.ErrRecordNotFound) {
			// No existing row — insert. The row lock above cannot guard a row
			// that does not exist yet, so two concurrent binds of the same
			// triple both reach here; uk_identity is what actually serializes
			// them, and the loser surfaces as a duplicate-key error rather than
			// a silent second row.
			row := dbArtifact{
				Namespace:   id.Namespace,
				Filename:    id.Filename,
				Version:     id.Version,
				ContentHash: id.Digest,
				ContentType: id.ContentType,
				Kind:        id.Kind,
				Arch:        id.Arch,
			}
			return tx.Create(&row).Error
		}
		if err != nil {
			return err
		}

		// Row exists. A version binding is immutable: the same triple may only
		// ever name the same bytes.
		if cur.ContentHash != id.Digest {
			return store.ErrVersionConflict
		}
		// Idempotent: same triple, same digest — nothing to do.
		return nil
	})

	// Return ErrVersionConflict unwrapped so callers can match the sentinel
	// without wrapDBErr's operation prefix (mirrors PutSupply's handling of
	// ErrRevisionConflict).
	if errors.Is(err, store.ErrVersionConflict) {
		return err
	}
	return wrapDBErr("bind artifact identity", err)
}

// LookupAttrs implements store.ArtifactAttrIndex: the kind and arch recorded
// for digest among namespace's identity rows, preferring a native row.
func (r *artifactIndexRepo) LookupAttrs(ctx context.Context, namespace, digest string) (store.ArtifactAttrs, bool, error) {
	var rows []dbArtifact
	err := r.db.WithContext(ctx).
		Model(&dbArtifact{}).
		Select("kind", "arch").
		Where("namespace = ? AND content_hash = ?", namespace, digest).
		Order("(kind = 'native') DESC, id ASC").
		Limit(1).
		Find(&rows).Error
	if err != nil {
		return store.ArtifactAttrs{}, false, wrapDBErr("lookup artifact attrs", err)
	}
	if len(rows) == 0 {
		return store.ArtifactAttrs{}, false, nil
	}
	return store.ArtifactAttrs{Kind: rows[0].Kind, Arch: rows[0].Arch}, true, nil
}

// HasReference reports whether digest is referenced by any identity row in
// namespace. This is the authorization predicate for artifact retrieval, so it
// runs on the hot path of every runner fetch: LIMIT 1 against idx_content_hash
// rather than COUNT(*), which would scan every matching row to answer a
// yes/no question.
func (r *artifactIndexRepo) HasReference(ctx context.Context, namespace, digest string) (bool, error) {
	// A pointer target distinguishes "no row" (stays nil) from "row with value
	// 0"; scanning into a bare int would rely on the zero value meaning absent.
	var found *int
	err := r.db.WithContext(ctx).
		Raw("SELECT 1 FROM xflow_artifacts WHERE namespace = ? AND content_hash = ? LIMIT 1", namespace, digest).
		Scan(&found).Error
	if err != nil {
		return false, wrapDBErr("has artifact reference", err)
	}
	return found != nil, nil
}

// CountReferences returns how many identity rows point at digest across all
// namespaces.
func (r *artifactIndexRepo) CountReferences(ctx context.Context, digest string) (int64, error) {
	var count int64
	err := r.db.WithContext(ctx).
		Model(&dbArtifact{}).
		Where("content_hash = ?", digest).
		Count(&count).Error
	if err != nil {
		return 0, wrapDBErr("count artifact references", err)
	}
	return count, nil
}

// latestRowPredicate is the group-wise maximum: keep the row that is newest for
// its own (namespace, filename).
//
// It is a correlated subquery rather than a window function on purpose —
// nothing else in this tree uses ROW_NUMBER(), and taking a hard MySQL 8.0
// dependency for one ops-page query is not a trade worth making. Both the outer
// scan and the subquery are served by uk_identity (namespace, filename,
// version) — EXPLAIN FORMAT=JSON reports an index lookup on each side, neither
// of them covering: the projection pulls content_hash, content_type and
// created_at, none of which uk_identity carries.
//
// The `id DESC` tiebreak is load-bearing, not decoration. created_at is
// DATETIME(3) and GORM stamps it client-side (autoCreateTime:milli), so two
// versions bound within the same millisecond compare equal — without the
// tiebreak "the latest" has no answer and the page flips between them across
// refreshes.
//
// The outer row is referenced by table name because GORM's Model() emits no
// alias; the inner one is aliased `y` so the two are distinguishable.
const latestRowPredicate = `id = (
	SELECT y.id FROM xflow_artifacts y
	WHERE y.namespace = xflow_artifacts.namespace AND y.filename = xflow_artifacts.filename
	ORDER BY y.created_at DESC, y.id DESC LIMIT 1
)`

// ListLatestVersions returns the newest identity row per filename in namespace.
//
// namespace is matched exactly and is never a wildcard — an empty string here
// selects only rows literally stored with an empty namespace. Treating it as
// "all namespaces" would be a horizontal privilege escalation, which is why the
// scope is a plain equality predicate exactly as in HasReference above.
func (r *artifactIndexRepo) ListLatestVersions(ctx context.Context, namespace string, opts store.ListOptions) ([]*store.ArtifactVersion, error) {
	var ds []*dbArtifact
	q := r.db.WithContext(ctx).
		Model(&dbArtifact{}).
		Where("namespace = ?", namespace).
		Where(latestRowPredicate).
		Order("filename, id")
	err := applyPagination(q, opts).Find(&ds).Error
	if err := wrapDBErr(fmt.Sprintf("list latest artifact versions in %q", namespace), err); err != nil {
		return nil, err
	}
	return fromDBArtifacts(ds), nil
}

// ListVersions returns every version of one file, most recent first. Same
// namespace rule as ListLatestVersions.
func (r *artifactIndexRepo) ListVersions(ctx context.Context, namespace, filename string, opts store.ListOptions) ([]*store.ArtifactVersion, error) {
	var ds []*dbArtifact
	q := r.db.WithContext(ctx).
		Model(&dbArtifact{}).
		Where("namespace = ? AND filename = ?", namespace, filename).
		Order("created_at DESC, id DESC")
	err := applyPagination(q, opts).Find(&ds).Error
	if err := wrapDBErr(fmt.Sprintf("list artifact versions %q/%q", namespace, filename), err); err != nil {
		return nil, err
	}
	return fromDBArtifacts(ds), nil
}

func fromDBArtifacts(ds []*dbArtifact) []*store.ArtifactVersion {
	out := make([]*store.ArtifactVersion, 0, len(ds))
	for _, d := range ds {
		out = append(out, &store.ArtifactVersion{
			ArtifactIdentity: store.ArtifactIdentity{
				Namespace:   d.Namespace,
				Filename:    d.Filename,
				Version:     d.Version,
				Digest:      d.ContentHash,
				ContentType: d.ContentType,
				Kind:        d.Kind,
				Arch:        d.Arch,
			},
			CreatedAt: d.CreatedAt,
		})
	}
	return out
}
