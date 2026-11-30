package objectstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"time"
)

// ChunkedPutter is an optional capability of a Store: writing an object too
// large for a single row/request as a sequence of bounded chunks.
//
// Callers discover it with a type assertion, like Deleter. A Store without it
// (FSStore streams to a file already; HTTPStore is read-only) is written with
// plain PutObject.
//
// Contract:
//
//   - body must yield exactly size bytes; fewer or more is an error and
//     nothing becomes visible.
//   - at most one chunk (chunkSize bytes) plus small buffers is held in memory.
//   - the object becomes visible to GetObject/HeadObject only after every
//     chunk is durable. That final commit is a single atomic step and is the
//     only thing that makes the object exist. A failed or cancelled call
//     leaves no visible object; any chunks it did write are invisible
//     orphans and a retry for the same key overwrites them.
//   - opts.IfNoneMatch has PutObject's meaning: an existing object yields
//     ErrPreconditionFailed and no chunk is rewritten.
//   - GetObject on a chunked object streams chunk by chunk and never loads
//     the whole object.
type ChunkedPutter interface {
	PutObjectChunked(ctx context.Context, key string, body io.Reader, size int64, chunkSize int, opts PutOptions) (*Object, error)
}

// MemStore is an in-memory Store with ChunkedPutter, for tests and local use.
// It holds whole objects in memory by nature; it is not for large data in
// production.
type MemStore struct {
	mu      sync.Mutex
	objects map[string]*memObject
}

type memObject struct {
	chunks   [][]byte
	size     int64
	opts     PutOptions
	modified time.Time
}

var (
	_ Store         = (*MemStore)(nil)
	_ ChunkedPutter = (*MemStore)(nil)
)

// NewMemStore returns an empty MemStore.
func NewMemStore() *MemStore { return &MemStore{objects: map[string]*memObject{}} }

func (m *MemStore) put(key string, chunks [][]byte, size int64, opts PutOptions) (*Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if opts.IfNoneMatch {
		if _, ok := m.objects[key]; ok {
			return nil, ErrPreconditionFailed
		}
	}
	o := &memObject{chunks: chunks, size: size, opts: opts, modified: time.Now()}
	m.objects[key] = o
	return o.object(key), nil
}

func (o *memObject) object(key string) *Object {
	meta := make(map[string]string, len(o.opts.Metadata))
	for k, v := range o.opts.Metadata {
		meta[k] = v
	}
	return &Object{Key: key, Size: o.size, ETag: digestFromKey(key), ContentType: o.opts.ContentType, LastModified: o.modified, Metadata: meta}
}

// PutObject implements Store.
func (m *MemStore) PutObject(_ context.Context, key string, body io.Reader, size int64, opts PutOptions) (*Object, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("objectstore/mem: read body: %w", err)
	}
	if int64(len(data)) != size {
		return nil, fmt.Errorf("objectstore/mem: body is %d bytes, caller declared %d", len(data), size)
	}
	return m.put(key, [][]byte{data}, size, opts)
}

// PutObjectChunked implements ChunkedPutter. Chunks are staged in a local slice
// and published by one map assignment, so a failure publishes nothing.
func (m *MemStore) PutObjectChunked(ctx context.Context, key string, body io.Reader, size int64, chunkSize int, opts PutOptions) (*Object, error) {
	if chunkSize <= 0 {
		return nil, fmt.Errorf("objectstore/mem: chunk size must be positive")
	}
	if opts.IfNoneMatch {
		if _, err := m.HeadObject(ctx, key); err == nil {
			return nil, ErrPreconditionFailed
		}
	}
	var chunks [][]byte
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		buf := make([]byte, chunkSize)
		n, err := io.ReadFull(body, buf)
		if n > 0 {
			chunks = append(chunks, buf[:n])
			total += int64(n)
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("objectstore/mem: read body: %w", err)
		}
	}
	if total != size {
		return nil, fmt.Errorf("objectstore/mem: body is %d bytes, caller declared %d", total, size)
	}
	return m.put(key, chunks, size, opts)
}

// GetObject implements Store.
func (m *MemStore) GetObject(_ context.Context, key string) (io.ReadCloser, *Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.objects[key]
	if !ok {
		return nil, nil, fmt.Errorf("objectstore/mem: get %s: %w", key, ErrNotFound)
	}
	readers := make([]io.Reader, len(o.chunks))
	for i, c := range o.chunks {
		readers[i] = bytes.NewReader(c)
	}
	return io.NopCloser(io.MultiReader(readers...)), o.object(key), nil
}

// HeadObject implements Store.
func (m *MemStore) HeadObject(_ context.Context, key string) (*Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("objectstore/mem: head %s: %w", key, ErrNotFound)
	}
	return o.object(key), nil
}

// CorruptForTest flips one byte in chunk seq of key, simulating bit rot.
// It exists so contract tests can exercise read-side verification.
func (m *MemStore) CorruptForTest(key string, seq int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.objects[key]
	if !ok || seq >= len(o.chunks) || len(o.chunks[seq]) == 0 {
		return false
	}
	o.chunks[seq][0] ^= 0xff
	return true
}
