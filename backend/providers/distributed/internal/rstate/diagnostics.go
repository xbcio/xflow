package rstate

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// rstate implements the optional engine.DiagnosticSnapshotStore capability.
// The two payload families live in dedicated per-node keys (nodeInputKey /
// nodeHistoryKey), never in nodeMetaKey: node metadata is read with HGetAll on
// every dispatch and commit, and these payloads are bounded at 32 KiB each.

var _ engine.DiagnosticSnapshotStore = (*Store)(nil)

// appendNodeAttemptLua appends one JSON attempt to a bounded JSON array in a
// single key. It is a Lua script rather than GET+SET so concurrent attempts for
// the same node cannot lose an append or write a truncated array. cjson is safe
// here because every member comes from the engine's own JSON encoding.
//
// KEYS[1] = node history key
// ARGV[1] = one attempt summary, JSON
// ARGV[2] = max retained attempts
// ARGV[3] = max serialized bytes
// ARGV[4] = ttl seconds
var appendNodeAttemptLua = redis.NewScript(`
local raw = redis.call('GET', KEYS[1])
local list = {}
if raw then
    local ok, decoded = pcall(cjson.decode, raw)
    if ok and type(decoded) == 'table' then
        list = decoded
    end
end
table.insert(list, cjson.decode(ARGV[1]))
local maxAttempts = tonumber(ARGV[2])
while #list > maxAttempts do
    table.remove(list, 1)
end
local maxBytes = tonumber(ARGV[3])
local encoded = cjson.encode(list)
while #encoded > maxBytes and #list > 0 do
    table.remove(list, 1)
    encoded = cjson.encode(list)
end
if #list == 0 then
    return ''
end
redis.call('SET', KEYS[1], encoded, 'EX', tonumber(ARGV[4]))
return encoded
`)

func (s *Store) SaveNodeInput(ctx context.Context, id types.ExecutionID, name string, input map[string]any) error {
	if name == "" {
		return nil
	}
	exists, err := s.rdb.Exists(ctx, execKey(namespace.FromContext(ctx), id, "status")).Result()
	if err != nil {
		return fmt.Errorf("save node input %q/%q: %w", id, name, err)
	}
	if exists == 0 {
		// Never create execution-scoped diagnostics for an execution nothing
		// created: a status key is what makes an execution exist to a reader.
		return nil
	}
	clean := engine.BoundResolvedInput(engine.SanitizeResolvedInput(input))
	encoded, err := json.Marshal(clean)
	if err != nil {
		return fmt.Errorf("marshal node input %q/%q: %w", id, name, err)
	}
	t := namespace.FromContext(ctx)
	if err := s.rdb.Set(ctx, nodeInputKey(t, id, name), string(encoded), s.getExecTTL(ctx, id)).Err(); err != nil {
		return fmt.Errorf("save node input %q/%q: %w", id, name, err)
	}
	return nil
}

func (s *Store) AppendNodeAttempt(ctx context.Context, id types.ExecutionID, name string, attempt engine.NodeAttemptSummary) error {
	if name == "" {
		return nil
	}
	exists, err := s.rdb.Exists(ctx, execKey(namespace.FromContext(ctx), id, "status")).Result()
	if err != nil {
		return fmt.Errorf("append node attempt %q/%q: %w", id, name, err)
	}
	if exists == 0 {
		return nil
	}
	encoded, err := json.Marshal(attempt)
	if err != nil {
		return fmt.Errorf("marshal node attempt %q/%q: %w", id, name, err)
	}
	ttl := s.getExecTTL(ctx, id)
	if ttl <= 0 {
		ttl = DefaultExecTTL
	}
	t := namespace.FromContext(ctx)
	if err := appendNodeAttemptLua.Run(ctx, s.rdb,
		[]string{nodeHistoryKey(t, id, name)},
		string(encoded), engine.MaxDiagnosticAttempts, engine.MaxDiagnosticSnapshotBytes, int(ttl.Seconds()),
	).Err(); err != nil && err != redis.Nil {
		return fmt.Errorf("append node attempt %q/%q: %w", id, name, err)
	}
	return nil
}

func (s *Store) GetNodeInput(ctx context.Context, id types.ExecutionID, name string) (map[string]any, error) {
	if name == "" {
		return nil, nil
	}
	t := namespace.FromContext(ctx)
	raw, err := s.rdb.Get(ctx, nodeInputKey(t, id, name)).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get node input %q/%q: %w", id, name, err)
	}
	var input map[string]any
	if err := json.Unmarshal([]byte(raw), &input); err != nil {
		return nil, fmt.Errorf("decode node input %q/%q: %w", id, name, err)
	}
	// Defense in depth: the capture path sanitized already, but a reader must
	// not trust that every writer in every version did.
	return engine.BoundResolvedInput(engine.SanitizeResolvedInput(input)), nil
}

func (s *Store) GetNodeAttemptHistory(ctx context.Context, id types.ExecutionID, name string) ([]engine.NodeAttemptSummary, error) {
	if name == "" {
		return nil, nil
	}
	t := namespace.FromContext(ctx)
	raw, err := s.rdb.Get(ctx, nodeHistoryKey(t, id, name)).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get node attempt history %q/%q: %w", id, name, err)
	}
	var history []engine.NodeAttemptSummary
	if err := json.Unmarshal([]byte(raw), &history); err != nil {
		return nil, fmt.Errorf("decode node attempt history %q/%q: %w", id, name, err)
	}
	return engine.CapNodeAttemptHistory(history), nil
}

// ListChildExecutions implements engine.ChildExecutionReader. It returns the
// parent's live child index (child execution ids, creation order). A parent
// whose index is absent simply has no live children; it is not an error.
func (s *Store) ListChildExecutions(ctx context.Context, parentID types.ExecutionID) ([]types.ExecutionID, error) {
	if parentID == "" {
		return nil, nil
	}
	t := namespace.FromContext(ctx)
	members, err := s.rdb.ZRange(ctx, childrenKey(t, parentID), 0, -1).Result()
	if err != nil && err != redis.Nil {
		return nil, fmt.Errorf("list child executions %q: %w", parentID, err)
	}
	out := make([]types.ExecutionID, 0, len(members))
	for _, member := range members {
		out = append(out, types.ExecutionID(member))
	}
	return out, nil
}

// indexChildExecution records childID in parentID's live child index. It is a
// dedicated ZADD/EXPIRE, NOT part of any per-child Lua script: the key belongs
// to the parent's {parentID} hash slot while the child's creation script owns
// {childID}, and Redis Cluster refuses a script that spans slots. Called after
// the child's creation transaction commits.
func (s *Store) indexChildExecution(ctx context.Context, parentID, childID types.ExecutionID, createdAt int64) {
	if parentID == "" || childID == "" {
		return
	}
	t := namespace.FromContext(ctx)
	key := childrenKey(t, parentID)
	ttl := s.getExecTTL(ctx, parentID)
	pipe := s.rdb.Pipeline()
	pipe.ZAdd(ctx, key, redis.Z{Score: float64(createdAt), Member: string(childID)})
	if ttl > 0 {
		pipe.Expire(ctx, key, ttl)
	}
	_, _ = pipe.Exec(ctx)
}

// unindexChildExecution removes childID from its parent's live index. Used by
// rollback, where the child must not remain discoverable through a parent that
// never got its row.
func (s *Store) unindexChildExecution(ctx context.Context, parentID, childID types.ExecutionID) {
	if parentID == "" || childID == "" {
		return
	}
	t := namespace.FromContext(ctx)
	_, _ = s.rdb.ZRem(ctx, childrenKey(t, parentID), string(childID)).Result()
}
