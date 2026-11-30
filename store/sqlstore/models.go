package sqlstore

import (
	"database/sql/driver"
	"encoding/base64"
	"fmt"
	"time"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// b64Bytes is a []byte persisted as base64 text.
//
// The columns behind it are LONGTEXT, not a blob type: the deployment's schema
// review rejects blob columns outright. Encoding happens at the database/sql
// boundary via driver.Valuer/sql.Scanner so callers keep handling raw bytes.
//
// The backing column MUST be COLLATE utf8mb4_bin. base64 is case-sensitive;
// under a _ci collation two different payloads can compare equal, which would
// silently corrupt any lookup or uniqueness constraint over the column.
type b64Bytes []byte

// Value returns "" rather than nil for empty input: both columns are NOT NULL.
func (b b64Bytes) Value() (driver.Value, error) {
	if len(b) == 0 {
		return "", nil
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

func (b *b64Bytes) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		*b = nil
		return nil
	case string:
		return b.decode(v)
	case []byte:
		return b.decode(string(v))
	default:
		return fmt.Errorf("sqlstore: cannot scan %T into b64Bytes", src)
	}
}

func (b *b64Bytes) decode(s string) error {
	if s == "" {
		*b = nil
		return nil
	}
	raw, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		// Do not include the column value in the error: for xflow_supplies it
		// is ciphertext of something that may be a credential.
		return fmt.Errorf("sqlstore: decode base64 column: %w", err)
	}
	*b = raw
	return nil
}

// jsonBytes is a []byte persisted into a JSON column as text.
//
// A bare []byte cannot be used: database/sql passes every []byte argument as a
// binary value, and MySQL refuses to build a JSON value from a binary-charset
// string. The write fails with
//
//	Error 3144 (22032): Cannot create a JSON value from a string with
//	CHARACTER SET 'binary'.
//
// which is what a deployment running these models against MySQL 8 saw on every
// sink node commit — the one node whose output is always a populated object.
// Returning a string instead makes the driver declare the connection charset
// (utf8mb4), which MySQL accepts for a JSON column. The bytes are already valid
// JSON produced by json.Marshal, so unlike b64Bytes no re-encoding happens.
type jsonBytes []byte

// Value returns nil for empty input, leaving the column NULL exactly as a nil
// []byte did before this type existed.
func (b jsonBytes) Value() (driver.Value, error) {
	if len(b) == 0 {
		return nil, nil
	}
	return string(b), nil
}

func (b *jsonBytes) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		*b = nil
	case string:
		*b = []byte(v)
	case []byte:
		*b = append((*b)[:0], v...)
	default:
		return fmt.Errorf("sqlstore: cannot scan %T into jsonBytes", src)
	}
	return nil
}

// aggregateTime scans the result of an aggregate over a time column, such as
// MIN(created_at). MySQL keeps the column type through the aggregate and the
// driver hands back a time.Time, but SQLite's aggregates carry no declared
// type, so the same value arrives as the text the column was stored as.
// Both shapes scan to the same instant; NULL (no rows) scans to the zero time.
type aggregateTime struct {
	time.Time
}

// aggregateTimeLayouts are the SQL datetime text forms accepted, all read as
// UTC when they carry no zone -- the zone SQLite's date functions assume.
var aggregateTimeLayouts = []string{
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999",
}

// Value lets GORM treat aggregateTime as a scalar column; it is only ever
// scanned, but GORM's schema parser requires both halves.
func (t aggregateTime) Value() (driver.Value, error) {
	if t.IsZero() {
		return nil, nil
	}
	return t.Time, nil
}

func (t *aggregateTime) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		t.Time = time.Time{}
		return nil
	case time.Time:
		t.Time = v
		return nil
	case string:
		return t.parse(v)
	case []byte:
		return t.parse(string(v))
	default:
		return fmt.Errorf("sqlstore: cannot scan %T into aggregateTime", src)
	}
}

func (t *aggregateTime) parse(s string) error {
	for _, layout := range aggregateTimeLayouts {
		if v, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			t.Time = v
			return nil
		}
	}
	return fmt.Errorf("sqlstore: cannot parse %q as an aggregate time", s)
}

// dbSupply is the GORM persistence type for store.SupplyResource.
type dbSupply struct {
	ID          uint64     `gorm:"column:id;primaryKey;autoIncrement"`
	Namespace   string     `gorm:"column:namespace;type:varchar(64);uniqueIndex:uk_ns_name"`
	Name        string     `gorm:"column:name;type:varchar(255);uniqueIndex:uk_ns_name"`
	Content     b64Bytes   `gorm:"column:content;type:LONGTEXT COLLATE utf8mb4_bin;not null"`
	ContentType string     `gorm:"column:content_type;type:varchar(128)"`
	Revision    uint64     `gorm:"column:revision"`
	ContentHash string     `gorm:"column:content_hash;type:varchar(80)"`
	UpdatedBy   string     `gorm:"column:updated_by;type:varchar(255)"`
	LastFetchAt *time.Time `gorm:"column:last_fetch_at"`
	LastError   string     `gorm:"column:last_error;type:varchar(512)"`
	CreatedAt   time.Time  `gorm:"column:created_at;autoCreateTime:milli"`
	UpdatedAt   time.Time  `gorm:"column:updated_at;autoUpdateTime:milli"`
}

func (dbSupply) TableName() string { return "xflow_supplies" }

func fromDBSupply(d *dbSupply) *store.SupplyResource {
	var lastFetchAt time.Time
	if d.LastFetchAt != nil {
		lastFetchAt = *d.LastFetchAt
	}
	return &store.SupplyResource{
		Namespace:   d.Namespace,
		Name:        d.Name,
		Content:     []byte(d.Content),
		ContentType: d.ContentType,
		Revision:    d.Revision,
		ContentHash: d.ContentHash,
		UpdatedAt:   d.UpdatedAt,
		UpdatedBy:   d.UpdatedBy,
		LastFetchAt: lastFetchAt,
		LastError:   d.LastError,
	}
}

// dbExecution is the internal GORM persistence type for store.ExecutionRecord.
// It carries all GORM schema annotations; the domain type store.ExecutionRecord
// is kept free of ORM concerns.
type dbExecution struct {
	ID           uint64            `gorm:"column:id;primaryKey;autoIncrement"`
	ExecutionID  types.ExecutionID `gorm:"column:execution_id;type:varchar(64);uniqueIndex:uk_execution_id"`
	Namespace    string            `gorm:"column:namespace;type:varchar(64);not null;default:'';index:idx_namespace_created_at,priority:1;index:idx_namespace_workflow_id_created_at,priority:1;index:idx_namespace_created_status,priority:1;index:idx_namespace_parent_created,priority:1"`
	WorkflowID   string            `gorm:"column:workflow_id;type:varchar(64);not null;default:'';index:idx_namespace_workflow_id_created_at,priority:2;index:idx_namespace_created_status,priority:4"`
	WorkflowName string            `gorm:"column:workflow_name;type:varchar(255)"`
	// The durable parent→children index. The composite index is declared in
	// db/xflow_schema.sql; GORM's tag mirrors its leading columns so AutoMigrate
	// on a fresh CI database creates the same access path.
	ParentExecutionID string                `gorm:"column:parent_execution_id;type:varchar(64);not null;default:'';index:idx_namespace_parent_created,priority:2"`
	ParentNode        string                `gorm:"column:parent_node;type:varchar(255);not null;default:''"`
	RerunFrom         string                `gorm:"column:rerun_from;type:varchar(255);not null;default:''"`
	WorkflowDef       jsonBytes             `gorm:"column:workflow_def;type:json"`
	Params            jsonBytes             `gorm:"column:params;type:json"`
	PatchedNodes      jsonBytes             `gorm:"column:patched_nodes;type:json"`
	Runtime           jsonBytes             `gorm:"column:runtime;type:json"`
	TraceID           string                `gorm:"column:trace_id;type:varchar(64)"`
	SpanID            string                `gorm:"column:span_id;type:varchar(32)"`
	Status            types.ExecutionStatus `gorm:"column:status;type:varchar(20);index:idx_namespace_created_status,priority:3"`
	Error             string                `gorm:"column:error_msg;type:text"`
	TriggerKind       string                `gorm:"column:trigger_kind;type:varchar(32);not null;default:''"`
	NodeTotal         int                   `gorm:"column:node_total;not null;default:0"`
	FinishedAt        *time.Time            `gorm:"column:finished_at"`
	CreatedAt         time.Time             `gorm:"column:created_at;autoCreateTime:milli;index:idx_namespace_created_at,priority:2;index:idx_namespace_workflow_id_created_at,priority:3;index:idx_namespace_created_status,priority:2;index:idx_namespace_parent_created,priority:3"`
	UpdatedAt         time.Time             `gorm:"column:updated_at;autoUpdateTime:milli"`
}

func (dbExecution) TableName() string { return "xflow_executions" }

func toDBExecution(r *store.ExecutionRecord) *dbExecution {
	return &dbExecution{
		ID:                r.ID,
		ExecutionID:       r.ExecutionID,
		Namespace:         r.Namespace,
		WorkflowID:        string(r.WorkflowID),
		WorkflowName:      r.WorkflowName,
		ParentExecutionID: string(r.ParentExecutionID),
		ParentNode:        r.ParentNode,
		RerunFrom:         r.RerunFrom,
		WorkflowDef:       jsonBytes(r.WorkflowDef),
		Params:            jsonBytes(r.Params),
		PatchedNodes:      jsonBytes(r.PatchedNodes),
		Runtime:           jsonBytes(r.Runtime),
		TraceID:           r.TraceID,
		SpanID:            r.SpanID,
		Status:            r.Status,
		Error:             r.Error,
		TriggerKind:       r.TriggerKind,
		NodeTotal:         r.NodeTotal,
		FinishedAt:        r.FinishedAt,
		CreatedAt:         r.CreatedAt,
		UpdatedAt:         r.UpdatedAt,
	}
}

func fromDBExecution(d *dbExecution) *store.ExecutionRecord {
	return &store.ExecutionRecord{
		ID:                d.ID,
		ExecutionID:       d.ExecutionID,
		Namespace:         d.Namespace,
		WorkflowID:        types.WorkflowID(d.WorkflowID),
		WorkflowName:      d.WorkflowName,
		ParentExecutionID: types.ExecutionID(d.ParentExecutionID),
		ParentNode:        d.ParentNode,
		RerunFrom:         d.RerunFrom,
		WorkflowDef:       []byte(d.WorkflowDef),
		Params:            []byte(d.Params),
		PatchedNodes:      []byte(d.PatchedNodes),
		Runtime:           []byte(d.Runtime),
		TraceID:           d.TraceID,
		SpanID:            d.SpanID,
		Status:            d.Status,
		Error:             d.Error,
		TriggerKind:       d.TriggerKind,
		NodeTotal:         d.NodeTotal,
		FinishedAt:        d.FinishedAt,
		CreatedAt:         d.CreatedAt,
		UpdatedAt:         d.UpdatedAt,
	}
}

// fromDBExecutions maps a listing page. It returns an EMPTY non-nil slice for
// no rows, unlike the node/signal mappers beside it which return nil: this
// slice is the payload of a list endpoint, and the API spec requires an empty
// JSON array rather than null (a front end that calls .map on it would throw).
func fromDBExecutions(ds []*dbExecution) []*store.ExecutionRecord {
	recs := make([]*store.ExecutionRecord, 0, len(ds))
	for _, d := range ds {
		recs = append(recs, fromDBExecution(d))
	}
	return recs
}

// dbNode is the internal GORM persistence type for store.NodeRecord.
type dbNode struct {
	ID           uint64            `gorm:"column:id;primaryKey;autoIncrement"`
	ExecutionID  types.ExecutionID `gorm:"column:execution_id;type:varchar(64);uniqueIndex:uk_exec_node"`
	NodeName     string            `gorm:"column:node_name;type:varchar(255);uniqueIndex:uk_exec_node"`
	NodeType     string            `gorm:"column:node_type;type:varchar(255)"`
	Status       types.NodeStatus  `gorm:"column:status;type:varchar(20)"`
	LeaseID      string            `gorm:"column:lease_id;type:varchar(96)"`
	LeaseToken   string            `gorm:"column:lease_token;type:varchar(96)"`
	Attempt      int               `gorm:"column:attempt"`
	Output       jsonBytes         `gorm:"column:output;type:json"`
	Port         string            `gorm:"column:port;type:varchar(50)"`
	ErrorKind    types.ErrorKind   `gorm:"column:error_kind;type:varchar(32)"`
	ErrorCode    string            `gorm:"column:error_code;type:varchar(128)"`
	Retryable    *bool             `gorm:"column:retryable"`
	SignalName   string            `gorm:"column:signal_name;type:varchar(255)"`
	SignalConfig jsonBytes         `gorm:"column:signal_config;type:json"`
	Timeout      *time.Time        `gorm:"column:timeout_at"`
	StartedAt    *time.Time        `gorm:"column:started_at"`
	FinishedAt   *time.Time        `gorm:"column:finished_at"`
	CreatedAt    time.Time         `gorm:"column:created_at;autoCreateTime:milli"`
	UpdatedAt    time.Time         `gorm:"column:updated_at;autoUpdateTime:milli"`
}

func (dbNode) TableName() string { return "xflow_nodes" }

func toDBNode(r *store.NodeRecord) *dbNode {
	return &dbNode{
		ID:           r.ID,
		ExecutionID:  r.ExecutionID,
		NodeName:     r.NodeName,
		NodeType:     r.NodeType,
		Status:       r.Status,
		LeaseID:      r.LeaseID,
		LeaseToken:   r.LeaseToken,
		Attempt:      r.Attempt,
		Output:       jsonBytes(r.Output),
		Port:         r.Port,
		ErrorKind:    r.ErrorKind,
		ErrorCode:    r.ErrorCode,
		Retryable:    cloneBool(r.Retryable),
		SignalName:   r.SignalName,
		SignalConfig: jsonBytes(r.SignalConfig),
		Timeout:      r.Timeout,
		StartedAt:    r.StartedAt,
		FinishedAt:   r.FinishedAt,
		CreatedAt:    r.CreatedAt,
		UpdatedAt:    r.UpdatedAt,
	}
}

func fromDBNode(d *dbNode) *store.NodeRecord {
	return &store.NodeRecord{
		ID:           d.ID,
		ExecutionID:  d.ExecutionID,
		NodeName:     d.NodeName,
		NodeType:     d.NodeType,
		Status:       d.Status,
		LeaseID:      d.LeaseID,
		LeaseToken:   d.LeaseToken,
		Attempt:      d.Attempt,
		Output:       []byte(d.Output),
		Port:         d.Port,
		ErrorKind:    d.ErrorKind,
		ErrorCode:    d.ErrorCode,
		Retryable:    cloneBool(d.Retryable),
		SignalName:   d.SignalName,
		SignalConfig: []byte(d.SignalConfig),
		Timeout:      d.Timeout,
		StartedAt:    d.StartedAt,
		FinishedAt:   d.FinishedAt,
		CreatedAt:    d.CreatedAt,
		UpdatedAt:    d.UpdatedAt,
	}
}

func fromDBNodes(ds []*dbNode) []*store.NodeRecord {
	recs := make([]*store.NodeRecord, len(ds))
	for i, d := range ds {
		recs[i] = fromDBNode(d)
	}
	return recs
}

// dbSignal is the internal GORM persistence type for store.SignalRecord.
type dbSignal struct {
	ID          uint64             `gorm:"column:id;primaryKey;autoIncrement"`
	ExecutionID types.ExecutionID  `gorm:"column:execution_id;type:varchar(64);uniqueIndex:uk_exec_signal"`
	SignalName  string             `gorm:"column:signal_name;type:varchar(255);uniqueIndex:uk_exec_signal"`
	Payload     jsonBytes          `gorm:"column:payload;type:json"`
	Status      types.SignalStatus `gorm:"column:status;type:varchar(16)"`
	CreatedAt   time.Time          `gorm:"column:created_at;autoCreateTime:milli"`
	UpdatedAt   time.Time          `gorm:"column:updated_at;autoUpdateTime:milli"`
}

func (dbSignal) TableName() string { return "xflow_signals" }

func toDBSignal(r *store.SignalRecord) *dbSignal {
	return &dbSignal{
		ID:          r.ID,
		ExecutionID: r.ExecutionID,
		SignalName:  r.SignalName,
		Payload:     jsonBytes(r.Payload),
		Status:      r.Status,
		CreatedAt:   r.CreatedAt,
		UpdatedAt:   r.UpdatedAt,
	}
}

func fromDBSignal(d *dbSignal) *store.SignalRecord {
	return &store.SignalRecord{
		ID:          d.ID,
		ExecutionID: d.ExecutionID,
		SignalName:  d.SignalName,
		Payload:     []byte(d.Payload),
		Status:      d.Status,
		CreatedAt:   d.CreatedAt,
		UpdatedAt:   d.UpdatedAt,
	}
}

func fromDBSignals(ds []*dbSignal) []*store.SignalRecord {
	recs := make([]*store.SignalRecord, len(ds))
	for i, d := range ds {
		recs[i] = fromDBSignal(d)
	}
	return recs
}

// dbArtifactBlob is the GORM persistence type for the xflow_artifact_blobs
// table — the global content-addressed byte store. Primary key is the digest
// string, not an auto-increment id, because addressing is by content hash.
type dbArtifactBlob struct {
	ContentHash string   `gorm:"column:content_hash;type:varchar(80);primaryKey"`
	Content     b64Bytes `gorm:"column:content;type:LONGTEXT COLLATE utf8mb4_bin;not null"`
	SizeBytes   uint64   `gorm:"column:size_bytes"`
	// ChunkCount is 0 for an inline row (bytes in Content, the only shape
	// before chunking existed) and N>0 for a chunked row whose bytes live in
	// xflow_artifact_chunks seq 0..N-1 with Content empty. The row itself is the
	// commit point of a chunked write.
	ChunkCount int       `gorm:"column:chunk_count;not null;default:0"`
	CreatedAt  time.Time `gorm:"column:created_at;autoCreateTime:milli"`
}

func (dbArtifactBlob) TableName() string { return "xflow_artifact_blobs" }

// dbArtifactChunk is the GORM persistence type for xflow_artifact_chunks: one
// base64 slice of a large artifact, keyed by (content_hash, seq).
type dbArtifactChunk struct {
	ContentHash string   `gorm:"column:content_hash;type:varchar(80);primaryKey"`
	Seq         int      `gorm:"column:seq;primaryKey;autoIncrement:false"`
	Content     b64Bytes `gorm:"column:content;type:LONGTEXT COLLATE utf8mb4_bin;not null"`
	SizeBytes   uint64   `gorm:"column:size_bytes"`
}

func (dbArtifactChunk) TableName() string { return "xflow_artifact_chunks" }

// dbArtifact is the GORM persistence type for the xflow_artifacts table — the
// namespace-scoped identity layer that binds (namespace, filename, version) to a
// content hash. The binding is immutable once created.
type dbArtifact struct {
	ID          uint64    `gorm:"column:id;primaryKey;autoIncrement"`
	Namespace   string    `gorm:"column:namespace;type:varchar(64);uniqueIndex:uk_identity"`
	Filename    string    `gorm:"column:filename;type:varchar(255);uniqueIndex:uk_identity"`
	Version     string    `gorm:"column:version;type:varchar(64);uniqueIndex:uk_identity"`
	ContentHash string    `gorm:"column:content_hash;type:varchar(80);index:idx_content_hash"`
	ContentType string    `gorm:"column:content_type;type:varchar(128)"`
	Kind        string    `gorm:"column:kind;type:varchar(16);not null;default:''"`
	Arch        string    `gorm:"column:arch;type:varchar(16);not null;default:''"`
	CreatedAt   time.Time `gorm:"column:created_at;autoCreateTime:milli"`
}

func (dbArtifact) TableName() string { return "xflow_artifacts" }

// dbBlobObject is the GORM persistence type for xflow_blob_objects — the
// lifecycle and garbage-collection metadata of the blobs a store/blob.Store
// holds. It stores no bytes and takes no part in scheduling.
//
// namespace and digest are compared byte for byte. The default table collation
// is case insensitive, which would fold "Tenant" and "tenant" into one row and
// let two tenants share one object record, one link set, and one GC fence.
type dbBlobObject struct {
	Namespace string `gorm:"column:namespace;type:varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;primaryKey"`
	// Digest is the lowercase hex SHA-256 of the uncompressed bytes.
	Digest string `gorm:"column:digest;type:char(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;primaryKey"`
	// SizeBytes is the uncompressed length and must match Ref.Size; a row whose
	// size differs from the digest the writer computed is rejected by Register
	// rather than overwritten.
	SizeBytes   int64  `gorm:"column:size_bytes;not null"`
	StoredBytes int64  `gorm:"column:stored_bytes;not null"`
	Codec       string `gorm:"column:codec;type:varchar(16);not null;default:''"`
	// Generation is the fence credential: a writer that revives a claimed object
	// increments it, so a claim taken earlier stops validating.
	Generation int64 `gorm:"column:generation;not null"`
	// State is blob.ObjectLive or blob.ObjectDeleting.
	State string `gorm:"column:state;type:varchar(16);not null"`
	// LastRefAt is when a writer or a link last touched the object; garbage
	// requires it to be older than the collector's grace period. The collector
	// scans oldest-first with a bounded batch and its filter has no equality
	// part (live and claimed objects are both candidates), so this is a plain
	// range index.
	LastRefAt time.Time `gorm:"column:last_ref_at;not null;index:idx_blob_object_last_ref"`
}

func (dbBlobObject) TableName() string { return "xflow_blob_objects" }

// dbBlobLink is the GORM persistence type for xflow_blob_links — one execution's
// claim on one blob, with the deadline after which the claim stops protecting
// the bytes. There is deliberately no reference count: links are only ever
// removed by expiry, so a count would drift.
type dbBlobLink struct {
	Namespace string `gorm:"column:namespace;type:varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;primaryKey;index:idx_blob_link_object,priority:1"`
	ExecID    string `gorm:"column:exec_id;type:varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;primaryKey"`
	Digest    string `gorm:"column:digest;type:char(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;primaryKey;index:idx_blob_link_object,priority:2"`
	// ExpireAt is in two indexes. idx_blob_link_expire serves the pruning scan,
	// the only range scan over links. idx_blob_link_object is
	// (namespace, digest, expire_at), which answers "does this object have an
	// unexpired link" from the index alone: the primary key leads with
	// (namespace, exec_id), which a lookup by object cannot use.
	ExpireAt time.Time `gorm:"column:expire_at;not null;index:idx_blob_link_expire;index:idx_blob_link_object,priority:3"`
}

func (dbBlobLink) TableName() string { return "xflow_blob_links" }

// dbRegistrationCode persists a reusable runner enrollment credential. Only the
// sha256 of the code is stored — code_hash is the raw 32 bytes, not hex, so a
// truncating column type would corrupt every future lookup rather than fail
// loudly. Keep it BINARY(32).
type dbRegistrationCode struct {
	ID                string `gorm:"column:id;primaryKey;size:64"`
	CodeHash          []byte `gorm:"column:code_hash;type:binary(32);not null;uniqueIndex:uk_code_hash"`
	AllowedNamespaces string `gorm:"column:allowed_namespaces;type:text"`
	AllowedNodeTypes  string `gorm:"column:allowed_node_types;type:text"`
	// OwnerNamespace mirrors store.RegistrationCode.OwnerNamespace. NOT NULL
	// with a "" default; "" marks a row written before this column existed —
	// no code path writes "" today — and such a row is visible only to a
	// principal holding the corresponding _global scope, which is the
	// fail-closed reading.
	OwnerNamespace string    `gorm:"column:owner_namespace;size:64;not null;default:''"`
	Revoked        bool      `gorm:"column:revoked;not null;default:false"`
	CreatedAt      time.Time `gorm:"column:created_at;not null"`
	// ExpiresAt mirrors store.RegistrationCode.ExpiresAt. It is *time.Time and
	// the column is NULL-able because the domain's zero value means "never
	// expires" and MySQL 8 strict mode rejects '0000-00-00' outright — the
	// same split dbIssuedIdentity.ExpiresAt already carries.
	ExpiresAt *time.Time `gorm:"column:expires_at"`
	// MaxUses/UseCount bound how many runners one code may enroll. 0 max_uses
	// means unlimited, so the NOT NULL DEFAULT 0 is also the migration story:
	// rows written before these columns existed read back as unbounded, exactly
	// as they behaved.
	MaxUses  int    `gorm:"column:max_uses;not null;default:0"`
	UseCount int    `gorm:"column:use_count;not null;default:0"`
	PoolID   string `gorm:"column:pool_id;size:64;not null;default:'';index:idx_registration_code_pool"`
}

func (dbRegistrationCode) TableName() string { return "xflow_registration_codes" }

// dbEnrollAudit is one enrollment attempt, successful or not. The reason column
// holds the server-side detail that is deliberately never returned to the
// caller; this table is the only place it survives.
type dbEnrollAudit struct {
	ID       uint64    `gorm:"column:id;primaryKey;autoIncrement"`
	CodeID   string    `gorm:"column:code_id;size:64;not null;index:idx_enroll_audit_code"`
	Success  bool      `gorm:"column:success;not null"`
	Reason   string    `gorm:"column:reason;size:255;not null"`
	RunnerID string    `gorm:"column:runner_id;size:128;not null"`
	SourceIP string    `gorm:"column:source_ip;size:64;not null"`
	At       time.Time `gorm:"column:at;not null"`
}

func (dbEnrollAudit) TableName() string { return "xflow_enroll_audit" }

// dbIssuedIdentity is a runner credential minted by enroll. scope_* and
// id_prefix mirror RunnerPolicy. ScopeName is nullable so historical rows can
// retain the old fallback that derived policy Name from RunnerID.
//
// id_prefix exists because RunnerPolicy has FOUR fields (Name, IDPrefix,
// AllowedNodeTypes, AllowedNamespaces), not two — dropping it here would be a
// silent privilege escalation the day something upstream starts setting it on
// an issued scope (task-7-addendum.md correction 3): the in-memory store
// would honor an IDPrefix ceiling, this one would silently discard it.
//
// IssuedAt is *time.Time, not time.Time: the storecontract.RunIssuedIdentityStoreContract
// "list" subtest issues identities with a zero-value IssuedAt (it only
// asserts List's length, not this field), and MemoryIssuedIdentityStore
// accepts that silently. A NOT NULL DATETIME column does not — MySQL 8's
// default strict sql_mode (NO_ZERO_DATE) rejects the zero time.Time the
// driver sends as the literal '0000-00-00', so the two backends disagreed
// exactly where this contract exists to catch it. Nullable + a nil-in/zero-out
// mapping (rowToIssuedIdentity) makes the round trip agree again, the same
// pattern dbSupply.LastFetchAt already uses for its own optional timestamp.
type dbIssuedIdentity struct {
	RunnerID        string     `gorm:"column:runner_id;primaryKey;size:128"`
	TokenHash       []byte     `gorm:"column:token_hash;type:binary(32);not null"`
	IDPrefix        string     `gorm:"column:id_prefix;type:varchar(64);not null"`
	ScopeName       *string    `gorm:"column:scope_name;size:255"`
	ScopeNamespaces string     `gorm:"column:scope_namespaces;type:text"`
	ScopeNodeTypes  string     `gorm:"column:scope_node_types;type:text"`
	CodeID          string     `gorm:"column:code_id;size:64;not null;index:idx_issued_identity_code"`
	OwnerNamespace  string     `gorm:"column:owner_namespace;size:64;not null;default:''"`
	PoolID          string     `gorm:"column:pool_id;size:64;not null;default:'';index:idx_issued_identity_pool"`
	IssuedAt        *time.Time `gorm:"column:issued_at"`
	// ExpiresAt / RevokedAt are pointers for the same reason IssuedAt above is:
	// MySQL 8 strict mode (NO_ZERO_DATE) rejects '0000-00-00', so "no expiry"
	// and "not revoked" must be NULL rather than a zero timestamp.
	ExpiresAt               *time.Time `gorm:"column:expires_at"`
	RevokedAt               *time.Time `gorm:"column:revoked_at"`
	CredentialGeneration    int64      `gorm:"column:credential_generation;not null;default:0"`
	PreviousTokenHash       []byte     `gorm:"column:previous_token_hash;type:binary(32)"`
	PreviousTokenValidUntil *time.Time `gorm:"column:previous_token_valid_until"`
}

func (dbIssuedIdentity) TableName() string { return "xflow_issued_identities" }

// dbRunnerPool persists a runner fleet's scope ceiling and enrollment policy.
// Slice and map fields use JSON text, matching the existing enrollment models.
type dbRunnerPool struct {
	ID                string              `gorm:"column:id;primaryKey;size:64"`
	Name              string              `gorm:"column:name;size:255;not null"`
	OwnerKind         store.PoolOwnerKind `gorm:"column:owner_kind;size:16;not null;index:idx_runner_pool_owner,priority:1"`
	OwnerNamespace    string              `gorm:"column:owner_namespace;size:64;not null;default:'';index:idx_runner_pool_owner,priority:2"`
	AllowedNamespaces string              `gorm:"column:allowed_namespaces;type:text"`
	AllowedNodeTypes  string              `gorm:"column:allowed_node_types;type:text"`
	Labels            string              `gorm:"column:labels;type:text"`
	MaxInstances      int                 `gorm:"column:max_instances;not null;default:0"`
	InheritNamespaces bool                `gorm:"column:inherit_namespaces;not null;default:false"`
	Paused            bool                `gorm:"column:paused;not null;default:false"`
	CreatedAt         time.Time           `gorm:"column:created_at;not null"`
	DeletedAt         *time.Time          `gorm:"column:deleted_at;index:idx_runner_pool_deleted"`
}

func (dbRunnerPool) TableName() string { return "xflow_runner_pools" }

// dbRunnerInstance has two independent identities: the pool-local idempotency
// key (pool_id, system_id), and the globally unique server-generated runner ID.
type dbRunnerInstance struct {
	PoolID         string              `gorm:"column:pool_id;size:64;not null;uniqueIndex:uk_runner_instance_pool_system,priority:1;index:idx_runner_instance_pool_state,priority:1"`
	SystemID       string              `gorm:"column:system_id;size:255;not null;uniqueIndex:uk_runner_instance_pool_system,priority:2"`
	RunnerID       string              `gorm:"column:runner_id;size:128;not null;uniqueIndex:uk_runner_instance_runner"`
	InstanceUID    string              `gorm:"column:instance_uid;size:255;not null;default:''"`
	State          store.InstanceState `gorm:"column:state;size:16;not null;index:idx_runner_instance_pool_state,priority:2"`
	CreatedAt      time.Time           `gorm:"column:created_at;not null"`
	LastEnrolledAt time.Time           `gorm:"column:last_enrolled_at;not null"`
	StateChangedAt time.Time           `gorm:"column:state_changed_at;not null"`
}

func (dbRunnerInstance) TableName() string { return "xflow_runner_instances" }

// dbScheduleOverride is the internal GORM persistence type for
// store.ScheduleOverride. Like every other model here it carries the schema
// annotations while the domain type stays free of ORM concerns.
//
// The five overridable columns are NULLable, and NULL is the "not overridden"
// state rather than an empty value: a row that pinned the definition's current
// expression must stay distinguishable from one that follows the definition, or
// DELETE .../override has nothing to restore to. The pointer fields below are
// that distinction, one for one.
type dbScheduleOverride struct {
	ID         uint64           `gorm:"column:id;primaryKey;autoIncrement"`
	Namespace  string           `gorm:"column:namespace;type:varchar(64);not null;uniqueIndex:uk_schedule_override,priority:1"`
	WorkflowID types.WorkflowID `gorm:"column:workflow_id;type:varchar(64);not null;uniqueIndex:uk_schedule_override,priority:2"`
	Node       string           `gorm:"column:node;type:varchar(255);not null;uniqueIndex:uk_schedule_override,priority:3"`
	Expression *string          `gorm:"column:expression;type:varchar(255)"`
	Timezone   *string          `gorm:"column:timezone;type:varchar(64)"`
	Misfire    *string          `gorm:"column:misfire;type:varchar(32)"`
	Overlap    *string          `gorm:"column:overlap;type:varchar(32)"`
	Paused     *bool            `gorm:"column:paused"`
	Revision   uint64           `gorm:"column:revision;not null;default:0"`
	UpdatedBy  string           `gorm:"column:updated_by;type:varchar(255);not null;default:''"`
	CreatedAt  time.Time        `gorm:"column:created_at;autoCreateTime:milli"`
	UpdatedAt  time.Time        `gorm:"column:updated_at;autoUpdateTime:milli"`
}

func (dbScheduleOverride) TableName() string { return "xflow_schedule_overrides" }

// dbWorkflowDraft is the internal GORM persistence type for
// store.WorkflowDraftRecord. Like every other model here it carries the schema
// annotations while the domain type stays free of ORM concerns; JSON payloads
// use jsonBytes so they are sent as JSON text and read back as raw bytes.
//
// reviewed_at and published_at are nullable on purpose: NULL means the
// transition never happened, which is a different fact from the zero time
// (MySQL 8 strict mode rejects '0000-00-00' outright).
type dbWorkflowDraft struct {
	ID               uint64                    `gorm:"column:id;primaryKey;autoIncrement"`
	DraftID          string                    `gorm:"column:draft_id;type:varchar(64);not null;uniqueIndex:uk_draft_id"`
	Namespace        string                    `gorm:"column:namespace;type:varchar(64);not null;default:'';index:idx_ns_wf_created,priority:1;index:idx_ns_status_created,priority:1"`
	WorkflowID       types.WorkflowID          `gorm:"column:workflow_id;type:varchar(64);not null;index:idx_ns_wf_created,priority:2"`
	Status           store.WorkflowDraftStatus `gorm:"column:status;type:varchar(24);not null;default:'pending_review';index:idx_ns_status_created,priority:2"`
	Definition       jsonBytes                 `gorm:"column:definition;type:json;not null"`
	EditorMetadata   jsonBytes                 `gorm:"column:editor_metadata;type:json"`
	ValidationReport jsonBytes                 `gorm:"column:validation_report;type:json"`
	Author           string                    `gorm:"column:author;type:varchar(255);not null;default:''"`
	Comment          string                    `gorm:"column:comment;type:text"`
	Reviewer         string                    `gorm:"column:reviewer;type:varchar(255);not null;default:''"`
	ReviewComment    string                    `gorm:"column:review_comment;type:text"`
	ReviewedAt       *time.Time                `gorm:"column:reviewed_at"`
	PublishedVersion string                    `gorm:"column:published_version;type:varchar(64);not null;default:''"`
	PublishedAt      *time.Time                `gorm:"column:published_at"`
	CreatedAt        time.Time                 `gorm:"column:created_at;autoCreateTime:milli"`
	UpdatedAt        time.Time                 `gorm:"column:updated_at;autoUpdateTime:milli"`
}

func (dbWorkflowDraft) TableName() string { return "xflow_workflow_drafts" }

func fromDBWorkflowDraft(d *dbWorkflowDraft) *store.WorkflowDraftRecord {
	return &store.WorkflowDraftRecord{
		ID:               d.ID,
		DraftID:          d.DraftID,
		Namespace:        d.Namespace,
		WorkflowID:       d.WorkflowID,
		Status:           d.Status,
		Definition:       append([]byte(nil), d.Definition...),
		EditorMetadata:   append([]byte(nil), d.EditorMetadata...),
		ValidationReport: append([]byte(nil), d.ValidationReport...),
		Author:           d.Author,
		Comment:          d.Comment,
		Reviewer:         d.Reviewer,
		ReviewComment:    d.ReviewComment,
		ReviewedAt:       cloneTime(d.ReviewedAt),
		PublishedVersion: d.PublishedVersion,
		PublishedAt:      cloneTime(d.PublishedAt),
		CreatedAt:        d.CreatedAt,
		UpdatedAt:        d.UpdatedAt,
	}
}

func dbWorkflowDraftFromRecord(rec *store.WorkflowDraftRecord) *dbWorkflowDraft {
	return &dbWorkflowDraft{
		ID:               rec.ID,
		DraftID:          rec.DraftID,
		Namespace:        rec.Namespace,
		WorkflowID:       rec.WorkflowID,
		Status:           rec.Status,
		Definition:       jsonBytes(rec.Definition),
		EditorMetadata:   jsonBytes(rec.EditorMetadata),
		ValidationReport: jsonBytes(rec.ValidationReport),
		Author:           rec.Author,
		Comment:          rec.Comment,
		Reviewer:         rec.Reviewer,
		ReviewComment:    rec.ReviewComment,
		ReviewedAt:       cloneTime(rec.ReviewedAt),
		PublishedVersion: rec.PublishedVersion,
		PublishedAt:      cloneTime(rec.PublishedAt),
		CreatedAt:        rec.CreatedAt,
		UpdatedAt:        rec.UpdatedAt,
	}
}

// cloneTime detaches an optional timestamp from the struct it was read from.
func cloneTime(v *time.Time) *time.Time {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func fromDBScheduleOverride(d *dbScheduleOverride) *store.ScheduleOverride {
	return &store.ScheduleOverride{
		Namespace:  namespace.Namespace(d.Namespace),
		WorkflowID: d.WorkflowID,
		Node:       d.Node,
		Expression: cloneString(d.Expression),
		Timezone:   cloneString(d.Timezone),
		Misfire:    cloneString(d.Misfire),
		Overlap:    cloneString(d.Overlap),
		Paused:     cloneBool(d.Paused),
		Revision:   d.Revision,
		UpdatedAt:  d.UpdatedAt,
		UpdatedBy:  d.UpdatedBy,
	}
}

// cloneString and cloneBool detach a pointer field from the row it was read
// from, so a caller that mutates what it read cannot write through to GORM's
// struct — and so a caller that hands a pointer back in does not alias the
// stored one.
func cloneString(v *string) *string {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func cloneBool(v *bool) *bool {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}
