package action

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/types"

	nodeinternal "github.com/xbcio/xflow/node/internal"
	"github.com/xbcio/xflow/node/registry"

	_ "github.com/go-sql-driver/mysql"
	"github.com/spf13/cast"
)

// Select result bounds. A query is capped whether or not the workflow supplied
// a limit, and the cap is below the hard ceiling so an operator can lower it but
// no DSL author can raise it. MaxSelectResultBytes bounds the accumulated row
// payload as rows are scanned, which is what stops a wide LONGBLOB/LONGTEXT
// column from exhausting runner memory.
const (
	DefaultMaxSelectRows     = 1000
	MaxSelectRows            = 10000
	MaxSelectResultBytes     = 4 << 20
	defaultDatabaseOperation = "select"
)

// DatabaseNode implements xflow.database — runs a database operation via a named credential.
type DatabaseNode struct {
	nodeinternal.BaseNode
	Operation  string
	Table      string
	Credential string
	Where      map[string]any
	Data       map[string]any
	Columns    []string
	LimitN     int
}

// Database creates a database operation node.
//
//	node.Database("select", "users", "my_db").SetWhere(w).SetLimit(10)
func Database(operation, table, credential string) *DatabaseNode {
	return &DatabaseNode{Operation: operation, Table: table, Credential: credential}
}

func (n *DatabaseNode) SetWhere(w map[string]any) *DatabaseNode { n.Where = w; return n }
func (n *DatabaseNode) SetData(d map[string]any) *DatabaseNode  { n.Data = d; return n }
func (n *DatabaseNode) SetColumns(cols ...string) *DatabaseNode { n.Columns = cols; return n }
func (n *DatabaseNode) SetLimit(limit int) *DatabaseNode        { n.LimitN = limit; return n }

func (n *DatabaseNode) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.database",
		DisplayName: "Database",
		Description: "对数据库执行 select/insert/update/delete 操作，更新与删除必须带条件。",
		Category:    "action",
		Examples: []types.DescriptorExample{{
			Name: "查询数据",
			Params: map[string]any{
				"operation":  "select",
				"table":      "orders",
				"credential": "mysql-prod",
				"where":      map[string]any{"status": "paid"},
				"limit":      100,
			},
		}},
		CardSummary: []string{"operation+table", "credential", "where"},
		Credentials: []string{"db_conn"},
		Params: []types.ParamSpec{
			{Name: "operation", DisplayName: "Operation", Type: types.ParamString, Required: true, Description: "DB operation: \"select\"/\"insert\"/\"update\"/\"delete\"/\"insert_many\"",
				Enum: nodeinternal.Options("select", "insert", "update", "delete", "insert_many")},
			// isValidIdentifier: letters, digits, and underscores, not
			// starting with a digit.
			{Name: "table", DisplayName: "Table", Type: types.ParamString, Required: true, Description: "Target table name",
				Constraints: &types.Constraints{Pattern: `^[A-Za-z_][A-Za-z0-9_]*$`}},
			{Name: "credential", DisplayName: "Credential", Type: types.ParamString, Required: true, Description: "Credential reference name for the DB connection",
				Widget: nodeinternal.WidgetCredentialSelect},
			// update and delete refuse to run without where (safety).
			{Name: "where", DisplayName: "Where", Type: types.ParamObject, Required: false, Description: "Filter conditions (key-value pairs)",
				VisibleWhen:  nodeinternal.CondIn("operation", "select", "update", "delete"),
				RequiredWhen: nodeinternal.CondIn("operation", "update", "delete")},
			// insert_many reads data as an array of row objects, not an object.
			{Name: "data", DisplayName: "Data", Type: types.ParamObject, Required: false, Description: "Row data for insert/update operations; an array of row objects for insert_many",
				VisibleWhen:  nodeinternal.CondIn("operation", "insert", "insert_many", "update"),
				RequiredWhen: nodeinternal.CondIn("operation", "insert", "insert_many", "update")},
			{Name: "columns", DisplayName: "Columns", Type: types.ParamArray, Required: false, Description: "Columns to select (default: all)",
				Item: nodeinternal.StringItem(), VisibleWhen: nodeinternal.CondEq("operation", "select")},
			{Name: "limit", DisplayName: "Limit", Type: types.ParamNumber, Required: false, Description: "Max rows to return for select",
				VisibleWhen: nodeinternal.CondEq("operation", "select")},
		},
		Inputs:  []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs: []types.PortSpec{{Name: "main", DisplayName: "Main"}, {Name: "error", DisplayName: "Error"}},
		Docs: "Runs one SQL statement against the credential's database. The output on " +
			"`main` depends on `operation`: select -> `{rows: array<object>, count}`; " +
			"insert -> `{last_insert_id, rows_affected}`; insert_many, update, and delete " +
			"-> `{rows_affected}`. A credential policy may restrict operations, tables, " +
			"row counts, and query time.",
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"rows":           map[string]any{"type": "array", "items": map[string]any{"type": "object", "additionalProperties": true}, "description": "Rows returned by select."},
				"count":          map[string]any{"type": "integer", "description": "Number of select rows."},
				"last_insert_id": map[string]any{"type": "integer", "description": "insert only."},
				"rows_affected":  map[string]any{"type": "integer", "description": "insert/insert_many/update/delete."},
			},
		},
	}
}

func (n *DatabaseNode) NodeType() string { return "xflow.database" }
func (n *DatabaseNode) OnError(s types.OnError) types.Builder {
	n.SetOnError(s)
	return n
}

func (n *DatabaseNode) RawParams() any {
	params := map[string]any{
		"operation":  n.Operation,
		"table":      n.Table,
		"credential": n.Credential,
	}
	if n.Where != nil {
		params["where"] = n.Where
	}
	if n.Data != nil {
		params["data"] = n.Data
	}
	if len(n.Columns) > 0 {
		cols := make([]any, len(n.Columns))
		for i, c := range n.Columns {
			cols[i] = c
		}
		params["columns"] = cols
	}
	if n.LimitN > 0 {
		params["limit"] = n.LimitN
	}
	return params
}

func (n *DatabaseNode) Execute(ctx context.Context, input *types.Input) (*types.Output, error) {
	credName := cast.ToString(input.Params["credential"])
	if credName == "" {
		return nil, types.NewPermanentError("database.missing_credential", "xflow.database: credential parameter is required")
	}
	cred := input.Credential(credName)
	if cred == nil {
		return nil, types.NewPermanentError("database.credential_not_found", fmt.Sprintf("xflow.database: credential %q not found", credName))
	}

	dsn := cast.ToString(cred["dsn"])
	if dsn == "" {
		return nil, types.NewPermanentError("database.missing_dsn", fmt.Sprintf("xflow.database: credential %q missing dsn", credName))
	}

	driver := cast.ToString(cred["driver"])
	if driver == "" {
		driver = "mysql"
	}

	operation := cast.ToString(input.Params["operation"])
	table := cast.ToString(input.Params["table"])
	if table == "" {
		return nil, types.NewPermanentError("database.missing_table", "xflow.database: table parameter is required")
	}

	if !isValidIdentifier(table) {
		return nil, types.NewPermanentError("database.invalid_table", fmt.Sprintf("xflow.database: invalid table name %q", table))
	}

	policy := databasePolicy(input, credName)
	if !policy.AllowsOperation(operation) {
		return nil, types.NewPermanentError("database.operation_not_allowed",
			fmt.Sprintf("xflow.database: operation %q is not allowed by credential policy", operation))
	}
	if !policy.AllowsTable(table) {
		return nil, types.NewPermanentError("database.table_not_allowed",
			fmt.Sprintf("xflow.database: table %q is not allowed by credential policy", table))
	}
	if operation == "insert_many" {
		if data, ok := input.Params["data"].([]any); ok {
			if limit := policy.InsertRowLimit(); limit > 0 && len(data) > limit {
				return nil, types.NewPermanentError("database.too_many_rows",
					fmt.Sprintf("xflow.database: insert_many received %d rows, exceeding the credential policy limit of %d", len(data), limit))
			}
		}
	}
	if timeout := policy.QueryTimeout(); timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	db, release, err := acquireSQL(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	defer release()

	switch operation {
	case "select":
		return n.execSelect(ctx, db, table, input)
	case "insert":
		return n.execInsert(ctx, db, table, input)
	case "insert_many":
		return n.execInsertMany(ctx, db, table, input, policy)
	case "update":
		return n.execUpdate(ctx, db, table, input)
	case "delete":
		return n.execDelete(ctx, db, table, input)
	default:
		return nil, types.NewPermanentError("database.unknown_operation", fmt.Sprintf("xflow.database: unknown operation %q", operation))
	}
}

// databasePolicy resolves the credential policy, applying AgentSafe's read-only
// default when the credential has no explicit operation list. The returned
// pointer is never shared with the resolver, so clamping the operation list here
// cannot mutate a policy another request is reading.
func databasePolicy(input *types.Input, credName string) *types.CredentialPolicy {
	policy := input.CredentialPolicy(credName)
	agentSafe := netguard.AgentSafeEnabled()
	if policy == nil {
		if agentSafe {
			return &types.CredentialPolicy{AllowedOperations: []string{defaultDatabaseOperation}}
		}
		return nil
	}
	if agentSafe && len(policy.AllowedOperations) == 0 {
		cp := *policy
		cp.AllowedOperations = []string{defaultDatabaseOperation}
		return &cp
	}
	return policy
}

func (n *DatabaseNode) execSelect(ctx context.Context, db *sql.DB, table string, input *types.Input) (*types.Output, error) {
	cols := "*"
	if columns, ok := input.Params["columns"].([]any); ok && len(columns) > 0 {
		colNames := make([]string, 0, len(columns))
		for _, c := range columns {
			s := cast.ToString(c)
			if s != "" && isValidIdentifier(s) {
				colNames = append(colNames, s)
			}
		}
		if len(colNames) > 0 {
			cols = strings.Join(colNames, ", ")
		}
	}

	query := fmt.Sprintf("SELECT %s FROM %s", cols, table)
	args := []any{}

	if where, ok := input.Params["where"].(map[string]any); ok && len(where) > 0 {
		clauses, whereArgs, err := buildWhere(where)
		if err != nil {
			return nil, types.NewPermanentError("database.invalid_where", err.Error())
		}
		query += " WHERE " + clauses
		args = append(args, whereArgs...)
	}

	// A select without a limit is capped at DefaultMaxSelectRows; a requested
	// limit above the hard ceiling is clamped rather than trusted. Both bounds
	// are server-side policy and cannot be raised by the definition.
	limit := DefaultMaxSelectRows
	if requested, err := cast.ToIntE(input.Params["limit"]); err == nil && requested > 0 {
		limit = requested
	}
	if limit > MaxSelectRows {
		limit = MaxSelectRows
	}
	query += fmt.Sprintf(" LIMIT %d", limit)

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, classifyDBError(err)
	}
	defer func() { _ = rows.Close() }()

	columns, err := rows.Columns()
	if err != nil {
		return nil, classifyDBError(err)
	}

	var results []map[string]any
	totalBytes := 0
	for rows.Next() {
		values := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, classifyDBError(err)
		}
		row := make(map[string]any, len(columns))
		rowBytes := 0
		for i, col := range columns {
			val := values[i]
			if b, ok := val.([]byte); ok {
				val = string(b)
			}
			row[col] = val
			rowBytes += len(col) + valueBytes(val)
		}
		// Check before retaining the row: once the accumulated payload crosses
		// the cap the answer is already too large to hand downstream, and
		// continuing to append would turn a wide column into runner OOM.
		if totalBytes+rowBytes > MaxSelectResultBytes {
			return nil, types.NewPermanentError("database.result_too_large",
				fmt.Sprintf("xflow.database: result exceeds the %d-byte cap", MaxSelectResultBytes))
		}
		totalBytes += rowBytes
		results = append(results, row)
	}

	// rows.Next() returns false both at normal end-of-result and when iteration
	// is aborted by an underlying error (e.g. a dropped connection mid-stream).
	// Without this check the node would silently return a truncated result set
	// as success, corrupting downstream data integrity.
	if err := rows.Err(); err != nil {
		return nil, classifyDBError(err)
	}

	return &types.Output{Data: map[string]any{"rows": results, "count": len(results)}}, nil
}

// valueBytes estimates one scanned value's contribution to the result payload
// without allocating a full JSON encoding for the common large cases (strings
// and byte slices). Other scalars fall back to their JSON length.
func valueBytes(v any) int {
	switch value := v.(type) {
	case nil:
		return 4
	case string:
		return len(value)
	case []byte:
		return len(value)
	case bool:
		return 5
	case float64, float32, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return 8
	default:
		if b, err := json.Marshal(value); err == nil {
			return len(b)
		}
		return 0
	}
}

func (n *DatabaseNode) execInsert(ctx context.Context, db *sql.DB, table string, input *types.Input) (*types.Output, error) {
	data, ok := input.Params["data"].(map[string]any)
	if !ok || len(data) == 0 {
		return nil, types.NewPermanentError("database.missing_data", "xflow.database: data parameter is required for insert")
	}

	columns := make([]string, 0, len(data))
	placeholders := make([]string, 0, len(data))
	args := make([]any, 0, len(data))
	for k, v := range data {
		if !isValidIdentifier(k) {
			return nil, types.NewPermanentError("database.invalid_column", fmt.Sprintf("xflow.database: invalid column name %q", k))
		}
		columns = append(columns, k)
		placeholders = append(placeholders, "?")
		args = append(args, v)
	}

	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
		table, strings.Join(columns, ", "), strings.Join(placeholders, ", "))

	result, err := db.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, classifyDBError(err)
	}

	lastID, _ := result.LastInsertId()
	affected, _ := result.RowsAffected()
	return &types.Output{Data: map[string]any{"last_insert_id": lastID, "rows_affected": affected}}, nil
}

func (n *DatabaseNode) execInsertMany(ctx context.Context, db *sql.DB, table string, input *types.Input, policy *types.CredentialPolicy) (*types.Output, error) {
	rows, ok := input.Params["data"].([]any)
	if !ok || len(rows) == 0 {
		return nil, types.NewPermanentError("database.missing_data", "xflow.database: data parameter must be a non-empty array for insert_many")
	}
	if limit := policy.InsertRowLimit(); limit > 0 && len(rows) > limit {
		return nil, types.NewPermanentError("database.too_many_rows",
			fmt.Sprintf("xflow.database: insert_many received %d rows, exceeding the credential policy limit of %d", len(rows), limit))
	}

	firstRow, ok := rows[0].(map[string]any)
	if !ok {
		return nil, types.NewPermanentError("database.invalid_data", "xflow.database: each row must be an object")
	}

	columns := make([]string, 0, len(firstRow))
	for k := range firstRow {
		if !isValidIdentifier(k) {
			return nil, types.NewPermanentError("database.invalid_column", fmt.Sprintf("xflow.database: invalid column name %q", k))
		}
		columns = append(columns, k)
	}

	rowPlaceholder := "(" + strings.Repeat("?,", len(columns)-1) + "?)"
	allPlaceholders := make([]string, 0, len(rows))
	args := make([]any, 0, len(rows)*len(columns))

	for _, r := range rows {
		row, ok := r.(map[string]any)
		if !ok {
			return nil, types.NewPermanentError("database.invalid_data", "xflow.database: each row must be an object")
		}
		allPlaceholders = append(allPlaceholders, rowPlaceholder)
		for _, col := range columns {
			args = append(args, row[col])
		}
	}

	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES %s",
		table, strings.Join(columns, ", "), strings.Join(allPlaceholders, ", "))

	result, err := db.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, classifyDBError(err)
	}

	affected, _ := result.RowsAffected()
	return &types.Output{Data: map[string]any{"rows_affected": affected}}, nil
}

func (n *DatabaseNode) execUpdate(ctx context.Context, db *sql.DB, table string, input *types.Input) (*types.Output, error) {
	data, ok := input.Params["data"].(map[string]any)
	if !ok || len(data) == 0 {
		return nil, types.NewPermanentError("database.missing_data", "xflow.database: data parameter is required for update")
	}

	setClauses := make([]string, 0, len(data))
	args := make([]any, 0, len(data))
	for k, v := range data {
		if !isValidIdentifier(k) {
			return nil, types.NewPermanentError("database.invalid_column", fmt.Sprintf("xflow.database: invalid column name %q", k))
		}
		setClauses = append(setClauses, k+" = ?")
		args = append(args, v)
	}

	query := fmt.Sprintf("UPDATE %s SET %s", table, strings.Join(setClauses, ", "))

	where, ok := input.Params["where"].(map[string]any)
	if !ok || len(where) == 0 {
		return nil, types.NewPermanentError("database.missing_where", "xflow.database: where parameter is required for update (safety)")
	}
	clauses, whereArgs, err := buildWhere(where)
	if err != nil {
		return nil, err
	}
	query += " WHERE " + clauses
	args = append(args, whereArgs...)

	result, err := db.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, classifyDBError(err)
	}

	affected, _ := result.RowsAffected()
	return &types.Output{Data: map[string]any{"rows_affected": affected}}, nil
}

func (n *DatabaseNode) execDelete(ctx context.Context, db *sql.DB, table string, input *types.Input) (*types.Output, error) {
	where, ok := input.Params["where"].(map[string]any)
	if !ok || len(where) == 0 {
		return nil, types.NewPermanentError("database.missing_where", "xflow.database: where parameter is required for delete (safety)")
	}

	clauses, args, err := buildWhere(where)
	if err != nil {
		return nil, err
	}
	query := fmt.Sprintf("DELETE FROM %s WHERE %s", table, clauses)

	result, err := db.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, classifyDBError(err)
	}

	affected, _ := result.RowsAffected()
	return &types.Output{Data: map[string]any{"rows_affected": affected}}, nil
}

func buildWhere(where map[string]any) (string, []any, error) {
	clauses := make([]string, 0, len(where))
	args := make([]any, 0, len(where))
	for k, v := range where {
		if !isValidIdentifier(k) {
			// Reject rather than silently drop: a dropped WHERE clause would make
			// the query broader than intended, which on UPDATE/DELETE means
			// over-scoped modifications. Surface the bad column name so the
			// workflow author fixes the input instead of hitting more rows.
			return "", nil, types.NewPermanentError("database.invalid_where_column", fmt.Sprintf("xflow.database: invalid WHERE column name %q", k))
		}
		clauses = append(clauses, k+" = ?")
		args = append(args, v)
	}
	return strings.Join(clauses, " AND "), args, nil
}

func isValidIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i, c := range s {
		if c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			continue
		}
		if i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return true
}

// acquireSQL fetches a *sql.DB from the request-scoped ResourcePool. Returns
// a permanent error when no pool is attached (config issue that won't self-heal
// on retry), or a transient error when the pool connection fails.
func acquireSQL(ctx context.Context, driver, dsn string) (*sql.DB, func(), error) {
	pool := types.ResourcePoolFromContext(ctx)
	if pool == nil {
		return nil, nil, types.NewPermanentError("database.no_pool", "xflow.database: no resource pool configured")
	}
	db, err := pool.SQL(ctx, driver, dsn)
	if err != nil {
		return nil, func() {}, types.NewTransientError("database.connection", fmt.Sprintf("xflow.database: open connection: %v", err))
	}
	return db, func() {}, nil
}

func init() { registry.Register(&DatabaseNode{}) }
