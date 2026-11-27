package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/xbcio/xflow/backend/providers/distributed"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/sqlstore"
	"github.com/xbcio/xflow/store/sqlstore/mysqlstore"
	"github.com/xbcio/xflow/types"
)

func newOpsStateCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "state",
		Short: "Compare authoritative Redis state with its SQL projection",
	}
	cmd.AddCommand(newOpsStateDiffCommand(a))
	return cmd
}

type stateDiffOptions struct {
	redisAddr   string
	mysqlDSN    string
	namespace   string
	executionID string
}

func newOpsStateDiffCommand(a *app) *cobra.Command {
	opts := &stateDiffOptions{}
	cmd := &cobra.Command{
		Use:   "diff <run-id> -n <namespace> --redis-addr <addr> --mysql-dsn <dsn>",
		Short: "Read-only Redis vs SQL drift comparison for one execution",
		Long: `Compare the Redis-authoritative execution record with its SQL projection.

The command is strictly read-only. Exit 0 means the two sides agree; exit 8
means drift was found (a missing row on either side, or a status/error
mismatch). A scan failure exits 1, so drift and a broken scan stay distinct.`,
		Args: exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			opts.executionID = args[0]
			opts.redisAddr = resolveEnvFlag(cmd, "redis-addr", "XFLOW_REDIS_ADDR", "")
			opts.mysqlDSN = resolveEnvFlag(cmd, "mysql-dsn", "XFLOW_MYSQL_DSN", "")
			opts.namespace = resolveEnvFlag(cmd, "namespace", "XFLOW_TENANT", opts.namespace)
			result, err := runStateDiff(cmd.Context(), opts)
			if err != nil {
				return err
			}
			if err := a.emit(result); err != nil {
				return err
			}
			if result.Diverged() {
				return exitErrorf(exitStateDrift, "state_drift",
					"%d difference(s) found for execution %q", len(result.Differences), opts.executionID)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&opts.redisAddr, "redis-addr", "", "Redis address (env: XFLOW_REDIS_ADDR)")
	cmd.Flags().StringVar(&opts.mysqlDSN, "mysql-dsn", "", "MySQL DSN (env: XFLOW_MYSQL_DSN)")
	cmd.Flags().StringVarP(&opts.namespace, "namespace", "n", "", "Namespace the execution was created in (required)")
	return cmd
}

type executionStateReader interface {
	readExecution(ctx context.Context, ns namespace.Namespace, id types.ExecutionID) (*executionView, error)
}

type executionView struct {
	Status types.ExecutionStatus
	Error  string
}

type redisExecutionReader struct{ state engine.StateStore }

func (r redisExecutionReader) readExecution(ctx context.Context, ns namespace.Namespace, id types.ExecutionID) (*executionView, error) {
	snap, err := r.state.GetExecution(namespace.WithNamespace(ctx, ns), id)
	if err != nil {
		return nil, fmt.Errorf("redis get execution %q: %w", id, err)
	}
	if snap == nil {
		return nil, nil
	}
	return &executionView{Status: snap.Status, Error: snap.Error}, nil
}

type sqlExecutionGetter interface {
	GetExecution(ctx context.Context, id types.ExecutionID) (*store.ExecutionRecord, error)
}

type sqlExecutionReader struct{ getter sqlExecutionGetter }

func (r sqlExecutionReader) readExecution(ctx context.Context, _ namespace.Namespace, id types.ExecutionID) (*executionView, error) {
	row, err := r.getter.GetExecution(ctx, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("sql get execution %q: %w", id, err)
	}
	if row == nil {
		return nil, nil
	}
	return &executionView{Status: row.Status, Error: row.Error}, nil
}

type sqlProviderAdapter struct{ provider *sqlstore.Provider }

func (a sqlProviderAdapter) GetExecution(ctx context.Context, id types.ExecutionID) (*store.ExecutionRecord, error) {
	return a.provider.GetExecution(ctx, id)
}

type executionDiffResult struct {
	ExecutionID string   `json:"execution_id"`
	Namespace   string   `json:"namespace"`
	RedisFound  bool     `json:"redis_found"`
	SQLFound    bool     `json:"sql_found"`
	Differences []string `json:"differences,omitempty"`
}

func (r executionDiffResult) Diverged() bool { return len(r.Differences) > 0 }

func diffExecution(ctx context.Context, redis, sql executionStateReader, ns namespace.Namespace, id types.ExecutionID) (executionDiffResult, error) {
	result := executionDiffResult{ExecutionID: string(id), Namespace: string(ns)}
	redisView, err := redis.readExecution(ctx, ns, id)
	if err != nil {
		return result, err
	}
	sqlView, err := sql.readExecution(ctx, ns, id)
	if err != nil {
		return result, err
	}
	result.RedisFound = redisView != nil
	result.SQLFound = sqlView != nil
	switch {
	case redisView == nil && sqlView == nil:
		result.Differences = append(result.Differences, "execution not found on either side")
		return result, nil
	case redisView == nil:
		result.Differences = append(result.Differences, "missing in redis (authoritative side)")
		return result, nil
	case sqlView == nil:
		result.Differences = append(result.Differences, "missing in sql projection")
		return result, nil
	}
	if redisView.Status != sqlView.Status {
		result.Differences = append(result.Differences, fmt.Sprintf("status mismatch: redis=%q sql=%q", redisView.Status, sqlView.Status))
	}
	if redisView.Error != sqlView.Error {
		result.Differences = append(result.Differences, fmt.Sprintf("error mismatch: redis=%q sql=%q", redisView.Error, sqlView.Error))
	}
	return result, nil
}

func runStateDiff(ctx context.Context, opts *stateDiffOptions) (executionDiffResult, error) {
	if opts.mysqlDSN == "" {
		return executionDiffResult{}, usageError("--mysql-dsn (or XFLOW_MYSQL_DSN) is required", "")
	}
	if opts.redisAddr == "" {
		return executionDiffResult{}, usageError("--redis-addr (or XFLOW_REDIS_ADDR) is required", "")
	}
	if opts.namespace == "" {
		return executionDiffResult{}, usageError("-n/--namespace is required (Redis execution keys are namespace-scoped)", "")
	}
	if opts.executionID == "" {
		return executionDiffResult{}, usageError("a run id is required", "")
	}
	ns := namespace.Namespace(opts.namespace)
	if err := namespace.Validate(ns); err != nil {
		return executionDiffResult{}, usageWithCause("invalid --namespace", err)
	}
	provider, err := mysqlstore.New(opts.mysqlDSN)
	if err != nil {
		return executionDiffResult{}, fmt.Errorf("open mysql: %w", err)
	}
	b, err := distributed.New(opts.redisAddr, nil, distributed.WithConsumer(false))
	if err != nil {
		return executionDiffResult{}, fmt.Errorf("connect redis %q: %w", opts.redisAddr, err)
	}
	defer closeRedis(b)
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	result, err := diffExecution(runCtx,
		redisExecutionReader{state: b.State()},
		sqlExecutionReader{getter: sqlProviderAdapter{provider: provider}},
		ns, types.ExecutionID(opts.executionID))
	if err != nil {
		return executionDiffResult{}, fmt.Errorf("state diff: %w", err)
	}
	return result, nil
}
