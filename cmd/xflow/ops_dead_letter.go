package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"

	"github.com/xbcio/xflow/backend/providers/distributed"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/store/sqlstore/mysqlstore"
	"github.com/xbcio/xflow/types"
)

type deadLetterOptions struct {
	breakGlass bool
	redisAddr  string
	mysqlDSN   string
	namespace  string
}

func newOpsDeadLetterCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "dead-letter",
		Aliases: []string{"dlq"},
		Short:   "Inspect, replay and reconcile durable dead-letter entries",
	}
	cmd.AddCommand(newOpsDeadLetterListCommand(a))
	cmd.AddCommand(newOpsDeadLetterReplayCommand(a))
	cmd.AddCommand(newOpsDeadLetterReconcileCommand(a))
	return cmd
}

func addDeadLetterConnectionFlags(cmd *cobra.Command, opts *deadLetterOptions) {
	cmd.Flags().BoolVar(&opts.breakGlass, "break-glass", false, "Bypass the management API and connect directly to Redis (emergency only)")
	cmd.Flags().StringVar(&opts.redisAddr, "redis-addr", "", "Redis address (break-glass or reconcile; env: XFLOW_REDIS_ADDR)")
	cmd.Flags().StringVar(&opts.mysqlDSN, "mysql-dsn", "", "MySQL DSN (reconcile projection; env: XFLOW_MYSQL_DSN)")
	cmd.Flags().StringVarP(&opts.namespace, "namespace", "n", "default", "Namespace (env: XFLOW_TENANT)")
}

func (a *app) deadLetterNamespace(cmd *cobra.Command, opts *deadLetterOptions) (string, error) {
	if opts.namespace == "" {
		opts.namespace = "default"
	}
	ns := resolveEnvFlag(cmd, "namespace", "XFLOW_TENANT", opts.namespace)
	if err := namespace.Validate(namespace.Namespace(ns)); err != nil {
		return "", usageWithCause("invalid --namespace", err)
	}
	return ns, nil
}

func newOpsDeadLetterListCommand(a *app) *cobra.Command {
	opts := &deadLetterOptions{}
	var limit int
	var cursor string
	cmd := &cobra.Command{
		Use:     "list <run-id>",
		Aliases: []string{"ls"},
		Short:   "List dead-lettered outbox entries for an execution",
		Args:    exactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ns, err := a.deadLetterNamespace(cmd, opts)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
			defer cancel()
			if opts.breakGlass {
				client, closeFn, err := openBreakGlassDeadLetterClient(resolveEnvFlag(cmd, "redis-addr", "XFLOW_REDIS_ADDR", opts.redisAddr))
				if err != nil {
					return err
				}
				defer closeFn()
				list, err := client.List(ctx, args[0], ns, engine.DeadLetterPage{Limit: limit, Cursor: cursor})
				if err != nil {
					return err
				}
				return a.emit(map[string]any{"entries": list.Entries, "next_cursor": list.NextCursor})
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			q := url.Values{}
			if limit > 0 {
				q.Set("limit", fmt.Sprint(limit))
			}
			if cursor != "" {
				q.Set("cursor", cursor)
			}
			out, err := client.call(ctx, "GET", "/v1/management/dead-letters/"+url.PathEscape(args[0]), q, nil,
				map[string]string{"X-XFlow-Namespace": ns})
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().IntVar(&limit, "limit", 100, "Maximum entries per page")
	cmd.Flags().StringVar(&cursor, "cursor", "", "Opaque cursor from a previous page")
	addDeadLetterConnectionFlags(cmd, opts)
	return cmd
}

func newOpsDeadLetterReplayCommand(a *app) *cobra.Command {
	opts := &deadLetterOptions{}
	var reason, idempotencyKey string
	cmd := &cobra.Command{
		Use:   "replay <run-id> <entry-id>",
		Short: "Replay one dead-lettered entry back to the ready set",
		Args:  exactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if reason == "" {
				return usageError("--reason is required", "Record why this entry is being replayed.")
			}
			ns, err := a.deadLetterNamespace(cmd, opts)
			if err != nil {
				return err
			}
			action := "xflow ops dead-letter replay " + args[0] + " " + args[1]
			if err := a.requireYes(args[1], action); err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
			defer cancel()
			if opts.breakGlass {
				client, closeFn, err := openBreakGlassDeadLetterClient(resolveEnvFlag(cmd, "redis-addr", "XFLOW_REDIS_ADDR", opts.redisAddr))
				if err != nil {
					return err
				}
				defer closeFn()
				principal := control.DeadLetterReplayPrincipal{
					Subject:   "cli:breakglass:" + firstNonEmpty(os.Getenv("USER"), "unknown"),
					Namespace: ns,
					Scopes:    []string{control.ScopeDeadLetterReplay},
				}
				res, err := client.Replay(ctx, principal, engine.ReplayDeadLetterRequest{
					ExecutionID: types.ExecutionID(args[0]), EntryID: args[1],
					RequestID: idempotencyKey, Reason: reason,
				})
				if err != nil {
					return err
				}
				return a.emit(replayResultJSON(res))
			}
			body := map[string]any{"entry_id": args[1], "request_id": idempotencyKey, "reason": reason}
			headers := map[string]string{"X-XFlow-Namespace": ns}
			if idempotencyKey != "" {
				headers["X-Request-Id"] = idempotencyKey
			}
			client, err := a.api()
			if err != nil {
				return err
			}
			out, err := client.post(ctx, "/v1/management/dead-letters/"+url.PathEscape(args[0])+"/replay", body, headers)
			if err != nil {
				return err
			}
			return a.emit(out)
		},
	}
	cmd.Flags().StringVar(&reason, "reason", "", "Reason for replay (required)")
	cmd.Flags().StringVar(&idempotencyKey, "idempotency-key", "", "Idempotency key; retry with the same value to recover a lost response")
	addDeadLetterConnectionFlags(cmd, opts)
	return cmd
}

func newOpsDeadLetterReconcileCommand(a *app) *cobra.Command {
	opts := &deadLetterOptions{}
	var dryRun bool
	var batchSize int
	cmd := &cobra.Command{
		Use:   "reconcile",
		Short: "Project Redis replay receipts missing from the SQL audit trail",
		Args:  noArgs(),
		RunE: func(cmd *cobra.Command, args []string) error {
			opts.mysqlDSN = resolveEnvFlag(cmd, "mysql-dsn", "XFLOW_MYSQL_DSN", "")
			opts.redisAddr = resolveEnvFlag(cmd, "redis-addr", "XFLOW_REDIS_ADDR", "")
			opts.namespace = resolveEnvFlag(cmd, "namespace", "XFLOW_TENANT", opts.namespace)
			if !dryRun {
				if err := a.requireYes("dead-letter receipts", "xflow ops dead-letter reconcile --redis-addr <addr> --mysql-dsn <dsn>"); err != nil {
					return err
				}
			}
			stats, err := runDeadLetterReconcile(cmd.Context(), a, opts, dryRun)
			if err != nil {
				return err
			}
			_ = batchSize
			return a.emit(stats)
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Report the diff without writing SQL rows")
	cmd.Flags().IntVar(&batchSize, "batch-size", 100, "Batch size hint for the projection scan")
	cmd.Flags().StringVar(&opts.redisAddr, "redis-addr", "", "Redis address (env: XFLOW_REDIS_ADDR)")
	cmd.Flags().StringVar(&opts.mysqlDSN, "mysql-dsn", "", "MySQL DSN (env: XFLOW_MYSQL_DSN)")
	return cmd
}

type reconcileStats struct {
	Scanned   int  `json:"scanned"`
	Projected int  `json:"projected"`
	Skipped   int  `json:"skipped"`
	Failed    int  `json:"failed"`
	DryRun    bool `json:"dry_run"`
}

func runDeadLetterReconcile(ctx context.Context, a *app, opts *deadLetterOptions, dryRun bool) (reconcileStats, error) {
	if opts.mysqlDSN == "" {
		return reconcileStats{}, usageError("--mysql-dsn (or XFLOW_MYSQL_DSN) is required for reconcile", "")
	}
	if opts.redisAddr == "" {
		return reconcileStats{}, usageError("--redis-addr (or XFLOW_REDIS_ADDR) is required for reconcile", "")
	}
	provider, err := mysqlstore.New(opts.mysqlDSN)
	if err != nil {
		return reconcileStats{}, fmt.Errorf("open mysql: %w", err)
	}
	projector := control.NewReceiptProjector(provider)
	b, err := distributed.New(opts.redisAddr, nil, distributed.WithConsumer(false))
	if err != nil {
		return reconcileStats{}, fmt.Errorf("connect redis %q: %w", opts.redisAddr, err)
	}
	defer closeRedis(b)
	reader, err := receiptReaderFor(b.State())
	if err != nil {
		return reconcileStats{}, err
	}
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	stats := reconcileStats{DryRun: dryRun}
	err = reader.ScanReplayReceipts(runCtx, func(r engine.ReplayReceipt) error {
		stats.Scanned++
		if r.AuditID == "" {
			stats.Skipped++
			return nil
		}
		if dryRun {
			_, lookupErr := provider.AuditByReceiptAuditID(runCtx, r.AuditID)
			if lookupErr == nil {
				stats.Skipped++
				return nil
			}
			stats.Projected++
			return nil
		}
		appended, perr := projector.Project(runCtx, r)
		if perr != nil {
			stats.Failed++
			_, _ = fmt.Fprintf(os.Stderr, "reconcile: project receipt %s failed: %v\n", r.AuditID, perr)
			return nil
		}
		if appended {
			stats.Projected++
		} else {
			stats.Skipped++
		}
		return nil
	})
	if err != nil {
		return reconcileStats{}, err
	}
	return stats, nil
}

func receiptReaderFor(state any) (engine.ReplayReceiptReader, error) {
	reader, ok := state.(engine.ReplayReceiptReader)
	if !ok {
		return nil, fmt.Errorf("StateStore %T does not implement ReplayReceiptReader: local backend state is process-local and cannot be reconciled from a separate process", state)
	}
	return reader, nil
}

// break-glass path -------------------------------------------------------

type deadLetterClient interface {
	List(ctx context.Context, execID, namespaceName string, page engine.DeadLetterPage) (engine.DeadLetterList, error)
	Replay(ctx context.Context, principal control.DeadLetterReplayPrincipal, req engine.ReplayDeadLetterRequest) (engine.ReplayDeadLetterResult, error)
}

type breakGlassDeadLetterClient struct {
	mgr *control.DeadLetterManager
}

func openBreakGlassDeadLetterClient(addr string) (deadLetterClient, func(), error) {
	if addr == "" {
		return nil, nil, usageError("--redis-addr (or XFLOW_REDIS_ADDR) is required with --break-glass", "")
	}
	_, _ = fmt.Fprintln(os.Stderr, "WARNING: --break-glass bypasses the management API and its authorization/metrics/audit outlet.")
	b, err := distributed.New(addr, nil, distributed.WithConsumer(false))
	if err != nil {
		return nil, nil, fmt.Errorf("connect redis %q: %w", addr, err)
	}
	state, ok := b.State().(engine.DeadLetterStore)
	if !ok {
		closeRedis(b)
		return nil, nil, fmt.Errorf("StateStore %T does not implement DeadLetterStore", b.State())
	}
	audit := control.NewStdoutDeadLetterAuditSink(func(line string) { _, _ = fmt.Fprintln(os.Stderr, line) })
	return &breakGlassDeadLetterClient{mgr: control.NewDeadLetterManager(state, nil, audit)}, func() { closeRedis(b) }, nil
}

func (c *breakGlassDeadLetterClient) List(ctx context.Context, execID, namespaceName string, page engine.DeadLetterPage) (engine.DeadLetterList, error) {
	return c.mgr.List(namespace.WithNamespace(ctx, namespace.Namespace(namespaceName)), types.ExecutionID(execID), page)
}

func (c *breakGlassDeadLetterClient) Replay(ctx context.Context, principal control.DeadLetterReplayPrincipal, req engine.ReplayDeadLetterRequest) (engine.ReplayDeadLetterResult, error) {
	return c.mgr.Replay(namespace.WithNamespace(ctx, namespace.Namespace(principal.Namespace)), principal, req)
}

func replayResultJSON(res engine.ReplayDeadLetterResult) map[string]any {
	return map[string]any{
		"outcome":     string(res.Outcome),
		"audit_id":    res.AuditID,
		"execution":   string(res.ExecutionID),
		"node":        res.NodeID,
		"activation":  res.ActivationID,
		"occurred_at": time.Now().UTC().Format(time.RFC3339Nano),
	}
}

func closeRedis(b *distributed.Backend) {
	if client, ok := b.RedisClient().(*redis.Client); ok {
		_ = client.Close()
	}
}
