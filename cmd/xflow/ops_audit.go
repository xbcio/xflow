package main

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/xbcio/xflow/backend/providers/distributed"
	"github.com/xbcio/xflow/service/control"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/store/sqlstore/mysqlstore"
)

const auditReconcileSweepCap = 10000

func newOpsAuditCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "audit",
		Short: "Audit-log maintenance (storage-direct)",
	}
	cmd.AddCommand(newOpsAuditReconcileCommand(a))
	return cmd
}

type auditOptions struct {
	redisAddr  string
	mysqlDSN   string
	batch      int
	backlogAge time.Duration
	dryRun     bool
}

func newOpsAuditReconcileCommand(a *app) *cobra.Command {
	opts := &auditOptions{}
	cmd := &cobra.Command{
		Use:   "reconcile",
		Short: "Settle audit admissions whose outcome audit was lost",
		Long: `Scan the durable audit log for admitted mutations that never received an
outcome row, consult authoritative execution state in Redis, and append the
missing outcome idempotently. It never re-executes a mutation.

--dry-run classifies without writing. A non-dry-run pass requires -y in non-TTY
mode.`,
		Args: noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts.redisAddr = resolveEnvFlag(cmd, "redis-addr", "XFLOW_REDIS_ADDR", "")
			opts.mysqlDSN = resolveEnvFlag(cmd, "mysql-dsn", "XFLOW_MYSQL_DSN", "")
			if !opts.dryRun {
				if err := a.requireYes("audit admissions", "xflow ops audit reconcile --redis-addr <addr> --mysql-dsn <dsn>"); err != nil {
					return err
				}
			}
			return runAuditReconcile(cmd.Context(), a, opts)
		},
	}
	cmd.Flags().StringVar(&opts.redisAddr, "redis-addr", "", "Redis address holding authoritative execution state (env: XFLOW_REDIS_ADDR)")
	cmd.Flags().StringVar(&opts.mysqlDSN, "mysql-dsn", "", "MySQL DSN holding the durable audit log (env: XFLOW_MYSQL_DSN)")
	cmd.Flags().IntVar(&opts.batch, "batch-size", control.DefaultReconcileBatch, "Admissions to scan per sweep")
	cmd.Flags().IntVar(&opts.batch, "batch", control.DefaultReconcileBatch, "Alias for --batch-size")
	cmd.Flags().DurationVar(&opts.backlogAge, "backlog-age", control.DefaultReconcileBacklog, "Age before an admission is presumed orphaned")
	cmd.Flags().BoolVar(&opts.dryRun, "dry-run", false, "Probe and classify without appending any row")
	return cmd
}

func runAuditReconcile(ctx context.Context, a *app, opts *auditOptions) error {
	if opts.mysqlDSN == "" {
		return usageError("--mysql-dsn (or XFLOW_MYSQL_DSN) is required", "")
	}
	if opts.redisAddr == "" {
		return usageError("--redis-addr (or XFLOW_REDIS_ADDR) is required", "")
	}
	if opts.batch <= 0 {
		return usageError("--batch-size must be positive", "")
	}
	if opts.backlogAge <= 0 {
		return usageError("--backlog-age must be positive", "")
	}
	provider, err := mysqlstore.New(opts.mysqlDSN)
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	b, err := distributed.New(opts.redisAddr, nil, distributed.WithConsumer(false))
	if err != nil {
		return fmt.Errorf("connect redis %q: %w", opts.redisAddr, err)
	}
	defer closeRedis(b)
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	return reconcileAudit(runCtx, a, provider, control.NewExecutionAuthority(b.State()), opts)
}

type auditReconcileCollector struct {
	scanned        int
	reconciled     int
	failed         int
	indeterminate  int
	errors         int
	lastCandidates int
	scanErr        error
}

func (c *auditReconcileCollector) OnReconcileScan(_ context.Context, candidates int, _ time.Duration, err error) {
	c.scanned += candidates
	c.lastCandidates = candidates
	if err != nil {
		c.scanErr = err
	}
}

func (c *auditReconcileCollector) OnReconcileSettled(_ context.Context, outcome string, _ bool, _ int64) {
	switch outcome {
	case store.AuditOutcomeReconciled:
		c.reconciled++
	case store.AuditOutcomeFailed:
		c.failed++
	}
}

func (c *auditReconcileCollector) OnReconcileSkipped(context.Context, string)      { c.indeterminate++ }
func (c *auditReconcileCollector) OnReconcileError(context.Context, string, error) { c.errors++ }
func (c *auditReconcileCollector) OnReconcileBacklog(context.Context, time.Duration, int) {
}

type auditReconcileStats struct {
	Scanned              int  `json:"scanned"`
	Reconciled           int  `json:"reconciled"`
	Failed               int  `json:"failed"`
	SkippedIndeterminate int  `json:"skipped_indeterminate"`
	Errors               int  `json:"errors"`
	PendingBefore        int  `json:"pending_before"`
	PendingAfter         int  `json:"pending_after"`
	DryRun               bool `json:"dry_run"`
}

func reconcileAudit(ctx context.Context, a *app, reconciler store.AuditReconciler, authority control.AdmissionAuthority, opts *auditOptions) error {
	before := time.Now().Add(-opts.backlogAge)
	pendingBefore, _, err := reconciler.CountUnreconciledAdmissions(ctx, before)
	if err != nil {
		return fmt.Errorf("audit reconcile: count pending admissions: %w", err)
	}
	collector := &auditReconcileCollector{}
	worker := control.NewAuditReconcileWorker(reconciler, authority, control.AuditReconcileConfig{
		Batch:      opts.batch,
		BacklogAge: opts.backlogAge,
		DryRun:     opts.dryRun,
		Observer:   collector,
	})
	for sweep := 0; sweep < auditReconcileSweepCap; sweep++ {
		worker.ReconcileOnce(ctx)
		if collector.scanErr != nil {
			return fmt.Errorf("audit reconcile: scan pending admissions: %w", collector.scanErr)
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("audit reconcile: %w", err)
		}
		if collector.lastCandidates < opts.batch {
			break
		}
	}
	pendingAfter, _, err := reconciler.CountUnreconciledAdmissions(ctx, time.Now().Add(-opts.backlogAge))
	if err != nil {
		return fmt.Errorf("audit reconcile: count remaining admissions: %w", err)
	}
	return a.emit(auditReconcileStats{
		Scanned: collector.scanned, Reconciled: collector.reconciled, Failed: collector.failed,
		SkippedIndeterminate: collector.indeterminate, Errors: collector.errors,
		PendingBefore: pendingBefore, PendingAfter: pendingAfter, DryRun: opts.dryRun,
	})
}
