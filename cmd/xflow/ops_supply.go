package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/xbcio/xflow/service/crypto/masterkey"
	"github.com/xbcio/xflow/service/crypto/supplyenc"
	"github.com/xbcio/xflow/store/sqlstore"
	"github.com/xbcio/xflow/store/sqlstore/mysqlstore"
)

func newOpsSupplyCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "supply",
		Short: "Supply at-rest key inspection and resealing (storage-direct)",
	}
	cmd.AddCommand(newOpsSupplyKeysCommand(a))
	cmd.AddCommand(newOpsSupplyResealCommand(a))
	return cmd
}

type supplyKeysStatusOptions struct {
	mysqlDSN          string
	masterKeyFile     string
	masterKeyPrevFile string
	batchSize         int
	namespace         string
}

type supplyKeyStatusOutput struct {
	*sqlstore.SupplyKeyStatus
	PreviousKeyID string `json:"previous_key_id,omitempty"`
	Verified      bool   `json:"verified"`
}

func newSupplyKeyStatusOutput(status *sqlstore.SupplyKeyStatus, previousKeyID string) *supplyKeyStatusOutput {
	return &supplyKeyStatusOutput{
		SupplyKeyStatus: status,
		PreviousKeyID:   previousKeyID,
		Verified:        status.NeedsReseal == 0 && status.Unreadable == 0,
	}
}

func addSupplyKeysFlags(cmd *cobra.Command, opts *supplyKeysStatusOptions) {
	cmd.Flags().StringVar(&opts.mysqlDSN, "mysql-dsn", "", "MySQL DSN to inspect (env: XFLOW_MYSQL_DSN)")
	cmd.Flags().StringVar(&opts.masterKeyFile, "master-key-file", "", "0600 file holding the base64 current master key; XFLOW_MASTER_KEY takes precedence")
	cmd.Flags().StringVar(&opts.masterKeyPrevFile, "master-key-previous-file", "", "0600 file holding the previous master key; XFLOW_MASTER_KEY_PREVIOUS takes precedence")
	cmd.Flags().IntVar(&opts.batchSize, "batch-size", 100, "Row page size for the scan")
	cmd.Flags().StringVarP(&opts.namespace, "namespace", "n", "", "Limit the scan to one namespace")
}

func newOpsSupplyKeysCommand(a *app) *cobra.Command {
	opts := &supplyKeysStatusOptions{}
	cmd := &cobra.Command{
		Use:   "keys",
		Short: "Report the supply key distribution without writing anything",
		Args:  noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts.mysqlDSN = resolveEnvFlag(cmd, "mysql-dsn", "XFLOW_MYSQL_DSN", "")
			return runSupplyKeysStatus(cmd.Context(), a, opts)
		},
	}
	addSupplyKeysFlags(cmd, opts)
	status := &cobra.Command{
		Use:   "status",
		Short: "Report the supply key distribution (read-only)",
		Args:  noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts.mysqlDSN = resolveEnvFlag(cmd, "mysql-dsn", "XFLOW_MYSQL_DSN", "")
			return runSupplyKeysStatus(cmd.Context(), a, opts)
		},
	}
	addSupplyKeysFlags(status, opts)
	cmd.AddCommand(status)
	return cmd
}

func runSupplyKeysStatus(ctx context.Context, a *app, opts *supplyKeysStatusOptions) error {
	if opts.mysqlDSN == "" {
		return usageError("--mysql-dsn (or XFLOW_MYSQL_DSN) is required", "")
	}
	keys, err := buildResealKeys("supply keys", opts.masterKeyFile, opts.masterKeyPrevFile)
	if err != nil {
		return err
	}
	provider, err := mysqlstore.New(opts.mysqlDSN)
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	status, err := provider.InspectSupplyKeys(ctx, keys.atRest, sqlstore.SupplyKeyStatusOptions{
		BatchSize: opts.batchSize,
		Namespace: opts.namespace,
	})
	if status != nil {
		if werr := a.emit(newSupplyKeyStatusOutput(status, keys.previousKid)); werr != nil {
			return werr
		}
	}
	if err != nil {
		return fmt.Errorf("supply keys: %w", err)
	}
	if status != nil && status.Unreadable > 0 {
		return fmt.Errorf("supply keys: %d row(s) cannot be read with the configured key(s)", status.Unreadable)
	}
	return nil
}

type supplyResealOptions struct {
	mysqlDSN          string
	masterKeyFile     string
	masterKeyPrevFile string
	dryRun            bool
	batchSize         int
	namespace         string
}

func newOpsSupplyResealCommand(a *app) *cobra.Command {
	opts := &supplyResealOptions{}
	cmd := &cobra.Command{
		Use:   "reseal",
		Short: "Rewrite supply rows not sealed under the current at-rest key",
		Long: `Reseal every supply row that is not sealed under the current key.

A real pass verifies the result with a second read under the current key alone.
--dry-run classifies rows without writing. A non-dry-run pass requires -y in
non-TTY mode.`,
		Args: noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts.mysqlDSN = resolveEnvFlag(cmd, "mysql-dsn", "XFLOW_MYSQL_DSN", "")
			if !opts.dryRun {
				if err := a.requireYes("supply rows", "xflow ops supply reseal --mysql-dsn <dsn>"); err != nil {
					return err
				}
			}
			return runSupplyReseal(cmd.Context(), a, opts)
		},
	}
	cmd.Flags().StringVar(&opts.mysqlDSN, "mysql-dsn", "", "MySQL DSN to reseal (env: XFLOW_MYSQL_DSN)")
	cmd.Flags().StringVar(&opts.masterKeyFile, "master-key-file", "", "0600 file holding the base64 current master key; XFLOW_MASTER_KEY takes precedence")
	cmd.Flags().StringVar(&opts.masterKeyPrevFile, "master-key-previous-file", "", "0600 file holding the previous master key; XFLOW_MASTER_KEY_PREVIOUS takes precedence")
	cmd.Flags().BoolVar(&opts.dryRun, "dry-run", false, "Classify rows without writing anything")
	cmd.Flags().IntVar(&opts.batchSize, "batch-size", 100, "Row-ID page size for the scan")
	cmd.Flags().StringVarP(&opts.namespace, "namespace", "n", "", "Limit the pass to one namespace")
	return cmd
}

type resealKeyMaterial struct {
	atRest      *supplyenc.AtRest
	current     *supplyenc.AtRest
	currentKid  string
	previousKid string
}

func buildResealKeys(op, masterKeyFile, masterKeyPrevFile string) (*resealKeyMaterial, error) {
	mk, err := masterkey.Load(os.Getenv("XFLOW_MASTER_KEY"), masterKeyFile)
	if err != nil {
		if errors.Is(err, masterkey.ErrNotConfigured) {
			return nil, usageError(fmt.Sprintf("%s: no current master key configured", op),
				"Set XFLOW_MASTER_KEY or --master-key-file.")
		}
		return nil, err
	}
	currentDEK := mk.Derive(supplyenc.SupplyContentInfo)
	keys := &resealKeyMaterial{
		current:    supplyenc.NewAtRest(currentDEK),
		currentKid: supplyenc.KeyFromBytes(currentDEK).ID,
	}
	prev, err := masterkey.LoadPrevious(os.Getenv("XFLOW_MASTER_KEY_PREVIOUS"), masterKeyPrevFile, mk)
	switch {
	case errors.Is(err, masterkey.ErrNotConfigured):
		keys.atRest = keys.current
		return keys, nil
	case err != nil:
		return nil, err
	}
	previousDEK := prev.Derive(supplyenc.SupplyContentInfo)
	atRest, err := supplyenc.NewAtRestWithPrevious(currentDEK, previousDEK)
	if err != nil {
		return nil, err
	}
	keys.atRest = atRest
	keys.previousKid = supplyenc.KeyFromBytes(previousDEK).ID
	return keys, nil
}

type supplyResealOutput struct {
	*sqlstore.ResealReport
	Verification *supplyKeyStatusOutput `json:"verification,omitempty"`
}

func supplyResealVerificationError(v *supplyKeyStatusOutput) error {
	if v == nil || v.Verified {
		return nil
	}
	return fmt.Errorf(
		"supply reseal: post-apply verification failed: %d row(s) still need reseal and %d row(s) cannot be read under the current key",
		v.NeedsReseal, v.Unreadable,
	)
}

func runSupplyReseal(ctx context.Context, a *app, opts *supplyResealOptions) error {
	if opts.mysqlDSN == "" {
		return usageError("--mysql-dsn (or XFLOW_MYSQL_DSN) is required", "")
	}
	keys, err := buildResealKeys("supply reseal", opts.masterKeyFile, opts.masterKeyPrevFile)
	if err != nil {
		return err
	}
	provider, err := mysqlstore.New(opts.mysqlDSN, mysqlstore.WithSupplyEncryption(keys.atRest))
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	report, resealErr := provider.ResealSupplies(ctx, sqlstore.ResealOptions{
		BatchSize: opts.batchSize,
		DryRun:    opts.dryRun,
		Namespace: opts.namespace,
	})
	if report == nil {
		if resealErr != nil {
			return fmt.Errorf("supply reseal: %w", resealErr)
		}
		return errors.New("supply reseal: provider returned no reseal report")
	}
	output := &supplyResealOutput{ResealReport: report}
	var verificationErr error
	if !opts.dryRun && resealErr == nil {
		var status *sqlstore.SupplyKeyStatus
		status, verificationErr = provider.InspectSupplyKeys(ctx, keys.current, sqlstore.SupplyKeyStatusOptions{
			BatchSize: opts.batchSize,
			Namespace: opts.namespace,
		})
		if status != nil {
			output.Verification = newSupplyKeyStatusOutput(status, keys.previousKid)
		}
	}
	if werr := a.emit(output); werr != nil {
		return werr
	}
	if resealErr != nil {
		return fmt.Errorf("supply reseal: %w", resealErr)
	}
	if report.Failed > 0 {
		return fmt.Errorf("supply reseal: %d row(s) failed to reseal", report.Failed)
	}
	if verificationErr != nil {
		return fmt.Errorf("supply reseal: post-apply verification: %w", verificationErr)
	}
	return supplyResealVerificationError(output.Verification)
}
