package main

import (
	"os"

	"github.com/spf13/cobra"
)

// resolveEnvFlag returns the effective value of a connection flag: an
// explicitly set flag wins, then the environment, then the caller's fallback.
// Flag defaults stay literal so --help never prints a password-bearing DSN or
// Redis URL read from the environment.
func resolveEnvFlag(cmd *cobra.Command, name, envKey, fallback string) string {
	if cmd.Flags().Lookup(name) != nil && cmd.Flags().Changed(name) {
		if v, err := cmd.Flags().GetString(name); err == nil {
			return v
		}
	}
	if v := os.Getenv(envKey); v != "" {
		return v
	}
	return fallback
}
