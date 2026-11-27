// Package main implements the xflow command line client.
//
// The CLI is split along two planes. The top-level command tree is the
// agent-facing workflow/execution surface; every platform administration and
// direct-Redis/MySQL maintenance command lives under `xflow ops`.
package main

import (
	"fmt"
	"io"
	"os"
	"strings"
)

func main() {
	os.Exit(runCLI(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// runCLI is the testable entry point: it never calls os.Exit and always
// returns an exit code in 0..8.
func runCLI(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	a := newApp(stdin, stdout, stderr)
	root := a.newRootCommand()
	root.SetArgs(args)
	err := root.Execute()
	if err == nil {
		return exitOK
	}
	if strings.Contains(err.Error(), "unknown command") {
		err = usageWithCause(err.Error(), err)
	}
	a.writeError(err)
	return codeOf(err)
}

// writeError renders a failure. stdout stays untouched (it is reserved for
// data); the structured envelope goes to stderr. On a TTY a compact,
// human-readable line is used instead.
func (a *app) writeError(err error) {
	cli := asCLIError(err)
	if a.useJSONErrors() {
		env := map[string]any{
			"success":   false,
			"code":      cli.Kind,
			"message":   cli.Message,
			"retryable": cli.Retryable,
			"trace_id":  cli.TraceID,
		}
		if cli.Details != nil {
			env["details"] = cli.Details
		}
		if cli.Hint != "" {
			env["hint"] = cli.Hint
		}
		if data, mErr := marshalCompact(env); mErr == nil {
			_, _ = fmt.Fprintln(a.stderr, string(data))
			return
		}
	}
	if cli.Hint != "" {
		_, _ = fmt.Fprintf(a.stderr, "xflow: %s\nhint: %s\n", cli.Message, cli.Hint)
		return
	}
	_, _ = fmt.Fprintf(a.stderr, "xflow: %s\n", cli.Message)
}

func asCLIError(err error) *cliError {
	var cli *cliError
	if ok := asError(err, &cli); ok {
		return cli
	}
	return &cliError{
		Code:    codeOf(err),
		Kind:    "error",
		Message: err.Error(),
	}
}
