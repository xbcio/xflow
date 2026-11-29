package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/xbcio/xflow/sdk/xflow"
)

// Semantic exit codes (spec §5.3). They are part of the CLI contract: agents
// branch on the number and never parse the message.
const (
	exitOK          = 0
	exitServer      = 1
	exitUsage       = 2
	exitAuth        = 3
	exitNotFound    = 4
	exitConflict    = 5
	exitWaitTimeout = 6
	exitRateLimited = 7
	exitStateDrift  = 8
	// exitRunFailed means the execution ended in a terminal non-success status
	// (failed, canceled, timeout) under --exit-status. Exit 1 stays reserved for
	// server errors.
	exitRunFailed = 9
)

// cliError is the single error shape every command returns. It carries the
// information the stderr envelope needs and never a raw HTTP body.
type cliError struct {
	Code      int
	Kind      string
	Message   string
	Retryable bool
	TraceID   string
	Details   any
	Hint      string
	Cause     error
}

func (e *cliError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return fmt.Sprintf("command failed with exit code %d", e.Code)
}

func (e *cliError) Unwrap() error { return e.Cause }

func usageError(message, hint string) error {
	return &cliError{Code: exitUsage, Kind: "usage_error", Message: message, Hint: hint}
}

func usageErrf(format string, args ...any) error {
	return usageError(fmt.Sprintf(format, args...), "")
}

func usageWithCause(message string, cause error) error {
	if cause == nil {
		return &cliError{Code: exitUsage, Kind: "usage_error", Message: message}
	}
	return &cliError{Code: exitUsage, Kind: "usage_error", Message: message, Hint: cause.Error(), Cause: cause}
}

// exitErrorf builds a typed non-usage failure. It is used for the cases the
// HTTP status cannot express (state drift, wait timeout, confirmation).
func exitErrorf(code int, kind, format string, args ...any) error {
	return &cliError{Code: code, Kind: kind, Message: fmt.Sprintf(format, args...)}
}

func asError(err error, target **cliError) bool {
	return errors.As(err, target)
}

func codeOf(err error) int {
	if err == nil {
		return exitOK
	}
	var cli *cliError
	if errors.As(err, &cli) {
		return cli.Code
	}
	// Cobra's own arg/flag validation returns a plain error. Everything a
	// command's RunE produces that is not typed came from an internal
	// dependency (storage, encoding), which is a server/internal failure.
	return exitServer
}

// httpStatusExit maps an HTTP status to the semantic exit code.
func httpStatusExit(status int) int {
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return exitAuth
	case status == http.StatusNotFound:
		return exitNotFound
	case status == http.StatusConflict || status == http.StatusPreconditionFailed:
		return exitConflict
	case status == http.StatusTooManyRequests:
		return exitRateLimited
	case status >= 400 && status < 500:
		return exitUsage
	case status >= 500:
		return exitServer
	default:
		return exitServer
	}
}

func hintForStatus(status int, code string) string {
	switch status {
	case http.StatusUnauthorized:
		return "Run `xflow auth whoami` to check the configured credential."
	case http.StatusForbidden:
		return "Run `xflow auth whoami` and check the token's scopes and allowed_workflows."
	case http.StatusNotFound:
		return "Check the id and that the token's namespace owns it."
	case http.StatusConflict, http.StatusPreconditionFailed:
		return "Re-read the resource, then retry with the current revision or a new idempotency key."
	case http.StatusTooManyRequests:
		return "Respect Retry-After and retry with backoff."
	case http.StatusNotImplemented:
		if code == "runner_listing_unsupported" {
			return "This backend cannot enumerate runners; use `xflow ops runner get <id>` for a known runner."
		}
		return "This deployment does not support the operation."
	}
	if status >= 500 {
		return "The server failed or is temporarily unavailable; retry with backoff when retryable is true."
	}
	return "Fix the request as described; retrying it unchanged will fail the same way."
}

// fromRemoteError converts the SDK's error into the CLI's typed error.
func fromRemoteError(err error) error {
	if err == nil {
		return nil
	}
	var remoteErr *xflow.RemoteError
	if errors.As(err, &remoteErr) {
		details := any(nil)
		if len(remoteErr.Details) > 0 {
			details = rawJSON(remoteErr.Details)
		}
		if len(remoteErr.ParamIssues) > 0 {
			details = map[string]any{"param_issues": remoteErr.ParamIssues}
		}
		return &cliError{
			Code:      httpStatusExit(remoteErr.Status),
			Kind:      firstNonEmpty(remoteErr.Code, "remote_error"),
			Message:   firstNonEmpty(remoteErr.Message, remoteErr.Error()),
			Retryable: remoteErr.Retryable(),
			Details:   details,
			Hint:      hintForStatus(remoteErr.Status, remoteErr.Code),
			Cause:     err,
		}
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return &cliError{Code: exitServer, Kind: "request_timeout", Message: "request timed out", Retryable: true, Cause: err}
	}
	return &cliError{Code: exitServer, Kind: "server_error", Message: err.Error(), Retryable: true, Cause: err}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
