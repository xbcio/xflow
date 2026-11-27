package main

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/xbcio/xflow/sdk/xflow"
)

const (
	cliVersion = "2.0.0"
	cliCommit  = "dev"
	apiCompat  = "v1"
)

type globalFlags struct {
	api            string
	tokenFile      string
	profile        string
	output         string
	quiet          bool
	fields         string
	maxBytes       int
	requestTimeout time.Duration
	yes            bool
	noColor        bool
}

type app struct {
	stdin     io.Reader
	stdout    io.Writer
	stderr    io.Writer
	stdinTTY  bool
	stdoutTTY bool

	g globalFlags

	configDoc *configDocument

	apiBase        string
	profileName    string
	outputFormat   string
	fields         [][]string
	fieldNames     []string
	maxBytes       int
	requestTimeout time.Duration
	token          string
	tokenLoaded    bool
}

func newApp(stdin io.Reader, stdout, stderr io.Writer) *app {
	if stdin == nil {
		stdin = os.Stdin
	}
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	return &app{
		stdin:     stdin,
		stdout:    stdout,
		stderr:    stderr,
		stdinTTY:  isTerminal(stdin),
		stdoutTTY: isTerminal(stdout),
		g: globalFlags{
			output:         "auto",
			requestTimeout: 30 * time.Second,
		},
		outputFormat:   "auto",
		requestTimeout: 30 * time.Second,
	}
}

func isTerminal(v any) bool {
	f, ok := v.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

func (a *app) configPath() string {
	return configPath()
}

func (a *app) newRootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:           "xflow",
		Short:         "XFlow agent-first workflow and execution CLI",
		SilenceUsage:  true,
		SilenceErrors: true,
		Long: `XFlow command line client.

The top-level commands are the workflow and execution surface: auth, config,
workflow, run, overview, node, schema, version and completion. Every platform
administration or direct storage maintenance command lives under "ops".`,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateSingleStdin(cmd); err != nil {
				return err
			}
			return a.resolveGlobals(cmd)
		},
	}
	root.SetOut(a.stdout)
	root.SetErr(a.stderr)
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return usageWithCause(err.Error(), err)
	})

	pf := root.PersistentFlags()
	pf.StringVar(&a.g.api, "api", "", "Control-plane API base URL (env: XFLOW_API, fallback XFLOW_API_ADDR)")
	pf.StringVar(&a.g.tokenFile, "token-file", "", "Path to a 0600 bearer-token file; '-' reads stdin (env: XFLOW_TOKEN_FILE)")
	pf.StringVar(&a.g.profile, "profile", "", "Connection profile name (env: XFLOW_PROFILE; default: selected profile)")
	pf.StringVarP(&a.g.output, "output", "o", "auto", "Output format: auto, json, jsonl, yaml, table, quiet (env: XFLOW_OUTPUT)")
	pf.BoolVarP(&a.g.quiet, "quiet", "q", false, "Print identifiers only; equivalent to --output quiet")
	pf.StringVar(&a.g.fields, "fields", "", "Comma-separated field projection, e.g. id,status or nodes.*.status")
	pf.IntVar(&a.g.maxBytes, "max-bytes", 0, "Compress the result to at most N bytes of valid JSON (env: XFLOW_MAX_BYTES)")
	pf.DurationVar(&a.g.requestTimeout, "request-timeout", 30*time.Second, "Timeout for one ordinary API request (env: XFLOW_REQUEST_TIMEOUT)")
	pf.BoolVarP(&a.g.yes, "yes", "y", false, "Confirm destructive operations; required in non-TTY mode")
	pf.BoolVar(&a.g.noColor, "no-color", false, "Disable ANSI color (env: NO_COLOR, CLICOLOR=0, TERM=dumb)")

	root.AddCommand(newAuthCommand(a))
	root.AddCommand(newConfigCommand(a))
	root.AddCommand(newWorkflowCommand(a))
	root.AddCommand(newRunCommand(a))
	root.AddCommand(newOverviewCommand(a))
	root.AddCommand(newNodeCommand(a))
	root.AddCommand(newSchemaCommand(a))
	root.AddCommand(newVersionCommand(a))
	root.AddCommand(newCompletionCommand(root))
	root.AddCommand(newOpsCommand(a))
	return root
}

func (a *app) resolveGlobals(cmd *cobra.Command) error {
	doc, err := a.loadConfigDocument()
	if err != nil {
		return err
	}

	profile := a.g.profile
	if profile == "" {
		profile = os.Getenv("XFLOW_PROFILE")
	}
	if profile == "" {
		profile = doc.CurrentProfile
	}
	if profile == "" {
		profile = "default"
	}
	a.profileName = profile
	values := doc.Profiles[profile]

	api := a.g.api
	if !flagChanged(cmd, "api") {
		api = firstNonEmpty(os.Getenv("XFLOW_API"), os.Getenv("XFLOW_API_ADDR"), values["api"])
	}
	a.apiBase = strings.TrimRight(api, "/")

	output := a.g.output
	if !flagChanged(cmd, "output") {
		output = firstNonEmpty(os.Getenv("XFLOW_OUTPUT"), values["output"], "auto")
	}
	if a.g.quiet {
		if a.g.fields != "" {
			return usageError("--quiet cannot be combined with --fields", "Pick one output shape: quiet identifiers, or projected data.")
		}
		if flagChanged(cmd, "output") && output != "quiet" {
			return usageError("--quiet cannot be combined with a non-quiet --output", "Use --quiet alone, or remove it and choose an --output format.")
		}
		output = "quiet"
	}
	switch output {
	case "auto", "json", "jsonl", "yaml", "table", "quiet":
	default:
		return usageError(fmt.Sprintf("invalid --output %q", output), "Use auto, json, jsonl, yaml, table or quiet.")
	}
	a.outputFormat = output

	if a.g.fields != "" {
		fields, names, err := parseFieldList(a.g.fields)
		if err != nil {
			return err
		}
		a.fields = fields
		a.fieldNames = names
	}

	maxBytes := a.g.maxBytes
	if !flagChanged(cmd, "max-bytes") {
		if v := firstNonEmpty(os.Getenv("XFLOW_MAX_BYTES"), values["max_bytes"]); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 0 {
				return usageError(fmt.Sprintf("invalid XFLOW_MAX_BYTES/max_bytes %q", v), "Use a non-negative integer.")
			}
			maxBytes = n
		}
	}
	if maxBytes < 0 {
		return usageError("--max-bytes must not be negative", "")
	}
	a.maxBytes = maxBytes

	timeout := a.g.requestTimeout
	if !flagChanged(cmd, "request-timeout") {
		if v := firstNonEmpty(os.Getenv("XFLOW_REQUEST_TIMEOUT"), values["request_timeout"]); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				return usageError(fmt.Sprintf("invalid XFLOW_REQUEST_TIMEOUT/request_timeout %q", v), "Use a positive Go duration such as 30s.")
			}
			timeout = d
		}
	}
	if timeout <= 0 {
		return usageError("--request-timeout must be positive", "")
	}
	a.requestTimeout = timeout

	noColor := a.g.noColor
	if !flagChanged(cmd, "no-color") {
		noColor = envBool("NO_COLOR") || os.Getenv("CLICOLOR") == "0" || os.Getenv("TERM") == "dumb" ||
			strings.EqualFold(values["no_color"], "true")
	}
	a.g.noColor = noColor
	return nil
}

func envBool(name string) bool {
	v, ok := os.LookupEnv(name)
	if !ok {
		return false
	}
	if v == "" {
		return true // NO_COLOR convention: presence disables color
	}
	b, err := strconv.ParseBool(v)
	return err == nil && b
}

func flagChanged(cmd *cobra.Command, name string) bool {
	if cmd.Flags().Lookup(name) == nil {
		return false
	}
	return cmd.Flags().Changed(name)
}

// validateSingleStdin enforces the one-stdin-consumer rule. A command that
// reads "-" from more than one flag would silently hand the second reader an
// empty stream, so it is rejected before anything runs.
func validateSingleStdin(cmd *cobra.Command) error {
	var names []string
	seen := map[string]bool{}
	addIfEmpty := func(f *pflag.Flag) {
		if seen[f.Name] || !f.Changed {
			return
		}
		seen[f.Name] = true
		if flagClaimsStdin(f) {
			names = append(names, "--"+f.Name)
		}
	}
	cmd.Flags().VisitAll(addIfEmpty)
	cmd.InheritedFlags().VisitAll(addIfEmpty)
	if len(names) > 1 {
		return usageError("more than one flag claims stdin ('-')",
			"Only one of "+strings.Join(names, ", ")+" may read stdin per invocation.")
	}
	return nil
}

func flagClaimsStdin(f *pflag.Flag) bool {
	value := strings.TrimSpace(f.Value.String())
	if value == "-" {
		return true
	}
	// Slice-valued flags render as [a b]; stdin is a single-element claim.
	if strings.HasPrefix(value, "[") && strings.HasSuffix(value, "]") {
		parts := strings.Fields(strings.Trim(value, "[]"))
		for _, p := range parts {
			if p == "-" {
				return true
			}
		}
	}
	return false
}

func (a *app) remote() (*xflow.Remote, error) {
	if a.apiBase == "" {
		return nil, usageError("no API endpoint configured", "Set --api, XFLOW_API, or `xflow config set api <url>`.")
	}
	token, err := a.loadToken()
	if err != nil {
		return nil, err
	}
	return xflow.NewRemote(a.apiBase,
		xflow.WithRemoteToken(token),
		xflow.WithRemoteTimeout(a.requestTimeout),
	)
}

func (a *app) api() (*apiClient, error) {
	if a.apiBase == "" {
		return nil, usageError("no API endpoint configured", "Set --api, XFLOW_API, or `xflow config set api <url>`.")
	}
	token, err := a.loadToken()
	if err != nil {
		return nil, err
	}
	return newAPIClient(a.apiBase, token, a.requestTimeout), nil
}

func (a *app) loadToken() (string, error) {
	if a.tokenLoaded {
		return a.token, nil
	}
	a.tokenLoaded = true
	doc, err := a.loadConfigDocument()
	if err != nil {
		return "", err
	}
	values := doc.Profiles[a.profileName]

	tokenFile := a.g.tokenFile
	if tokenFile == "" {
		tokenFile = os.Getenv("XFLOW_TOKEN_FILE")
	}
	if tokenFile == "" {
		tokenFile = values["token_file"]
	}

	if tokenFile == "-" {
		data, err := io.ReadAll(a.stdin)
		if err != nil {
			return "", fmt.Errorf("read token from stdin: %w", err)
		}
		a.token = strings.TrimSpace(string(data))
		return a.token, nil
	}
	if tokenFile != "" {
		info, err := os.Stat(tokenFile)
		if err != nil {
			return "", usageError(fmt.Sprintf("cannot read token file %s", tokenFile), "Create it with `xflow auth login --with-token` or fix --token-file.")
		}
		if info.Mode().Perm()&0o077 != 0 {
			return "", usageError(fmt.Sprintf("token file %s has permissions %04o; 0600 is required", tokenFile, info.Mode().Perm()),
				fmt.Sprintf("Run `chmod 600 %s` and retry.", tokenFile))
		}
		data, err := os.ReadFile(tokenFile)
		if err != nil {
			return "", fmt.Errorf("read token file: %w", err)
		}
		a.token = strings.TrimSpace(string(data))
		return a.token, nil
	}
	if v := firstNonEmpty(os.Getenv("XFLOW_TOKEN"), os.Getenv("XFLOW_API_TOKEN")); v != "" {
		a.token = v
		return a.token, nil
	}
	if envName := values["token_env"]; envName != "" {
		a.token = os.Getenv(envName)
	}
	return a.token, nil
}

func (a *app) useJSONErrors() bool {
	if !a.stdoutTTY || !a.isTerminalStderr() {
		return true
	}
	return a.outputFormat == "json" || a.outputFormat == "jsonl" || a.outputFormat == "yaml"
}

func (a *app) isTerminalStderr() bool {
	f, ok := a.stderr.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

func (a *app) requireYes(target, action string) error {
	if a.g.yes {
		return nil
	}
	hint := fmt.Sprintf("Re-run with -y: xflow %s -y", action)
	if target != "" {
		hint = fmt.Sprintf("Re-run with -y: %s -y", action)
	}
	if !a.stdinTTY || !a.stdoutTTY {
		return usageError("confirmation required for "+target, hint)
	}
	_, _ = fmt.Fprintf(a.stderr, "About to %s %s. Type 'yes' to continue: ", action, target)
	var answer string
	if _, err := fmt.Fscanln(a.stdin, &answer); err != nil {
		return usageError("confirmation not provided", hint)
	}
	if strings.TrimSpace(answer) != "yes" {
		return usageError("confirmation declined", "")
	}
	return nil
}

func noArgs() cobra.PositionalArgs {
	return func(_ *cobra.Command, args []string) error {
		if len(args) != 0 {
			return usageErrf("expected no arguments, got %d", len(args))
		}
		return nil
	}
}

func exactArgs(n int) cobra.PositionalArgs {
	return func(_ *cobra.Command, args []string) error {
		if len(args) != n {
			return usageErrf("expected %d argument(s), got %d", n, len(args))
		}
		return nil
	}
}

func rangeArgs(min, max int) cobra.PositionalArgs {
	return func(_ *cobra.Command, args []string) error {
		if len(args) < min || len(args) > max {
			return usageErrf("expected between %d and %d arguments, got %d", min, max, len(args))
		}
		return nil
	}
}
