package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

// configKeys is the complete allowlist accepted by `xflow config set`. The
// short list is the security boundary: a token must never be written to the
// plaintext config, so `token` is deliberately absent and rejected like any
// other unknown key.
var configKeys = []string{
	"api",
	"token_file",
	"token_env",
	"output",
	"request_timeout",
	"max_bytes",
	"no_color",
}

func isConfigKey(key string) bool {
	for _, k := range configKeys {
		if k == key {
			return true
		}
	}
	return false
}

type configDocument struct {
	CurrentProfile string                       `yaml:"current_profile,omitempty"`
	Profiles       map[string]map[string]string `yaml:"profiles,omitempty"`
}

func (c *configDocument) ensure() {
	if c.Profiles == nil {
		c.Profiles = map[string]map[string]string{}
	}
	if c.CurrentProfile == "" {
		c.CurrentProfile = "default"
	}
}

func (c *configDocument) profile(name string) map[string]string {
	c.ensure()
	if c.Profiles[name] == nil {
		c.Profiles[name] = map[string]string{}
	}
	return c.Profiles[name]
}

func configPath() string {
	if v := os.Getenv("XFLOW_CONFIG_FILE"); v != "" {
		return v
	}
	dir, err := os.UserConfigDir()
	if err != nil || dir == "" {
		dir = filepath.Join(os.Getenv("HOME"), ".config")
	}
	return filepath.Join(dir, "xflow", "config.yaml")
}

// credentialsPathFor returns the default credentials file for a profile.
// XFLOW_CREDENTIALS_FILE is an explicit override and is used as-is. Otherwise
// profile "default" keeps "credentials" and every other profile gets its own
// "credentials-<profile>" file so logins never overwrite each other.
func credentialsPathFor(profile string) (string, error) {
	if v := os.Getenv("XFLOW_CREDENTIALS_FILE"); v != "" {
		return v, nil
	}
	dir := filepath.Dir(configPath())
	if profile == "" || profile == "default" {
		return filepath.Join(dir, "credentials"), nil
	}
	if err := validateProfileName(profile); err != nil {
		return "", err
	}
	return filepath.Join(dir, "credentials-"+profile), nil
}

// validateProfileName rejects names that cannot be embedded safely in a file
// name: separators, "..", and anything outside letters, digits, '.', '_', '-'.
func validateProfileName(name string) error {
	if name == "" || strings.Contains(name, "..") || strings.HasPrefix(name, ".") {
		return usageErrf("invalid profile name %q", name)
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
		default:
			return usageError("invalid profile name "+strconv.Quote(name), "Use letters, digits, '.', '_' and '-' only.")
		}
	}
	return nil
}

func loadConfig(path string) (*configDocument, error) {
	doc := &configDocument{}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			doc.ensure()
			return doc, nil
		}
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	if len(data) > 0 {
		if err := yaml.Unmarshal(data, doc); err != nil {
			return nil, fmt.Errorf("parse config %s: %w", path, err)
		}
	}
	doc.ensure()
	return doc, nil
}

func saveConfig(path string, doc *configDocument) error {
	doc.ensure()
	data, err := yaml.Marshal(doc)
	if err != nil {
		return fmt.Errorf("encode config: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create config directory: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("install config: %w", err)
	}
	return nil
}

func (a *app) loadConfigDocument() (*configDocument, error) {
	if a.configDoc != nil {
		return a.configDoc, nil
	}
	path := a.configPath()
	doc, err := loadConfig(path)
	if err != nil {
		return nil, err
	}
	a.configDoc = doc
	return doc, nil
}

func (a *app) persistConfig() error {
	if a.configDoc == nil {
		return nil
	}
	return saveConfig(a.configPath(), a.configDoc)
}

func newConfigCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "config",
		Short: "Manage named connection profiles (never stores tokens)",
		Long: `Manage the local profile file (~/.config/xflow/config.yaml).

Profiles hold only non-secret settings: api, token_file, token_env, output,
request_timeout, max_bytes and no_color. Tokens are never written here; use
"xflow auth login --with-token" to install a 0600 credentials file.`,
	}
	cmd.AddCommand(newConfigListCommand(a))
	cmd.AddCommand(newConfigUseCommand(a))
	cmd.AddCommand(newConfigGetCommand(a))
	cmd.AddCommand(newConfigSetCommand(a))
	cmd.AddCommand(newConfigUnsetCommand(a))
	cmd.AddCommand(newConfigDeleteCommand(a))
	return cmd
}

func newConfigListCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List profiles and their settings",
		Args:    noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			doc, err := a.loadConfigDocument()
			if err != nil {
				return err
			}
			doc.ensure()
			profiles := map[string]any{}
			for name, values := range doc.Profiles {
				profiles[name] = values
			}
			return a.emit(map[string]any{
				"current_profile": doc.CurrentProfile,
				"profiles":        profiles,
			})
		},
	}
}

func newConfigUseCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "use <profile>",
		Short: "Select the active profile",
		Args:  exactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			doc, err := a.loadConfigDocument()
			if err != nil {
				return err
			}
			doc.ensure()
			doc.profile(args[0])
			doc.CurrentProfile = args[0]
			if err := a.persistConfig(); err != nil {
				return err
			}
			return a.emit(map[string]any{"current_profile": args[0]})
		},
	}
}

func newConfigGetCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "get <key>",
		Short: "Read one setting from the selected profile",
		Args:  exactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			if !isConfigKey(args[0]) {
				return usageError(fmt.Sprintf("unknown config key %q", args[0]),
					"Allowed keys: "+joinComma(configKeys)+". Tokens are never stored in config; use `xflow auth login --with-token`.")
			}
			doc, err := a.loadConfigDocument()
			if err != nil {
				return err
			}
			doc.ensure()
			profile := a.profileName
			return a.emit(map[string]any{
				"profile": profile,
				"key":     args[0],
				"value":   doc.Profiles[profile][args[0]],
			})
		},
	}
}

func newConfigSetCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "set <key> <value>",
		Short: "Write one setting (strict allowlist; no token key)",
		Args:  exactArgs(2),
		RunE: func(_ *cobra.Command, args []string) error {
			key, value := args[0], args[1]
			if !isConfigKey(key) {
				return usageError(fmt.Sprintf("unknown or forbidden config key %q", key),
					"Allowed keys: "+joinComma(configKeys)+". `token` is forbidden on purpose; use `xflow auth login --with-token`.")
			}
			if err := validateConfigValue(key, value); err != nil {
				return err
			}
			doc, err := a.loadConfigDocument()
			if err != nil {
				return err
			}
			doc.ensure()
			profile := a.profileName
			doc.profile(profile)[key] = value
			if err := a.persistConfig(); err != nil {
				return err
			}
			return a.emit(map[string]any{"profile": profile, "key": key, "value": value})
		},
	}
}

func newConfigUnsetCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "unset <key>",
		Short: "Remove one setting from the selected profile",
		Args:  exactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			if !isConfigKey(args[0]) {
				return usageError(fmt.Sprintf("unknown config key %q", args[0]),
					"Allowed keys: "+joinComma(configKeys)+".")
			}
			doc, err := a.loadConfigDocument()
			if err != nil {
				return err
			}
			doc.ensure()
			profile := a.profileName
			delete(doc.Profiles[profile], args[0])
			if err := a.persistConfig(); err != nil {
				return err
			}
			return a.emit(map[string]any{"profile": profile, "key": args[0], "unset": true})
		},
	}
}

func newConfigDeleteCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:     "delete <profile>",
		Aliases: []string{"rm"},
		Short:   "Delete a profile",
		Args:    exactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			doc, err := a.loadConfigDocument()
			if err != nil {
				return err
			}
			doc.ensure()
			name := args[0]
			delete(doc.Profiles, name)
			if doc.CurrentProfile == name {
				doc.CurrentProfile = "default"
				doc.profile("default")
			}
			if err := a.persistConfig(); err != nil {
				return err
			}
			return a.emit(map[string]any{"deleted": name, "current_profile": doc.CurrentProfile})
		},
	}
}

func validateConfigValue(key, value string) error {
	switch key {
	case "output":
		switch value {
		case "auto", "json", "jsonl", "yaml", "table", "quiet":
		default:
			return usageError(fmt.Sprintf("invalid output %q", value), "Use auto, json, jsonl, yaml, table or quiet.")
		}
	case "request_timeout":
		d, err := time.ParseDuration(value)
		if err != nil || d <= 0 {
			return usageError(fmt.Sprintf("invalid request_timeout %q", value), "Use a positive Go duration such as 30s or 1m.")
		}
	case "max_bytes":
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 {
			return usageError(fmt.Sprintf("invalid max_bytes %q", value), "Use a non-negative integer.")
		}
	case "no_color":
		if _, err := strconv.ParseBool(value); err != nil {
			return usageError(fmt.Sprintf("invalid no_color %q", value), "Use true or false.")
		}
	}
	return nil
}

func joinComma(values []string) string {
	sorted := append([]string(nil), values...)
	sort.Strings(sorted)
	out := ""
	for i, v := range sorted {
		if i > 0 {
			out += ", "
		}
		out += v
	}
	return out
}
