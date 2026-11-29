package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
)

func newAuthCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "auth",
		Short: "Authenticate and inspect the current credential",
	}
	cmd.AddCommand(newAuthLoginCommand(a))
	cmd.AddCommand(newAuthLogoutCommand(a))
	cmd.AddCommand(newAuthWhoamiCommand(a))
	return cmd
}

func newAuthLoginCommand(a *app) *cobra.Command {
	var withToken bool
	var credentialsFile string
	cmd := &cobra.Command{
		Use:   "login --with-token",
		Short: "Install a bearer token from stdin into a 0600 credentials file",
		Long: `Read a bearer token from stdin and write it to a 0600 credentials file.

The token is never accepted as a command-line argument (where it would leak
through shell history and process listings) and is never written to the
plaintext config file. The selected profile's token_file setting is updated to
point at the credentials file.`,
		Args: noArgs(),
		RunE: func(_ *cobra.Command, _ []string) error {
			if !withToken {
				return usageError("auth login requires --with-token", "Pipe the token: printf '%s' \"$TOKEN\" | xflow auth login --with-token")
			}
			data, err := io.ReadAll(a.stdin)
			if err != nil {
				return err
			}
			token := strings.TrimSpace(string(data))
			if token == "" {
				return usageError("stdin carried no token", "Pipe the token value, not an empty stream.")
			}
			path := credentialsFile
			if path == "" {
				path, err = credentialsPathFor(a.profileName)
				if err != nil {
					return err
				}
			}
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				return err
			}
			if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
				return err
			}
			// WriteFile does not chmod an existing file; make the 0600
			// contract explicit even when overwriting.
			if err := os.Chmod(path, 0o600); err != nil {
				return err
			}
			doc, err := a.loadConfigDocument()
			if err != nil {
				return err
			}
			doc.ensure()
			doc.profile(a.profileName)["token_file"] = path
			if err := a.persistConfig(); err != nil {
				return err
			}
			return a.emit(map[string]any{"logged_in": true, "profile": a.profileName, "token_file": path})
		},
	}
	cmd.Flags().BoolVar(&withToken, "with-token", false, "Read the token from stdin (required)")
	cmd.Flags().StringVar(&credentialsFile, "credentials-file", "", "Credentials file path (default: next to the config file)")
	return cmd
}

func newAuthLogoutCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "logout",
		Short: "Remove the selected profile's credentials",
		Args:  noArgs(),
		RunE: func(_ *cobra.Command, _ []string) error {
			doc, err := a.loadConfigDocument()
			if err != nil {
				return err
			}
			doc.ensure()
			values := doc.Profiles[a.profileName]
			path := ""
			if values != nil {
				path = values["token_file"]
			}
			removed := false
			if path != "" {
				shared := false
				for name, other := range doc.Profiles {
					if name != a.profileName && other["token_file"] == path {
						shared = true
						break
					}
				}
				if !shared {
					err = os.Remove(path)
					switch {
					case err == nil:
						removed = true
					case !errors.Is(err, os.ErrNotExist):
						return err
					}
				}
			}
			if values != nil {
				delete(values, "token_file")
			}
			if err := a.persistConfig(); err != nil {
				return err
			}
			return a.emit(map[string]any{"logged_out": true, "profile": a.profileName, "removed_file": removed})
		},
	}
}

func newAuthWhoamiCommand(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "whoami",
		Short: "Show the server-verified identity, namespace and scopes",
		Args:  noArgs(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			remote, err := a.remote()
			if err != nil {
				return err
			}
			defer remote.Stop()
			user, err := remote.GetCurrentUser(cmd.Context())
			if err != nil {
				return fromRemoteError(err)
			}
			return a.emit(user)
		},
	}
}
