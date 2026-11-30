//go:build !linux

package sandbox

import "context"

// New always fails on this platform: the sandbox needs Linux namespaces.
func New(cfg Config) (Sandbox, error) { return nil, ErrUnsupported }

// SelfCheck always fails on this platform.
func SelfCheck(ctx context.Context, cfg Config) error { return ErrUnsupported }

// Init is a no-op on this platform.
func Init() {}
