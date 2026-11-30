//go:build !linux

package sandbox

import (
	"context"
	"errors"
	"testing"
)

func TestUnsupportedPlatform(t *testing.T) {
	if _, err := New(Config{CgroupRoot: "/x"}); !errors.Is(err, ErrUnsupported) {
		t.Errorf("New: %v", err)
	}
	if err := SelfCheck(context.Background(), Config{CgroupRoot: "/x"}); !errors.Is(err, ErrUnsupported) {
		t.Errorf("SelfCheck: %v", err)
	}
	Init()
}
