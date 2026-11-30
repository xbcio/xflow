package runner

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	xflowsdk "github.com/xbcio/xflow/sdk/xflow"
)

// nativeFile mirrors the native: section. Quantities accept an integer byte
// count or a string with a Ki/Mi/Gi/Ti suffix ("4Gi").
type nativeFile struct {
	Enabled       *bool   `yaml:"enabled"`
	Sandbox       *string `yaml:"sandbox"`
	CgroupRoot    *string `yaml:"cgroup_root"`
	CacheDir      *string `yaml:"cache_dir"`
	CacheMaxBytes any     `yaml:"cache_max_bytes"`
	RootFS        struct {
		Mode *string `yaml:"mode"`
		Path *string `yaml:"path"`
	} `yaml:"rootfs"`
	Ceilings struct {
		CPU            *float64 `yaml:"cpu"`
		Memory         any      `yaml:"memory"`
		Pids           *int64   `yaml:"pids"`
		Tmp            any      `yaml:"tmp"`
		OpenFiles      *int64   `yaml:"open_files"`
		Timeout        *string  `yaml:"timeout"`
		MaxOutputBytes any      `yaml:"max_output_bytes"`
	} `yaml:"ceilings"`
}

// defaultNativeConfig is the disabled state with the spec defaults for the
// fields an operator may omit once enabled.
func defaultNativeConfig() xflowsdk.NativeConfig {
	return xflowsdk.NativeConfig{
		Sandbox:       xflowsdk.NativeSandboxNS,
		RootFSMode:    "host-libs",
		CacheMaxBytes: xflowsdk.DefaultNativeCacheMaxBytes,
	}
}

// parseNativeSection decodes the native: node strictly and layers it over base.
// Cross-field rules (required paths, rootfs mode vs path) are checked by
// xflowsdk.ValidateNativeConfig in validateRunnerConfig.
func parseNativeSection(node *yaml.Node, base xflowsdk.NativeConfig) (xflowsdk.NativeConfig, error) {
	raw, err := yaml.Marshal(node)
	if err != nil {
		return base, fmt.Errorf("native: %w", err)
	}
	var f nativeFile
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil && !errors.Is(err, io.EOF) {
		return base, fmt.Errorf("native: %w", err)
	}

	cfg := base
	if f.Enabled != nil {
		cfg.Enabled = *f.Enabled
	}
	if f.Sandbox != nil {
		cfg.Sandbox = *f.Sandbox
	}
	if f.CgroupRoot != nil {
		cfg.CgroupRoot = *f.CgroupRoot
	}
	if f.CacheDir != nil {
		cfg.CacheDir = *f.CacheDir
	}
	if f.CacheMaxBytes != nil {
		n, err := parseByteQuantity("native.cache_max_bytes", f.CacheMaxBytes)
		if err != nil {
			return base, err
		}
		cfg.CacheMaxBytes = n
	}
	if f.RootFS.Mode != nil {
		cfg.RootFSMode = *f.RootFS.Mode
	}
	if f.RootFS.Path != nil {
		cfg.RootFSPath = *f.RootFS.Path
	}
	c := &cfg.Ceilings
	if f.Ceilings.CPU != nil {
		if *f.Ceilings.CPU <= 0 || math.IsNaN(*f.Ceilings.CPU) || math.IsInf(*f.Ceilings.CPU, 0) {
			return base, fmt.Errorf("native.ceilings.cpu must be a positive number of cores: %v", *f.Ceilings.CPU)
		}
		c.CPU = *f.Ceilings.CPU
	}
	if f.Ceilings.Memory != nil {
		n, err := parseByteQuantity("native.ceilings.memory", f.Ceilings.Memory)
		if err != nil {
			return base, err
		}
		c.MemoryBytes = n
	}
	if f.Ceilings.Pids != nil {
		if *f.Ceilings.Pids <= 0 {
			return base, fmt.Errorf("native.ceilings.pids must be positive: %d", *f.Ceilings.Pids)
		}
		c.Pids = *f.Ceilings.Pids
	}
	if f.Ceilings.Tmp != nil {
		n, err := parseByteQuantity("native.ceilings.tmp", f.Ceilings.Tmp)
		if err != nil {
			return base, err
		}
		c.TmpBytes = n
	}
	if f.Ceilings.OpenFiles != nil {
		if *f.Ceilings.OpenFiles <= 0 {
			return base, fmt.Errorf("native.ceilings.open_files must be positive: %d", *f.Ceilings.OpenFiles)
		}
		c.OpenFiles = uint64(*f.Ceilings.OpenFiles)
	}
	if f.Ceilings.Timeout != nil {
		d, err := time.ParseDuration(*f.Ceilings.Timeout)
		if err != nil || d <= 0 {
			return base, fmt.Errorf("native.ceilings.timeout must be a positive duration such as \"10m\": %q", *f.Ceilings.Timeout)
		}
		c.Timeout = d
	}
	if f.Ceilings.MaxOutputBytes != nil {
		n, err := parseByteQuantity("native.ceilings.max_output_bytes", f.Ceilings.MaxOutputBytes)
		if err != nil {
			return base, err
		}
		c.MaxOutputBytes = n
	}
	return cfg, nil
}

var byteUnits = map[string]int64{"Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40}

// parseByteQuantity accepts a positive integer (bytes) or a string such as
// "512Mi" / "4Gi".
func parseByteQuantity(field string, v any) (int64, error) {
	bad := fmt.Errorf("%s must be a positive byte quantity such as 4Gi or 1073741824: %v", field, v)
	switch t := v.(type) {
	case int:
		if t <= 0 {
			return 0, bad
		}
		return int64(t), nil
	case int64:
		if t <= 0 {
			return 0, bad
		}
		return t, nil
	case string:
		s := strings.TrimSpace(t)
		mult, num := int64(1), s
		if len(s) > 2 {
			if m, ok := byteUnits[s[len(s)-2:]]; ok {
				mult, num = m, s[:len(s)-2]
			}
		}
		n, err := strconv.ParseInt(num, 10, 64)
		if err != nil || n <= 0 || n > math.MaxInt64/mult {
			return 0, bad
		}
		return n * mult, nil
	}
	return 0, bad
}
