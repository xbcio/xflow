package apiserver

import (
	"github.com/xbcio/xflow/execution"
	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/types"
)

// declaredNodeVersion is the version every Config.NodeDescriptors entry is
// published under. A declared type has no handler to report a version, and the
// declared node types (xflow.native) have a single version.
const declaredNodeVersion = 1

func cloneDescriptors(in []types.Descriptor) []types.Descriptor {
	if len(in) == 0 {
		return nil
	}
	out := make([]types.Descriptor, len(in))
	for i, d := range in {
		out[i] = d.Clone()
	}
	return out
}

// declaredDescriptorLookup resolves a descriptor from base first and, on a
// miss, from the declared set. The registry stays authoritative: a type this
// process registered a handler for is never shadowed by a declaration.
func declaredDescriptorLookup(base execution.DescriptorLookup, declared []types.Descriptor) execution.DescriptorLookup {
	if len(declared) == 0 {
		return base
	}
	return func(nodeType string, version int) (types.Descriptor, bool) {
		if d, ok := base(nodeType, version); ok {
			return d, true
		}
		if version != 0 && version != declaredNodeVersion {
			return types.Descriptor{}, false
		}
		for _, d := range declared {
			if d.Type == nodeType {
				return d.Clone(), true
			}
		}
		return types.Descriptor{}, false
	}
}

// withDeclaredNodes appends the declared descriptors whose (type, version) the
// registry view does not already carry.
func withDeclaredNodes(out []registry.RegisteredDescriptor, declared []types.Descriptor) []registry.RegisteredDescriptor {
	for _, d := range declared {
		dup := false
		for _, have := range out {
			if have.Type == d.Type && have.Version == declaredNodeVersion {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, registry.RegisteredDescriptor{Type: d.Type, Version: declaredNodeVersion, Descriptor: d.Clone()})
		}
	}
	return out
}
