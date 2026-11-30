// Package nativeroute resolves the runner features an xflow.native node needs.
//
// The node runs a binary in a sandbox, so its task may only go to a runner that
// advertises the sandbox and the binary's CPU architecture. The architecture is
// recorded on the artifact when it is uploaded (store.ArtifactAttrs); this
// package reads it back at workflow admission so the compiler can attach the
// requirement. It exists so the server (service/apiserver) and the embedded SDK
// engine share one rule, while engine/ stays free of ext/ and store/.
package nativeroute

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

const (
	// NodeType is the node type this package routes. It equals
	// ext/native.NodeType.
	NodeType = "xflow.native"
	// FeatureSandbox is the capability feature a runner advertises once its
	// sandbox self-check passed (ext/native.CapabilitySandbox).
	FeatureSandbox = "native.sandbox.v1"
	// ArchFeaturePrefix is followed by a GOARCH name: "arch.amd64".
	ArchFeaturePrefix = "arch."
)

var digestRe = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// ErrUnroutable wraps every failure to resolve a native node's features. It
// is a definition problem the author can fix, not a server fault.
var ErrUnroutable = errors.New("xflow.native cannot be routed")

// Features returns the runner features nd needs: nil for any node that is not
// xflow.native, otherwise the sandbox feature and the architecture feature of
// the binary its artifact_digest names in namespace ns.
//
// It fails when the digest is not a literal sha256 digest, is unknown in ns, is
// not a native artifact, or has no recorded architecture. Admission must not
// guess: a binary leased to a runner of the wrong architecture fails with an
// exec error at run time, after the workflow was accepted.
func Features(ctx context.Context, artifacts *store.ArtifactStore, ns string, nd types.NodeDef) ([]string, error) {
	if nd.Type != NodeType {
		return nil, nil
	}
	digest, _ := nd.Parameters["artifact_digest"].(string)
	if !digestRe.MatchString(digest) {
		return nil, fmt.Errorf("%w: artifact_digest must be a literal sha256:<64 lowercase hex> digest", ErrUnroutable)
	}
	if artifacts == nil {
		return nil, fmt.Errorf("%w: this server has no artifact store to resolve the binary's architecture", ErrUnroutable)
	}
	attrs, found, supported, err := artifacts.LookupAttrs(ctx, ns, digest)
	if err != nil {
		return nil, err
	}
	switch {
	case !supported:
		return nil, fmt.Errorf("%w: the artifact index cannot report artifact kind or architecture", ErrUnroutable)
	case !found:
		return nil, fmt.Errorf("%w: artifact %s is not uploaded in this namespace", ErrUnroutable, digest)
	case attrs.Kind != "native":
		return nil, fmt.Errorf("%w: artifact %s is not a native binary (upload it with kind=native)", ErrUnroutable, digest)
	case attrs.Arch == "":
		return nil, fmt.Errorf("%w: artifact %s has no recorded architecture; upload it again", ErrUnroutable, digest)
	}
	return []string{FeatureSandbox, ArchFeaturePrefix + attrs.Arch}, nil
}
