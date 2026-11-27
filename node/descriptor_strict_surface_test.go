package node

import (
	"testing"

	"github.com/xbcio/xflow/types"
)

func descriptorParam(t *testing.T, typ, name string) types.ParamSpec {
	t.Helper()
	specs, ok := BuiltinParamSpecs("", typ, 1)
	if !ok {
		t.Fatalf("%s is not a builtin action", typ)
	}
	for _, spec := range specs {
		if spec.Name == name {
			return spec
		}
	}
	t.Fatalf("%s.%s is not declared", typ, name)
	return types.ParamSpec{}
}

func TestStrictParamSurfaceForHTTP(t *testing.T) {
	body := descriptorParam(t, "xflow.http", "body")
	if body.Type != types.ParamAny {
		t.Fatalf("xflow.http.body Type = %q, want any (the handler encodes arrays and primitives)", body.Type)
	}
	options := descriptorParam(t, "xflow.http", "options")
	for _, name := range []string{"timeout", "max_response_bytes", "disable_redirect", "insecure_skip_verify"} {
		found := false
		for _, f := range options.Fields {
			if f.Name == name {
				found = true
			}
		}
		if !found {
			t.Errorf("xflow.http.options does not declare %q; a typo cannot be caught", name)
		}
	}
}

func TestStrictParamSurfaceForGRPCAndBrowser(t *testing.T) {
	grpcOptions := descriptorParam(t, "xflow.grpc", "options")
	names := map[string]bool{}
	for _, f := range grpcOptions.Fields {
		names[f.Name] = true
	}
	for _, want := range []string{"timeout", "tls"} {
		if !names[want] {
			t.Errorf("xflow.grpc.options does not declare %q", want)
		}
	}

	for _, top := range []string{"plan", "harvest", "ttl"} {
		spec := descriptorParam(t, "xflow.browser.cdp", top)
		if len(spec.Fields) == 0 {
			t.Errorf("xflow.browser.cdp.%s has no Fields; a typo inside it is invisible", top)
		}
	}
}

func TestScriptDescriptorIsOpenAndDeclaresTimeout(t *testing.T) {
	var desc types.Descriptor
	for _, p := range builtinDescribers() {
		if d := p.Descriptor(); d.Type == "xflow.script" {
			desc = d
			break
		}
	}
	if desc.Type == "" {
		t.Fatal("xflow.script descriptor not found")
	}
	if !desc.AdditionalProperties {
		t.Fatal("xflow.script must be AdditionalProperties: its handler accepts arbitrary top-level params")
	}
	found := false
	for _, spec := range desc.Params {
		if spec.Name == "timeout" {
			found = true
			if spec.Type != types.ParamAny {
				t.Fatalf("xflow.script.timeout Type = %q, want any (handler accepts seconds or a duration string)", spec.Type)
			}
		}
	}
	if !found {
		t.Fatal("xflow.script does not declare timeout; strict validation would report it")
	}
}
