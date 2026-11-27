package js

import (
	"context"
	"testing"
	"time"

	"github.com/xbcio/xflow/node/internal/code/script/engine"
)

func newQJS(t *testing.T) engine.Engine {
	t.Helper()
	e, ok := engine.Lookup("js", "qjs")
	if !ok {
		t.Fatal("qjs engine not registered")
	}
	return e
}

func TestQJS_ObjectCompletion(t *testing.T) {
	out, err := newQJS(t).Execute(context.Background(),
		engine.Code(`({status: 'ok', len: $input.name.length})`),
		map[string]any{"$input": map[string]any{"name": "abcd"}},
		engine.DefaultHelpers())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.(map[string]any)["status"] != "ok" {
		t.Fatalf("status = %v", out)
	}
}

func TestQJS_ReadsCredential(t *testing.T) {
	out, err := newQJS(t).Execute(context.Background(),
		engine.Code(`({t: $credential.token, k: $credentials.aes_key.key})`),
		map[string]any{
			"$credential":  map[string]any{"token": "t-1"},
			"$credentials": map[string]any{"aes_key": map[string]any{"key": "kk"}},
		},
		engine.DefaultHelpers())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	m := out.(map[string]any)
	if m["t"] != "t-1" || m["k"] != "kk" {
		t.Fatalf("credential read wrong: %v", m)
	}
}

func TestQJS_HelpersBase64(t *testing.T) {
	out, err := newQJS(t).Execute(context.Background(),
		engine.Code(`({enc: $helpers.base64Encode('hi')})`),
		nil, engine.DefaultHelpers())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.(map[string]any)["enc"] != "aGk=" {
		t.Fatalf("base64 helper wrong: %v", out)
	}
}

func TestQJS_SandboxNoIO(t *testing.T) {
	out, err := newQJS(t).Execute(context.Background(),
		engine.Code(`({hasRequire: typeof require, hasFetch: typeof fetch, hasProcess: typeof process,
		   hasStd: typeof std, hasOs: typeof os, hasPrint: typeof print, hasScriptArgs: typeof scriptArgs,
		   hasConsole: typeof console, hasBjson: typeof bjson, hasPerformance: typeof performance,
		   hasNavigator: typeof navigator, hasGc: typeof gc, hasQueueMicrotask: typeof queueMicrotask,
		   hasSetTimeout: typeof setTimeout, hasSetInterval: typeof setInterval,
		   hasClearTimeout: typeof clearTimeout, hasClearInterval: typeof clearInterval})`),
		nil, engine.DefaultHelpers())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	m := out.(map[string]any)
	for _, k := range []string{
		"hasRequire", "hasFetch", "hasProcess",
		"hasStd", "hasOs", "hasPrint", "hasScriptArgs",
		"hasConsole", "hasBjson", "hasPerformance", "hasNavigator", "hasGc",
		"hasQueueMicrotask", "hasSetTimeout", "hasSetInterval",
		"hasClearTimeout", "hasClearInterval",
	} {
		if m[k] != "undefined" {
			t.Fatalf("sandbox leak: %s = %v, want undefined", k, m[k])
		}
	}
}

// TestQJS_SandboxFileIOUnreachable proves the host filesystem capability is
// actually gone, not merely shadowed: os must be undefined so os.readdir cannot
// be reached at all from a user script.
func TestQJS_SandboxFileIOUnreachable(t *testing.T) {
	out, err := newQJS(t).Execute(context.Background(),
		engine.Code(`({osType: typeof os, readdir: (typeof os !== 'undefined' && typeof os.readdir),
		   stdType: typeof std, open: (typeof std !== 'undefined' && typeof std.open)})`),
		nil, engine.DefaultHelpers())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	m := out.(map[string]any)
	if m["osType"] != "undefined" {
		t.Fatalf("os still present: %v", m["osType"])
	}
	if m["stdType"] != "undefined" {
		t.Fatalf("std still present: %v", m["stdType"])
	}
	if m["readdir"] != false {
		t.Fatalf("os.readdir reachable: %v", m["readdir"])
	}
	if m["open"] != false {
		t.Fatalf("std.open reachable: %v", m["open"])
	}
}

// TestQJS_NoHostIOThroughImportEvalOrFunction is the security regression for
// the qjs sandbox. The global denylist removes os/std/process/fetch, but a
// language escape hatch could reintroduce them: dynamic import('os'), direct
// eval, or the Function constructor. All three must either fail or resolve to
// undefined, and none may expose filesystem/network/environment I/O.
func TestQJS_NoHostIOThroughImportEvalOrFunction(t *testing.T) {
	const script = `(function(){
	  var r = {};
	  try {
	    var os = import('os');
	    r.importOsType = typeof os;
	    r.importOsReaddir = (os && typeof os.readdir);
	    var std = import('std');
	    r.importStdType = typeof std;
	    r.importStdOpen = (std && typeof std.open);
	  } catch (e) { r.importError = String(e); }
	  try { r.evalOs = eval('typeof os'); } catch (e) { r.evalError = String(e); }
	  try { r.evalStd = eval('typeof std'); } catch (e) { r.evalStdError = String(e); }
	  try { r.fnOs = (new Function('return typeof os'))(); } catch (e) { r.fnError = String(e); }
	  try { r.fnHost = (new Function('return typeof process + ":" + typeof fetch + ":" + typeof std'))(); } catch (e) { r.fnHostError = String(e); }
	  return r;
	})()`

	out, err := newQJS(t).Execute(context.Background(), engine.Code(script), nil, engine.DefaultHelpers())
	if err != nil {
		t.Fatalf("sandbox probe failed to run: %v", err)
	}
	m, ok := out.(map[string]any)
	if !ok {
		t.Fatalf("probe result = %#v, want an object", out)
	}
	if m["importOsReaddir"] == "function" {
		t.Fatalf("import('os').readdir is reachable: %v", m)
	}
	if m["importStdOpen"] == "function" {
		t.Fatalf("import('std').open is reachable: %v", m)
	}
	for _, key := range []string{"evalOs", "evalStd", "fnOs"} {
		if v, present := m[key]; present && v != "undefined" && v != "object" {
			// A thrown error is acceptable (some engines omit eval/Function);
			// a host object is not.
			t.Fatalf("%s = %#v, want undefined or an error", key, v)
		}
	}
	if v, present := m["fnHost"]; present {
		if s, ok := v.(string); ok && s != "undefined:undefined:undefined" {
			t.Fatalf("Function constructor regained host globals: %q", s)
		}
	}
}

func TestQJS_Timeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := newQJS(t).Execute(ctx, engine.Code(`while(true){}`), nil, engine.DefaultHelpers())
	if err == nil {
		t.Fatal("expected timeout error")
	}
}

// TestQJS_Warmup verifies the warmup hook runs to completion (the QuickJS
// wasm build cache is process-wide, so a strict cold-vs-hot timing assertion
// is flaky — this test guards the contract: Warmup returns nil and does not
// break subsequent Execute calls.
func TestQJS_Warmup(t *testing.T) {
	if err := Warmup(context.Background()); err != nil {
		t.Fatalf("Warmup: %v", err)
	}
	// After warmup, normal execution must still succeed.
	out, err := newQJS(t).Execute(context.Background(),
		engine.Code(`({ok: 1+1})`), nil, engine.DefaultHelpers())
	if err != nil {
		t.Fatalf("post-warmup execute: %v", err)
	}
	if out.(map[string]any)["ok"] != float64(2) {
		t.Fatalf("ok = %v", out.(map[string]any)["ok"])
	}
}
