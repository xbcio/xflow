package execution

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

func TestSecretCollectorIgnoresGenericCredentialFields(t *testing.T) {
	c := newSecretCollector()
	c.addCredentialMap(map[string]any{
		"token":    "tok-12345",
		"password": "pw-67890",
		"dsn":      "user:secret@tcp(db:3306)/xflow",
		"driver":   "postgres",
		"region":   "us-east-1",
		"host":     "db.internal",
		"username": "operator",
	})

	got := c.list()
	joined := strings.Join(got, "\n")
	for _, want := range []string{"tok-12345", "pw-67890", "user:secret@tcp(db:3306)/xflow"} {
		if !strings.Contains(joined, want) {
			t.Errorf("collector omitted secret %q; got %v", want, got)
		}
	}
	for _, unwanted := range []string{"postgres", "us-east-1", "db.internal", "operator"} {
		if strings.Contains(joined, unwanted) {
			t.Errorf("collector included generic field %q; got %v", unwanted, got)
		}
	}
}

func TestSecretCollectorScansSecretDescriptorParams(t *testing.T) {
	c := newSecretCollector()
	desc := types.Descriptor{Params: []types.ParamSpec{
		{Name: "url"},
		{Name: "options", Type: types.ParamObject, Fields: []types.ParamSpec{
			{Name: "api_key", Secret: true},
			{Name: "timeout"},
		}},
	}}
	c.addSecretParams(desc, map[string]any{
		"url": "https://example.test",
		"options": map[string]any{
			"api_key": "ak-secret-1",
			"timeout": "10s",
		},
	})
	got := strings.Join(c.list(), "\n")
	if !strings.Contains(got, "ak-secret-1") {
		t.Fatalf("secret param not collected: %v", c.list())
	}
	if strings.Contains(got, "10s") || strings.Contains(got, "example.test") {
		t.Fatalf("non-secret params were collected: %v", c.list())
	}
}

func TestScrubClassifiedErrorClonesWithoutMutatingOriginal(t *testing.T) {
	original := types.NewPermanentError("test.secret", "token tok-12345 was rejected")
	original.Details = map[string]any{"dsn": "user:pw-67890@tcp(db)/x"}

	c := newSecretCollector()
	c.addCredentialMap(map[string]any{"token": "tok-12345", "dsn": "user:pw-67890@tcp(db)/x"})
	scrubbed := c.scrubError(original)

	var got *types.ClassifiedError
	if !errors.As(scrubbed, &got) {
		t.Fatalf("scrubbed error = %T, want *types.ClassifiedError", scrubbed)
	}
	if strings.Contains(got.Message, "tok-12345") || strings.Contains(got.Message, "pw-67890") {
		t.Fatalf("scrubbed message still carries a secret: %q", got.Message)
	}
	if got.Message == "" || !strings.Contains(got.Message, redactedValue) {
		t.Fatalf("scrubbed message = %q, want a redaction marker", got.Message)
	}
	if !strings.Contains(original.Message, "tok-12345") {
		t.Fatal("scrubbing mutated the original ClassifiedError")
	}
	if !strings.Contains(original.Details["dsn"].(string), "pw-67890") {
		t.Fatal("scrubbing mutated the original ClassifiedError.Details")
	}
}

func TestScrubTaskResultRedactsOutputAndError(t *testing.T) {
	c := newSecretCollector()
	c.addCredentialMap(map[string]any{"token": "tok-12345"})
	result := engine.TaskResult{
		Output: &types.Output{Data: map[string]any{
			"token": "tok-12345",
			"safe":  "hello",
			"nested": []any{
				map[string]any{"authorization": "Bearer tok-12345"},
			},
		}},
		Error: types.NewTransientError("x", "server echoed tok-12345"),
	}
	scrubbed := c.scrubTaskResult(result)
	if got := scrubbed.Output.Data["token"]; got != redactedValue {
		t.Fatalf("token = %#v, want %q", got, redactedValue)
	}
	if got := scrubbed.Output.Data["safe"]; got != "hello" {
		t.Fatalf("safe = %#v, want unchanged", got)
	}
	nested := scrubbed.Output.Data["nested"].([]any)[0].(map[string]any)
	if got := nested["authorization"]; got != "Bearer "+redactedValue {
		t.Fatalf("nested authorization = %#v", got)
	}
	if strings.Contains(scrubbed.Error.Error(), "tok-12345") {
		t.Fatalf("error still carries secret: %v", scrubbed.Error)
	}
	if strings.Contains(result.Error.Error(), redactedValue) {
		t.Fatal("scrubbing mutated the original error")
	}
}

type credPolicyProbeHandler struct {
	lastCred map[string]any
	lastPol  *types.CredentialPolicy
}

func (h *credPolicyProbeHandler) Descriptor() types.Descriptor {
	return types.Descriptor{Type: "test.cred-policy"}
}

func (h *credPolicyProbeHandler) Execute(_ context.Context, input *types.Input) (*types.Output, error) {
	h.lastCred = input.Credential("db")
	h.lastPol = input.CredentialPolicy("db")
	return &types.Output{Data: map[string]any{"present": h.lastCred != nil}}, nil
}

func TestRunnerNamespacedCredentialsFailClosed(t *testing.T) {
	h := &credPolicyProbeHandler{}
	runner := NewRunner(singleHandlerRegistry{handler: h}, WithNamespacedCredentials(map[namespace.Namespace]map[string]map[string]any{
		"tenant-a": {"db": {"dsn": "user:pass@tcp(db)/a"}},
	}))

	lease := func(ns namespace.Namespace) *engine.TaskLease {
		execID := "exec-" + string(ns)
		id := types.ExecutionID(execID)
		return &engine.TaskLease{
			Task:      engine.Task{ExecutionID: id, NodeName: "db"},
			Input:     &types.Input{ExecutionID: execID, NodeName: "db"},
			NodeType:  "xflow.database",
			Namespace: ns,
		}
	}
	if _, err := runner.Execute(context.Background(), lease("tenant-a")); err != nil {
		t.Fatalf("tenant-a execute: %v", err)
	}
	if h.lastCred == nil {
		t.Fatal("tenant-a credential missing")
	}
	if _, err := runner.Execute(context.Background(), lease("tenant-b")); err != nil {
		t.Fatalf("tenant-b execute: %v", err)
	}
	if h.lastCred != nil {
		t.Fatalf("tenant-b resolved a credential despite namespaced-only config: %#v", h.lastCred)
	}
}

func TestRunnerCredentialPolicyAllowedNodeTypes(t *testing.T) {
	h := &credPolicyProbeHandler{}
	runner := NewRunner(singleHandlerRegistry{handler: h},
		WithCredentialResolver(func(namespace.Namespace, string) map[string]any {
			return map[string]any{"dsn": "user:pass@tcp(db)/x"}
		}),
		WithCredentialPolicies(map[string]types.CredentialPolicy{
			"db": {AllowedNodeTypes: []string{"xflow.database"}},
		}),
	)

	lease := &engine.TaskLease{
		Task:     engine.Task{ExecutionID: "exec-policy", NodeName: "worker"},
		Input:    &types.Input{ExecutionID: "exec-policy", NodeName: "worker"},
		NodeType: "xflow.script",
	}
	if _, err := runner.Execute(context.Background(), lease); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if h.lastCred != nil {
		t.Fatalf("a database credential was injected into xflow.script: %#v", h.lastCred)
	}
	if h.lastPol == nil || !h.lastPol.AllowsNodeType("xflow.database") {
		t.Fatalf("policy was not exposed to the handler: %#v", h.lastPol)
	}
}
