package webhook

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	nodeinternal "github.com/xbcio/xflow/node/internal"
	"github.com/xbcio/xflow/node/registry"

	"github.com/spf13/cast"
	"github.com/xbcio/xflow/node/trigger/internal/emitonce"
	"github.com/xbcio/xflow/types"
)

const (
	defaultWebhookMaxBodyBytes = int64(1 << 20)
	// maxWebhookBodyBytesCeiling is the server-enforced hard cap. The DSL may
	// lower max_body_bytes but never raise it above this value; the compile
	// pass rejects a larger declaration under active compile limits, and this
	// clamp covers definitions that predate that check.
	maxWebhookBodyBytesCeiling = int64(4 << 20)
)

// clampWebhookMaxBodyBytes applies the hard cap to an already-resolved limit.
func clampWebhookMaxBodyBytes(max int64) int64 {
	if max <= 0 {
		return defaultWebhookMaxBodyBytes
	}
	if max > maxWebhookBodyBytesCeiling {
		return maxWebhookBodyBytesCeiling
	}
	return max
}

// Node is the xflow.trigger.webhook trigger: it registers an HTTP route on the
// host's WebhookRuntime and emits one TriggerEvent per accepted request.
type Node struct {
	nodeinternal.BaseTrigger
	MethodValue        string
	PathValue          string
	EventIDHeaderValue string
	MaxBodyBytesValue  int64
	SecretSupplyValue  string
}

// New returns a webhook trigger with the default 1 MiB body cap.
func New() *Node {
	return &Node{MaxBodyBytesValue: defaultWebhookMaxBodyBytes}
}

func (n *Node) Method(method string) *Node {
	n.MethodValue = method
	return n
}

func (n *Node) Path(path string) *Node {
	n.PathValue = path
	return n
}

func (n *Node) EventIDHeader(header string) *Node {
	n.EventIDHeaderValue = header
	return n
}

func (n *Node) MaxBodyBytes(max int64) *Node {
	n.MaxBodyBytesValue = max
	return n
}

// SecretSupply names the supply resource holding this entry's HMAC secret. It is
// read by the server hosting the route; see the secret_supply ParamSpec.
func (n *Node) SecretSupply(name string) *Node {
	n.SecretSupplyValue = name
	return n
}

func (n *Node) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.trigger.webhook",
		Kind:        types.NodeKindTrigger,
		DisplayName: "Webhook Trigger",
		Description: "由入站 HTTP 请求触发，可配置 HMAC 签名校验。",
		Category:    "trigger",
		Examples: []types.DescriptorExample{{
			Name:   "接收订单回调",
			Params: map[string]any{"method": "POST", "path": "/hooks/orders"},
		}},
		CardSummary: []string{"method+path", "secret_supply"},
		Params: []types.ParamSpec{
			{Name: "method", DisplayName: "Method", Type: types.ParamString, Required: true},
			{Name: "path", DisplayName: "Path", Type: types.ParamString, Required: true},
			{Name: "event_id_header", DisplayName: "Event ID Header", Type: types.ParamString},
			{Name: "max_body_bytes", DisplayName: "Max Body Bytes", Type: types.ParamNumber, Default: float64(defaultWebhookMaxBodyBytes)},
			// secret_supply names the supply resource holding this entry's HMAC
			// signing secret. It is read by the SERVER, not by this node: in a
			// cluster deployment the control plane serves the route (a runner has
			// no inbound address) and verifies the signature before admitting.
			// Declaring it here is what makes the secret part of the workflow's
			// configuration without being part of its definition — the definition
			// is listed, diffed and copied between environments, a supply is not.
			// It is not Required: a local-mode definition has no route to protect,
			// and cluster registration enforces the reference where it matters
			// (service/apiserver refuses to register a server-hosted webhook
			// without one). The value is a supply resource reference name, not
			// the secret itself, so the param carries the credential-select
			// widget for rendering the reference and stays unmarked by Secret.
			{Name: "secret_supply", DisplayName: "Secret Supply", Type: types.ParamString,
				Widget: nodeinternal.WidgetCredentialSelect},
		},
		Outputs: []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Docs: "Fires on one inbound HTTP request. Each delivery seeds the workflow with " +
			"`method`, `path`, and `body` (the raw request body as a string; parse it with " +
			"an expression or a function node). Request headers travel on the trigger " +
			"event, not in this data object.",
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"method": map[string]any{"type": "string"},
				"path":   map[string]any{"type": "string"},
				"body":   map[string]any{"type": "string", "description": "Raw request body."},
			},
		},
	}
}

func (n *Node) NodeType() string { return "xflow.trigger.webhook" }
func (n *Node) RawParams() any {
	max := clampWebhookMaxBodyBytes(n.MaxBodyBytesValue)
	params := map[string]any{
		"method":          n.MethodValue,
		"path":            n.PathValue,
		"event_id_header": n.EventIDHeaderValue,
		"max_body_bytes":  max,
	}
	// Omitted when unset, like cron's timezone: a definition that names no
	// secret is a definition whose parameters — and therefore whose workflow
	// hash — must stay what they were before the parameter existed. An empty
	// string would also be a value the server has to treat as absent, and one
	// spelling of "no secret" is better than two.
	if n.SecretSupplyValue != "" {
		params["secret_supply"] = n.SecretSupplyValue
	}
	return params
}
func (n *Node) OnError(s types.OnError) types.Builder {
	n.SetOnError(s)
	return n
}
func (n *Node) TriggerHandler() types.TriggerHandler { return n }

func init() { registry.RegisterTrigger(&Node{}) }

func (n *Node) Activate(ctx context.Context, in *types.TriggerActivateInput) (types.TriggerSubscription, error) {
	method := strings.ToUpper(in.GetString("method"))
	path := in.GetString("path")
	if method == "" || path == "" {
		return nil, fmt.Errorf("webhook method and path are required")
	}
	eventIDHeader := in.GetString("event_id_header")
	maxBodyBytes := webhookMaxBodyBytes(in.Params["max_body_bytes"])
	webhooks, err := in.Webhooks()
	if err != nil {
		return nil, err
	}
	return webhooks.Handle(method, path, func(reqCtx context.Context, req *http.Request) (*types.TriggerEvent, error) {
		body, err := readWebhookBody(req.Body, maxBodyBytes)
		if err != nil {
			return nil, err
		}
		headers := make(map[string]string, len(req.Header))
		for name, values := range req.Header {
			if len(values) > 0 {
				headers[name] = values[0]
			}
		}
		eventID := ""
		if eventIDHeader != "" {
			eventID = req.Header.Get(eventIDHeader)
		}
		if eventID == "" {
			sum := sha256.Sum256(body)
			eventID = hex.EncodeToString(sum[:]) + fmt.Sprintf("/%d", time.Now().Unix()/60)
		}
		event := &types.TriggerEvent{
			ID:      eventID,
			Kind:    "webhook",
			Source:  in.NodeName,
			Time:    time.Now(),
			Headers: headers,
			Data: map[string]any{
				"method": req.Method,
				"path":   req.URL.Path,
				"body":   string(body),
			},
			Raw: body,
		}
		// A failed emit releases the dedup claim, so the sender's retry is
		// processed instead of being answered as a duplicate for 24h. A
		// duplicate returns no error: an earlier delivery already handled it.
		_, err = emitonce.Emit(reqCtx, in, "trigger:"+string(in.WorkflowID)+":"+in.NodeName+":"+event.ID, 24*time.Hour, event)
		return event, err
	})
}

func webhookMaxBodyBytes(v any) int64 {
	n, err := cast.ToInt64E(v)
	if err == nil && n > 0 {
		return clampWebhookMaxBodyBytes(n)
	}
	return defaultWebhookMaxBodyBytes
}

func readWebhookBody(r io.Reader, max int64) ([]byte, error) {
	if r == nil {
		return nil, nil
	}
	max = clampWebhookMaxBodyBytes(max)
	limited := io.LimitReader(r, max+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > max {
		return nil, fmt.Errorf("webhook body exceeds %d bytes", max)
	}
	return body, nil
}
