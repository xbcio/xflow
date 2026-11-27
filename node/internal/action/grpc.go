package action

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"

	"github.com/xbcio/xflow/types"

	"time"

	"github.com/spf13/cast"
	"github.com/xbcio/xflow/internal/netguard"
	nodeinternal "github.com/xbcio/xflow/node/internal"
	"github.com/xbcio/xflow/node/registry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// GRPCNode implements xflow.grpc — executes a gRPC unary call.
type GRPCNode struct {
	nodeinternal.BaseNode
	Service string
	Method  string
	Host    string
	Request map[string]any
	Meta    map[string]any
	Options map[string]any
}

// GRPC creates a gRPC unary call node.
//
//	node.GRPC("inventory.InventoryService", "GetStock", "localhost:50051")
//
// The message contract is google.protobuf.Struct in both directions: the
// request object is sent as a Struct, and the service must answer with one.
// The response's fields become the node's output data (JSON types; finite
// numbers arrive as float64, non-finite ones as strings). Arbitrary protobuf
// message types are not supported -- the node has no descriptor source to
// build them from, and it cannot verify the response type: a service answering
// with a different message either fails to decode (classified transient as
// grpc.Internal) or decodes into wrong fields.
func GRPC(service, method, host string) *GRPCNode {
	return &GRPCNode{Service: service, Method: method, Host: host}
}

func (n *GRPCNode) SetRequest(r map[string]any) *GRPCNode  { n.Request = r; return n }
func (n *GRPCNode) SetMetadata(m map[string]any) *GRPCNode { n.Meta = m; return n }
func (n *GRPCNode) TLS(enabled bool) *GRPCNode {
	if n.Options == nil {
		n.Options = map[string]any{}
	}
	n.Options["tls"] = enabled
	return n
}
func (n *GRPCNode) Timeout(d string) *GRPCNode {
	if n.Options == nil {
		n.Options = map[string]any{}
	}
	n.Options["timeout"] = d
	return n
}

func (n *GRPCNode) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.grpc",
		DisplayName: "gRPC Call",
		Description: "调用 gRPC 服务方法，请求与响应均为结构化对象。",
		Category:    "action",
		Examples: []types.DescriptorExample{{
			Name: "基础调用",
			Params: map[string]any{
				"service": "inventory.InventoryService",
				"method":  "Get",
				"host":    "127.0.0.1:50051",
				"request": map[string]any{"id": "A-1"},
			},
		}},
		CardSummary: []string{"service+method", "host"},
		Params: []types.ParamSpec{
			{Name: "service", DisplayName: "Service", Type: types.ParamString, Required: true, Description: "Fully-qualified service name (e.g. inventory.InventoryService)",
				Group: "request"},
			{Name: "method", DisplayName: "Method", Type: types.ParamString, Required: true, Description: "RPC method name",
				Group: "request"},
			{Name: "host", DisplayName: "Host", Type: types.ParamString, Required: true, Description: "gRPC server host:port",
				Group: "request", Constraints: nodeinternal.Format(nodeinternal.FormatHostPort)},
			{Name: "request", DisplayName: "Request", Type: types.ParamObject, Required: false, Description: "Request message payload (sent as google.protobuf.Struct)",
				Group: "request"},
			{Name: "metadata", DisplayName: "Metadata", Type: types.ParamObject, Required: false, Description: "gRPC metadata (headers)",
				Group: "request"},
			{Name: "options", DisplayName: "Options", Type: types.ParamObject, Required: false, Description: "Dial/call options (timeout, tls, etc.)",
				Group: "advanced", Fields: []types.ParamSpec{
					{Name: "timeout", DisplayName: "Timeout", Type: types.ParamString, Description: "Dial/call timeout as a Go duration string", Widget: nodeinternal.WidgetDuration},
					{Name: "tls", DisplayName: "TLS", Type: types.ParamBool, Description: "Use TLS transport credentials"},
				}},
		},
		Groups: []types.GroupSpec{
			{Key: "request", DisplayName: "Request"},
			{Key: "advanced", DisplayName: "Advanced", Collapsed: true},
		},
		Inputs:  []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Outputs: []types.PortSpec{{Name: "main", DisplayName: "Main"}, {Name: "error", DisplayName: "Error"}},
		Docs: "Calls one gRPC method with a `google.protobuf.Struct` request. The response " +
			"is the server's Struct projected to JSON on `main`: an open object whose keys " +
			"depend on the service's own schema, so no fixed properties are declared.",
		OutputSchema: map[string]any{
			"type":                 "object",
			"additionalProperties": true,
			"description":          "The gRPC response Struct projected to JSON; keys depend on the called service.",
		},
	}
}

func (n *GRPCNode) NodeType() string { return "xflow.grpc" }
func (n *GRPCNode) OnError(s types.OnError) types.Builder {
	n.SetOnError(s)
	return n
}

func (n *GRPCNode) RawParams() any {
	params := map[string]any{
		"service": n.Service,
		"method":  n.Method,
		"host":    n.Host,
	}
	if n.Request != nil {
		params["request"] = n.Request
	}
	if n.Meta != nil {
		params["metadata"] = n.Meta
	}
	if n.Options != nil {
		params["options"] = n.Options
	}
	return params
}

func (n *GRPCNode) Execute(ctx context.Context, input *types.Input) (*types.Output, error) {
	host := cast.ToString(input.Params["host"])
	if host == "" {
		return nil, types.NewPermanentError("grpc.missing_host", "xflow.grpc: host parameter is required")
	}
	service := cast.ToString(input.Params["service"])
	if service == "" {
		return nil, types.NewPermanentError("grpc.missing_service", "xflow.grpc: service parameter is required")
	}
	method := cast.ToString(input.Params["method"])
	if method == "" {
		return nil, types.NewPermanentError("grpc.missing_method", "xflow.grpc: method parameter is required")
	}

	// Apply the hostname half of the egress policy before the resolver can
	// turn the name into an address. The dialer still validates every resolved
	// address, but a name that is not allowlisted should fail here, with the
	// host visible to the operator, rather than as a pre-resolved literal.
	if policy, ok := netguard.CurrentDialPolicy(); ok {
		hostOnly := host
		if h, _, err := net.SplitHostPort(host); err == nil {
			hostOnly = h
		}
		if err := netguard.CheckHost(policy, hostOnly); err != nil {
			return nil, types.NewPermanentError("grpc.host_not_allowed", err.Error())
		}
	}

	timeout := 30 * time.Second
	useTLS := false
	if options, ok := input.Params["options"].(map[string]any); ok {
		if t := cast.ToString(options["timeout"]); t != "" {
			if d, err := time.ParseDuration(t); err == nil {
				timeout = d
			}
		}
		useTLS = cast.ToBool(options["tls"])
	}
	if input.Timeout > 0 {
		timeout = input.Timeout
	}

	dialCtx, dialCancel := context.WithTimeout(ctx, timeout)
	defer dialCancel()

	dialOpts := []grpc.DialOption{}
	if useTLS {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{})))
	} else {
		if !netguard.PlaintextGRPCAllowed(host) {
			return nil, types.NewPermanentError("grpc.plaintext_forbidden",
				"plaintext gRPC is disabled by the AgentSafe policy for this host; enable tls or allowlist the host")
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	if policy, ok := netguard.CurrentDialPolicy(); ok {
		dialOpts = append(dialOpts, grpc.WithContextDialer(netguard.SafeGRPCDialer(policy)))
	}

	conn, release, err := acquireGRPC(ctx, host, useTLS, dialOpts...)
	if err != nil {
		return nil, err
	}
	defer release()

	if md, ok := input.Params["metadata"].(map[string]any); ok {
		pairs := make([]string, 0, len(md)*2)
		for k, v := range md {
			pairs = append(pairs, k, cast.ToString(v))
		}
		dialCtx = metadata.AppendToOutgoingContext(dialCtx, pairs...)
	}

	fullMethod := fmt.Sprintf("/%s/%s", service, method)

	reqData, _ := input.Params["request"].(map[string]any)
	reqBytes, err := json.Marshal(reqData)
	if err != nil {
		return nil, types.NewPermanentError("grpc.marshal_request", fmt.Sprintf("xflow.grpc: marshal request: %v", err))
	}

	reqMsg, err := structFromJSON(reqBytes)
	if err != nil {
		return nil, types.NewPermanentError("grpc.build_request", fmt.Sprintf("xflow.grpc: build request message: %v", err))
	}

	// The response is decoded on arrival, so its message descriptor must already
	// exist: a zero-value dynamicpb.Message carries none, and the decode
	// dereferenced it the moment the first successful response arrived -- a panic
	// inside conn.Invoke, which the runner's execution goroutine cannot recover
	// from. The node's contract is Struct in, Struct out (see GRPC's doc
	// comment), so the same well-known type is the decode target.
	respMsg := &structpb.Struct{}
	err = conn.Invoke(dialCtx, fullMethod, reqMsg, respMsg)
	if err != nil {
		if st, ok := grpcstatus.FromError(err); ok {
			switch st.Code() {
			case codes.InvalidArgument, codes.NotFound, codes.PermissionDenied,
				codes.Unauthenticated, codes.AlreadyExists, codes.Unimplemented,
				codes.FailedPrecondition, codes.OutOfRange:
				return nil, types.NewPermanentError("grpc."+st.Code().String(), st.Message())
			default:
				return nil, types.NewTransientError("grpc."+st.Code().String(), st.Message())
			}
		}
		return nil, types.NewTransientError("grpc.invoke", err.Error())
	}

	// AsMap is the Struct's JSON projection -- string keys, JSON types, numbers
	// as float64 -- which is exactly what the marshal/unmarshal round trip this
	// replaces produced.
	return &types.Output{Data: respMsg.AsMap()}, nil
}

func structFromJSON(data []byte) (proto.Message, error) {
	s := &structpb.Struct{}
	if err := protojson.Unmarshal(data, s); err != nil {
		return nil, err
	}
	return s, nil
}

// acquireGRPC fetches a pooled *grpc.ClientConn keyed by (host, tls). Returns
// a permanent error when no pool is attached to ctx (config issue that won't
// self-heal on retry), or a transient error when the pool dial fails.
func acquireGRPC(ctx context.Context, host string, secure bool, opts ...grpc.DialOption) (*grpc.ClientConn, func(), error) {
	pool := types.ResourcePoolFromContext(ctx)
	if pool == nil {
		return nil, nil, types.NewPermanentError("grpc.no_pool", "xflow.grpc: no resource pool configured")
	}
	conn, err := pool.GRPC(ctx, host, secure, opts...)
	if err != nil {
		return nil, func() {}, types.NewTransientError("grpc.dial", fmt.Sprintf("dial %s: %v", host, err))
	}
	return conn, func() {}, nil
}

func init() { registry.Register(&GRPCNode{}) }
