package resource

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/structpb"
)

func grpcOpts() []grpc.DialOption {
	return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
}

func TestResourcePool_GRPCKeyIncludesNamespace(t *testing.T) {
	srv := startNoopGRPC(t)
	p := NewDefaultResourcePool(types.DefaultResourcePoolConfig())
	t.Cleanup(func() { _ = p.Close(context.Background()) })

	connA, err := p.GRPC(namespace.WithNamespace(context.Background(), "tenant-a"), srv.addr, false, grpcOpts()...)
	if err != nil {
		t.Fatalf("GRPC(tenant-a): %v", err)
	}
	connB, err := p.GRPC(namespace.WithNamespace(context.Background(), "tenant-b"), srv.addr, false, grpcOpts()...)
	if err != nil {
		t.Fatalf("GRPC(tenant-b): %v", err)
	}
	if connA == connB {
		t.Fatal("two namespaces shared one gRPC connection; the pool key must include the namespace")
	}

	connA2, err := p.GRPC(namespace.WithNamespace(context.Background(), "tenant-a"), srv.addr, false, grpcOpts()...)
	if err != nil {
		t.Fatalf("GRPC(tenant-a again): %v", err)
	}
	if connA2 != connA {
		t.Fatal("same namespace did not reuse its connection")
	}
}

func TestResourcePool_GRPCKeyIncludesPolicyEpoch(t *testing.T) {
	srv := startNoopGRPC(t)
	p := NewDefaultResourcePool(types.DefaultResourcePoolConfig())
	t.Cleanup(func() { _ = p.Close(context.Background()) })

	netguard.SetDialPolicy(&netguard.DialPolicy{AllowPrivateIPs: true})
	t.Cleanup(func() { netguard.SetDialPolicy(nil) })

	conn1, err := p.GRPC(context.Background(), srv.addr, false, grpcOpts()...)
	if err != nil {
		t.Fatalf("GRPC: %v", err)
	}

	netguard.SetDialPolicy(&netguard.DialPolicy{
		AllowHosts:      []string{"127.0.0.1"},
		AllowPrivateIPs: true,
	})
	conn2, err := p.GRPC(context.Background(), srv.addr, false, grpcOpts()...)
	if err != nil {
		t.Fatalf("GRPC after policy change: %v", err)
	}
	if conn1 == conn2 {
		t.Fatal("a connection dialed under the old policy was reused after the policy epoch changed")
	}
}

// The pool installs the netguard dialer itself, so a caller that supplies no
// guard options still cannot reach a blocked address.
func TestResourcePool_GRPCInstallsGuardDialer(t *testing.T) {
	srv := startNoopGRPC(t)
	p := NewDefaultResourcePool(types.DefaultResourcePoolConfig())
	t.Cleanup(func() { _ = p.Close(context.Background()) })

	netguard.SetDialPolicy(&netguard.DialPolicy{})
	t.Cleanup(func() { netguard.SetDialPolicy(nil) })

	conn, err := p.GRPC(context.Background(), srv.addr, false, grpcOpts()...)
	if err != nil {
		t.Fatalf("GRPC: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = conn.Invoke(ctx, "/noop.Service/Call", &structpb.Struct{}, &structpb.Struct{})
	if err == nil {
		t.Fatal("Invoke reached the loopback server despite a blocking guard policy")
	}
	if !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("Invoke error = %v, want a netguard blocked-address refusal", err)
	}
}

func TestResourcePool_GRPCConnMaxLifetimeExpires(t *testing.T) {
	srv := startNoopGRPC(t)
	p := NewDefaultResourcePool(types.ResourcePoolConfig{
		GRPC: types.GRPCPoolConfig{ConnMaxLifetime: time.Millisecond},
	})
	t.Cleanup(func() { _ = p.Close(context.Background()) })

	conn1, err := p.GRPC(context.Background(), srv.addr, false, grpcOpts()...)
	if err != nil {
		t.Fatalf("GRPC: %v", err)
	}
	time.Sleep(5 * time.Millisecond)
	conn2, err := p.GRPC(context.Background(), srv.addr, false, grpcOpts()...)
	if err != nil {
		t.Fatalf("GRPC after lifetime: %v", err)
	}
	if conn1 == conn2 {
		t.Fatal("an expired connection was reused; ConnMaxLifetime is not enforced")
	}
}
