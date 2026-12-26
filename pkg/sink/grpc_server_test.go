package sink

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"

	prismpb "github.com/stellar-optics/stellar-prism/proto"
)

func TestGRPCServerHealthLifecycle(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSink := NewGRPCSink()
	srv, _ := NewGRPCServer(DefaultGRPCServerConfig(), grpcSink)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	hc := grpc_health_v1.NewHealthClient(conn)
	for _, svc := range []string{"", "prism.v1.PrismStream"} {
		resp, err := hc.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: svc})
		if err != nil {
			t.Fatalf("health check %q: %v", svc, err)
		}
		if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			t.Fatalf("health status %q = %v, want SERVING", svc, resp.GetStatus())
		}
	}

	grpcSink.SetServing(false)
	resp, err := hc.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: "prism.v1.PrismStream"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("degraded health status = %v, want NOT_SERVING", resp.GetStatus())
	}

	grpcSink.SetServing(true)
	resp, err = hc.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: ""})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("recovered health status = %v, want SERVING", resp.GetStatus())
	}

	if err := grpcSink.Close(); err != nil {
		t.Fatal(err)
	}
	resp, err = hc.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: ""})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("closed health status = %v, want NOT_SERVING", resp.GetStatus())
	}
}

func TestGRPCServerReflectionFlagAndMessageLimits(t *testing.T) {
	tests := []struct {
		name             string
		enableReflection bool
		wantCode         codes.Code
	}{
		{name: "reflection disabled by default", enableReflection: false, wantCode: codes.Unimplemented},
		{name: "reflection enabled", enableReflection: true, wantCode: codes.OK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			cfg := DefaultGRPCServerConfig()
			cfg.EnableReflection = tc.enableReflection
			cfg.MaxRecvMsgSize = 128

			grpcSink := NewGRPCSink()
			srv, _ := NewGRPCServer(cfg, grpcSink)
			go func() { _ = srv.Serve(lis) }()
			defer srv.Stop()
			defer grpcSink.Close()

			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()

			rc := reflectionpb.NewServerReflectionClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			rStream, err := rc.ServerReflectionInfo(ctx)
			if err == nil {
				_ = rStream.Send(&reflectionpb.ServerReflectionRequest{
					MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{},
				})
				_, err = rStream.Recv()
			}
			if status.Code(err) != tc.wantCode {
				t.Fatalf("reflection code = %v, want %v (err=%v)", status.Code(err), tc.wantCode, err)
			}

			// Verify MaxRecvMsgSize rejects oversized requests.
			pc := prismpb.NewPrismStreamClient(conn)
			evStream, err := pc.StreamEvents(ctx, &prismpb.EventRequest{
				ContractId: strings.Repeat("C", 256),
			})
			if err == nil {
				_, err = evStream.Recv()
			}
			if status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("oversized request code = %v, want ResourceExhausted (err=%v)", status.Code(err), err)
			}
		})
	}
}
