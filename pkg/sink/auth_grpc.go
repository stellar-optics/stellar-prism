package sink

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func authorizedGRPC(ctx context.Context, configured string) bool {
	if configured == "" {
		return true
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return false
	}
	for _, value := range md.Get("authorization") {
		if tokenEqual(configured, bearerToken(value)) {
			return true
		}
	}
	return false
}

func authError(onReject func()) error {
	if onReject != nil {
		onReject()
	}
	return status.Error(codes.Unauthenticated, "missing or invalid bearer token")
}

// BearerAuthUnaryInterceptor checks the Authorization metadata bearer token
// for unary RPCs. An empty token disables authentication.
func BearerAuthUnaryInterceptor(token string, onReject func()) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !authorizedGRPC(ctx, token) {
			return nil, authError(onReject)
		}
		return handler(ctx, req)
	}
}

// BearerAuthStreamInterceptor checks the Authorization metadata bearer token
// for streaming RPCs. An empty token disables authentication.
func BearerAuthStreamInterceptor(token string, onReject func()) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !authorizedGRPC(stream.Context(), token) {
			return authError(onReject)
		}
		return handler(srv, stream)
	}
}
