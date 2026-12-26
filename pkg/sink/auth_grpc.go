package sink

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type authPrincipalCtxKey struct{}

// ContextWithPrincipal attaches an AuthPrincipal to ctx.
func ContextWithPrincipal(ctx context.Context, p *AuthPrincipal) context.Context {
	return context.WithValue(ctx, authPrincipalCtxKey{}, p)
}

// PrincipalFromContext retrieves the AuthPrincipal from ctx, if any.
func PrincipalFromContext(ctx context.Context) *AuthPrincipal {
	p, _ := ctx.Value(authPrincipalCtxKey{}).(*AuthPrincipal)
	return p
}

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

type wrappedAuthServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedAuthServerStream) Context() context.Context { return w.ctx }

func authenticateGRPC(ctx context.Context, auth *Authenticator) (*AuthPrincipal, error) {
	if auth == nil || !auth.Enabled() {
		return nil, nil
	}
	var token string
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		for _, value := range md.Get("authorization") {
			if t := bearerToken(value); t != "" {
				token = t
				break
			}
		}
	}
	var remoteAddr string
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		remoteAddr = p.Addr.String()
	}
	principal, err := auth.Authenticate(ctx, token, "grpc", remoteAddr)
	if err != nil {
		if errors.Is(err, ErrRateLimited) {
			return nil, status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return nil, status.Error(codes.Unauthenticated, "missing or invalid bearer token")
	}
	return principal, nil
}

// MultiAuthUnaryInterceptor authenticates unary RPCs using auth and attaches
// the resolved AuthPrincipal to the handler context.
func MultiAuthUnaryInterceptor(auth *Authenticator) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		principal, err := authenticateGRPC(ctx, auth)
		if err != nil {
			return nil, err
		}
		if principal != nil {
			ctx = ContextWithPrincipal(ctx, principal)
		}
		return handler(ctx, req)
	}
}

// MultiAuthStreamInterceptor authenticates streaming RPCs using auth and
// attaches the resolved AuthPrincipal to the stream context.
func MultiAuthStreamInterceptor(auth *Authenticator) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		principal, err := authenticateGRPC(stream.Context(), auth)
		if err != nil {
			return err
		}
		if principal != nil {
			stream = &wrappedAuthServerStream{
				ServerStream: stream,
				ctx:          ContextWithPrincipal(stream.Context(), principal),
			}
		}
		return handler(srv, stream)
	}
}
