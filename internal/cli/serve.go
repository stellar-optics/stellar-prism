package cli

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// serve reuses the event command's RPC filters and cursor lifecycle.
func newServeCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	cmd := newEventsCmd(g, stdout, stderr)
	cmd.Use = "serve"
	cmd.Short = "Broadcast live contract events over SSE or WebSocket"
	cmd.Long = "Serve live contract events at /events over HTTP SSE or WebSocket. WebSockets also accept /ws."
	cmd.Example = "  prism serve --ws 127.0.0.1:8081\n  prism serve --sse 127.0.0.1:8080 --contract CBGSB...\n  prism serve --sse 127.0.0.1:8443 --tls-cert /path/to/cert.pem --tls-key /path/to/key.pem --tls-auto-reload"
	var maxRestarts int
	cmd.Flags().IntVar(&maxRestarts, "max-restarts", 0,
		"maximum stream restarts after panics (0 means unlimited)")

	cmd.Flags().StringVar(&g.tlsCert, "tls-cert", "", "path to TLS certificate file (PEM)")
	cmd.Flags().StringVar(&g.tlsKey, "tls-key", "", "path to TLS private key file (PEM)")
	cmd.Flags().BoolVar(&g.tlsAutoReload, "tls-auto-reload", false, "dynamically reload TLS certificate on file change")
	cmd.Flags().StringVar(&g.tlsClientCA, "tls-client-ca", "", "require and verify client certificates signed by this CA (PEM); enables mTLS")
	cmd.Flags().StringVar(&g.serveAuthToken, "serve-auth-token", "", "require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN)")
	cmd.Flags().StringSliceVar(&g.serveAllowedOrigins, "serve-allowed-origins", nil, "allowed Origin headers for served SSE and WebSocket endpoints")
	cmd.Flags().DurationVar(&g.serveTokenTTL, "serve-token-ttl", 15*time.Minute, "lifetime for minted browser URL tokens")
	cmd.Flags().StringVar(&g.serveTokenScope, "serve-token-scope", "*", "scope for minted browser URL tokens (sse, ws, or *)")
	cmd.Flags().StringVar(&g.serveTokenFile, "serve-token-file", "", "path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE)")
	cmd.Flags().StringVar(&g.serveJWKSURL, "serve-jwks-url", "", "JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL)")
	cmd.Flags().StringVar(&g.serveJWTIssuer, "serve-jwt-issuer", "", "expected JWT issuer (iss) claim")
	cmd.Flags().StringVar(&g.serveJWTAudience, "serve-jwt-audience", "", "expected JWT audience (aud) claim")
	cmd.AddCommand(newServeTokenCmd(g, stdout))
	flag := cmd.Flags().Lookup("follow")
	flag.DefValue = "true"
	if err := flag.Value.Set("true"); err != nil {
		panic(err)
	}
	run := cmd.RunE
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		if g.serveSSE == "" && g.serveWS == "" && g.serveGRPC == "" {
			return fmt.Errorf("serve requires --serve-sse, --serve-ws or --serve-grpc")
		}
		return superviseServe(cmd.Context(), maxRestarts, stderr, func() error {
			return run(cmd, args)
		}, waitServeRestart)
	}
	return cmd
}

const (
	initialServeRestartDelay = 5 * time.Second
	maxServeRestartDelay     = 5 * time.Minute
)

func newServeTokenCmd(g *globalFlags, stdout io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "token",
		Short: "Mint a short-lived scoped URL token for browser SSE/WebSocket clients",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			secret := g.serveAuthToken
			if secret == "" {
				secret = os.Getenv("PRISM_SERVE_AUTH_TOKEN")
			}
			if secret == "" {
				return fmt.Errorf("--serve-auth-token or PRISM_SERVE_AUTH_TOKEN is required")
			}
			tok, err := sink.SignServeToken(secret, g.serveTokenScope, g.serveTokenTTL, time.Now())
			if err != nil {
				return err
			}
			fmt.Fprintln(stdout, tok)
			return nil
		},
	}
}

func superviseServe(
	ctx context.Context,
	maxRestarts int,
	stderr io.Writer,
	run func() error,
	wait func(context.Context, time.Duration) error,
) error {
	if maxRestarts < 0 {
		return fmt.Errorf("--max-restarts must not be negative")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if stderr == nil {
		stderr = io.Discard
	}

	restarts := 0
	for {
		panicValue, panicked, err := runServeAttempt(run)
		if !panicked {
			return err
		}
		if maxRestarts > 0 && restarts >= maxRestarts {
			return fmt.Errorf("serve: restart limit %d reached after panic: %v", maxRestarts, panicValue)
		}
		if ctx.Err() != nil {
			return fmt.Errorf("serve: interrupted after panic: %v", panicValue)
		}

		restarts++
		delay := serveRestartDelay(restarts)
		fmt.Fprintf(stderr, "prism: recovered panic in serve loop; restarting (%d) after %s: %v\n",
			restarts, delay, panicValue)
		if err := wait(ctx, delay); err != nil {
			return fmt.Errorf("serve: waiting to restart after panic: %w", err)
		}
	}
}

func runServeAttempt(run func() error) (panicValue any, panicked bool, err error) {
	defer func() {
		if value := recover(); value != nil {
			panicValue = value
			panicked = true
		}
	}()
	err = run()
	return nil, false, err
}

func serveRestartDelay(restarts int) time.Duration {
	delay := initialServeRestartDelay
	for i := 1; i < restarts && delay < maxServeRestartDelay; i++ {
		delay *= 2
		if delay > maxServeRestartDelay {
			delay = maxServeRestartDelay
		}
	}
	return delay
}

func waitServeRestart(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type broadcastOutput struct {
	next       stream.Sink
	broadcasts []stream.Sink
}

func (s *broadcastOutput) Emit(r stream.Record) error {
	if err := s.next.Emit(r); err != nil {
		return err
	}
	for _, out := range s.broadcasts {
		if err := out.Emit(r); err != nil {
			return err
		}
	}
	return nil
}
func (s *broadcastOutput) Flush() error { return s.next.Flush() }

// startBroadcasts binds synchronously so invalid addresses and occupied ports
// fail immediately. The caller closes the local batch sink before shutdown.
func startBroadcasts(ctx context.Context, g *globalFlags, out stream.Sink, stderr io.Writer, cancel context.CancelCauseFunc) (stream.Sink, func(), error) {
	type endpoint struct {
		address string
		handler http.Handler
		output  stream.Sink
		close   func() error
	}
	authToken := g.serveAuthToken
	if authToken == "" {
		authToken = os.Getenv("PRISM_SERVE_AUTH_TOKEN")
	}
	tokenFile := g.serveTokenFile
	if tokenFile == "" {
		tokenFile = os.Getenv("PRISM_SERVE_TOKEN_FILE")
	}
	jwksURL := g.serveJWKSURL
	if jwksURL == "" {
		jwksURL = os.Getenv("PRISM_SERVE_JWKS_URL")
	}
	var authenticator *sink.Authenticator
	if authToken != "" || tokenFile != "" || jwksURL != "" {
		var authErr error
		authenticator, authErr = sink.NewAuthenticator(sink.AuthenticatorConfig{
			SharedToken: authToken,
			TokenFile:   tokenFile,
			JWKS: sink.JWKSConfig{
				JWKSURL:  jwksURL,
				Issuer:   g.serveJWTIssuer,
				Audience: g.serveJWTAudience,
			},
			OnReject: g.onAuthReject,
			OnAuth: func(clientID, transport string, outcome sink.AuthOutcome) {
				if g.onAuthClient != nil {
					g.onAuthClient(clientID, transport, string(outcome))
				}
			},
			OnClientLog: func(clientID, transport, remoteAddr string) {
				fmt.Fprintf(stderr, "prism: auth client=%s transport=%s remote=%s\n", clientID, transport, remoteAddr)
			},
			OnReloadErr: func(err error) {
				fmt.Fprintf(stderr, "prism: token file reload error: %v\n", err)
			},
		})
		if authErr != nil {
			return nil, nil, fmt.Errorf("serve auth setup: %w", authErr)
		}
	}
	authEnabled := authenticator != nil && authenticator.Enabled()
	watchCtx, cancelWatch := context.WithCancel(ctx)
	if authenticator != nil && tokenFile != "" {
		go authenticator.Watch(watchCtx)
	}
	var endpoints []endpoint
	if g.serveSSE != "" {
		s := sink.NewSseServerSink()
		s.SetAuth(authToken, g.onAuthReject)
		s.SetAllowedOrigins(g.serveAllowedOrigins)
		s.SetAuthenticator(authenticator)
		s.SetAllowedOrigins(g.serveAllowedOrigins)
		endpoints = append(endpoints, endpoint{g.serveSSE, s, s, s.Close})
	}
	if g.serveWS != "" {
		s := sink.NewWebSocketServerSink()
		s.SetAuth(authToken, g.onAuthReject)
		s.SetAllowedOrigins(g.serveAllowedOrigins)
		s.SetAuthenticator(authenticator)
		s.SetAllowedOrigins(g.serveAllowedOrigins)
		endpoints = append(endpoints, endpoint{g.serveWS, s, s, s.Close})
	}
	var servers []*http.Server
	var listeners []net.Listener
	var grpcServers []*grpc.Server
	var grpcSinks []*sink.GRPCSink
	cleanup := func() {
		cancelWatch()
		for _, e := range endpoints {
			if err := e.close(); err != nil {
				fmt.Fprintf(stderr, "prism: closing broadcast: %v\n", err)
			}
		}
		shutdownCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		for _, server := range servers {
			if err := server.Shutdown(shutdownCtx); err != nil {
				_ = server.Close()
			}
		}
		for _, listener := range listeners {
			_ = listener.Close()
		}
		// Closing the sinks ends every active StreamEvents/StreamLedgers
		// handler; GracefulStop waits for those handlers, so without this a
		// connected client would keep shutdown waiting indefinitely.
		for _, s := range grpcSinks {
			_ = s.Close()
		}
		for _, server := range grpcServers {
			server.GracefulStop()
		}
	}

	var tlsCfg *tls.Config
	if g.tlsClientCA != "" && g.tlsCert == "" && g.tlsKey == "" {
		cleanup()
		return nil, nil, fmt.Errorf("--tls-client-ca requires --tls-cert and --tls-key")
	}
	if g.tlsCert != "" || g.tlsKey != "" {
		if g.tlsCert == "" || g.tlsKey == "" {
			cleanup()
			return nil, nil, fmt.Errorf("both --tls-cert and --tls-key must be provided for TLS")
		}
		reloader, err := sink.NewDynamicTLSReloader(g.tlsCert, g.tlsKey, g.tlsAutoReload, func(format string, args ...any) {
			fmt.Fprintf(stderr, format+"\n", args...)
		})
		if err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("tls setup: %w", err)
		}
		tlsCfg = reloader.TLSConfig()
		if err := sink.ConfigureClientCA(tlsCfg, g.tlsClientCA); err != nil {
			_ = reloader.Close()
			cleanup()
			return nil, nil, err
		}
		prevCleanup := cleanup
		cleanup = func() {
			_ = reloader.Close()
			prevCleanup()
		}
	}

	combined := &broadcastOutput{next: out}
	for _, e := range endpoints {
		warnInsecureBind(stderr, e.address, tlsCfg != nil, authEnabled)
		listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", e.address)
		if err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("broadcast listen %s: %w", e.address, err)
		}
		if tlsCfg != nil {
			listener = tls.NewListener(listener, tlsCfg)
		}
		server := &http.Server{
			Handler:           e.handler,
			TLSConfig:         tlsCfg,
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       60 * time.Second,
			MaxHeaderBytes:    16 << 10,
		}
		listeners = append(listeners, listener)
		servers = append(servers, server)
		combined.broadcasts = append(combined.broadcasts, e.output)
		proto := "http"
		if tlsCfg != nil {
			proto = "https"
		}
		fmt.Fprintf(stderr, "prism: broadcast listening at %s://%s/events\n", proto, listener.Addr())
		go func() {
			if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				cancel(fmt.Errorf("broadcast server: %w", err))
			}
		}()
	}
	if g.serveGRPC != "" {
		warnInsecureBind(stderr, g.serveGRPC, tlsCfg != nil, authEnabled)
		listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", g.serveGRPC)
		if err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("grpc listen %s: %w", g.serveGRPC, err)
		}
		grpcSink := sink.NewGRPCSinkWithOptions(sink.GRPCSinkOptions{
			QueueSize:        g.grpcQueueSize,
			SlowClientPolicy: g.grpcSlowClient,
		})
		grpcSink.SetAuthenticator(authenticator)
		var grpcOpts []grpc.ServerOption
		if tlsCfg != nil {
			grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tlsCfg)))
		}
		if authEnabled {
			grpcOpts = append(grpcOpts,
				grpc.ChainUnaryInterceptor(sink.MultiAuthUnaryInterceptor(authenticator)),
				grpc.ChainStreamInterceptor(sink.MultiAuthStreamInterceptor(authenticator)),
			)
		}
		grpcCfg := sink.DefaultGRPCServerConfig()
		if g.serveGRPCMaxRecvBytes > 0 {
			grpcCfg.MaxRecvMsgSize = g.serveGRPCMaxRecvBytes
		}
		if g.serveGRPCMaxSendBytes > 0 {
			grpcCfg.MaxSendMsgSize = g.serveGRPCMaxSendBytes
		}
		if g.serveGRPCMaxStreams > 0 {
			grpcCfg.MaxConcurrentStreams = g.serveGRPCMaxStreams
		}
		if g.serveGRPCMaxConnIdle > 0 {
			grpcCfg.MaxConnectionIdle = g.serveGRPCMaxConnIdle
		}
		if g.serveGRPCMaxConnAge > 0 {
			grpcCfg.MaxConnectionAge = g.serveGRPCMaxConnAge
		}
		if g.serveGRPCKeepalive > 0 {
			grpcCfg.KeepaliveTime = g.serveGRPCKeepalive
		}
		if g.serveGRPCKeepaliveTO > 0 {
			grpcCfg.KeepaliveTimeout = g.serveGRPCKeepaliveTO
		}
		grpcCfg.EnableReflection = g.serveGRPCReflection || g.serveReflection != ""
		server, _ := sink.NewGRPCServer(grpcCfg, grpcSink, grpcOpts...)
		listeners = append(listeners, listener)
		grpcServers = append(grpcServers, server)
		grpcSinks = append(grpcSinks, grpcSink)
		combined.broadcasts = append(combined.broadcasts, grpcSink)
		go func() {
			if err := server.Serve(listener); err != nil {
				cancel(fmt.Errorf("grpc server: %w", err))
			}
		}()
	}
	return combined, cleanup, nil
}

// warnInsecureBind prints a startup warning when a listener is reachable from
// another host and neither TLS nor bearer-token authentication is configured.
func warnInsecureBind(stderr io.Writer, address string, tlsEnabled, authEnabled bool) {
	if tlsEnabled || authEnabled || isLoopbackAddress(address) {
		return
	}
	fmt.Fprintf(stderr, "prism: warning: serving on non-loopback address %s without TLS or authentication; add --tls-cert/--tls-key, --tls-client-ca or --serve-auth-token, or bind to 127.0.0.1\n", address)
}

func isLoopbackAddress(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	host = strings.Trim(host, "[]")
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
