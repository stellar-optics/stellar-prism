package sink

import (
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	prismpb "github.com/stellar-optics/stellar-prism/proto"
)

const (
	defaultGRPCMaxRecvMsgSize        = 4 << 20  // 4 MiB
	defaultGRPCMaxSendMsgSize        = 16 << 20 // 16 MiB
	defaultGRPCMaxConcurrentStreams  = uint32(128)
	defaultGRPCMaxConnectionIdle     = 5 * time.Minute
	defaultGRPCMaxConnectionAge      = 30 * time.Minute
	defaultGRPCMaxConnectionAgeGrace = 30 * time.Second
	defaultGRPCKeepaliveTime         = 2 * time.Minute
	defaultGRPCKeepaliveTimeout      = 20 * time.Second
	defaultGRPCKeepaliveMinTime      = 30 * time.Second
)

// GRPCServerConfig configures transport limits, keepalive enforcement,
// health checking, and optional server reflection for the gRPC broadcast server.
type GRPCServerConfig struct {
	MaxRecvMsgSize        int
	MaxSendMsgSize        int
	MaxConcurrentStreams  uint32
	MaxConnectionIdle     time.Duration
	MaxConnectionAge      time.Duration
	MaxConnectionAgeGrace time.Duration
	KeepaliveTime         time.Duration
	KeepaliveTimeout      time.Duration
	KeepaliveMinTime      time.Duration
	PermitWithoutStream   bool
	EnableReflection      bool
}

// DefaultGRPCServerConfig returns production-safe defaults for an exposed gRPC
// streaming server.
func DefaultGRPCServerConfig() GRPCServerConfig {
	return GRPCServerConfig{
		MaxRecvMsgSize:        defaultGRPCMaxRecvMsgSize,
		MaxSendMsgSize:        defaultGRPCMaxSendMsgSize,
		MaxConcurrentStreams:  defaultGRPCMaxConcurrentStreams,
		MaxConnectionIdle:     defaultGRPCMaxConnectionIdle,
		MaxConnectionAge:      defaultGRPCMaxConnectionAge,
		MaxConnectionAgeGrace: defaultGRPCMaxConnectionAgeGrace,
		KeepaliveTime:         defaultGRPCKeepaliveTime,
		KeepaliveTimeout:      defaultGRPCKeepaliveTimeout,
		KeepaliveMinTime:      defaultGRPCKeepaliveMinTime,
		PermitWithoutStream:   false,
		EnableReflection:      false,
	}
}

func (c GRPCServerConfig) withDefaults() GRPCServerConfig {
	d := DefaultGRPCServerConfig()
	if c.MaxRecvMsgSize <= 0 {
		c.MaxRecvMsgSize = d.MaxRecvMsgSize
	}
	if c.MaxSendMsgSize <= 0 {
		c.MaxSendMsgSize = d.MaxSendMsgSize
	}
	if c.MaxConcurrentStreams == 0 {
		c.MaxConcurrentStreams = d.MaxConcurrentStreams
	}
	if c.MaxConnectionIdle <= 0 {
		c.MaxConnectionIdle = d.MaxConnectionIdle
	}
	if c.MaxConnectionAge <= 0 {
		c.MaxConnectionAge = d.MaxConnectionAge
	}
	if c.MaxConnectionAgeGrace <= 0 {
		c.MaxConnectionAgeGrace = d.MaxConnectionAgeGrace
	}
	if c.KeepaliveTime <= 0 {
		c.KeepaliveTime = d.KeepaliveTime
	}
	if c.KeepaliveTimeout <= 0 {
		c.KeepaliveTimeout = d.KeepaliveTimeout
	}
	if c.KeepaliveMinTime <= 0 {
		c.KeepaliveMinTime = d.KeepaliveMinTime
	}
	return c
}

// NewGRPCServer builds a gRPC server with configured message-size/stream
// limits, keepalive policy, standard grpc.health.v1 health reporting tied to
// sink, and optional server reflection.
func NewGRPCServer(cfg GRPCServerConfig, sink *GRPCSink, extraOpts ...grpc.ServerOption) (*grpc.Server, *health.Server) {
	cfg = cfg.withDefaults()

	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(cfg.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(cfg.MaxSendMsgSize),
		grpc.MaxConcurrentStreams(cfg.MaxConcurrentStreams),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     cfg.MaxConnectionIdle,
			MaxConnectionAge:      cfg.MaxConnectionAge,
			MaxConnectionAgeGrace: cfg.MaxConnectionAgeGrace,
			Time:                  cfg.KeepaliveTime,
			Timeout:               cfg.KeepaliveTimeout,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             cfg.KeepaliveMinTime,
			PermitWithoutStream: cfg.PermitWithoutStream,
		}),
	}
	opts = append(opts, extraOpts...)

	srv := grpc.NewServer(opts...)
	prismpb.RegisterPrismStreamServer(srv, sink)

	healthSrv := health.NewServer()
	grpc_health_v1.RegisterHealthServer(srv, healthSrv)
	sink.SetHealthServer(healthSrv)

	if cfg.EnableReflection {
		reflection.Register(srv)
	}
	return srv, healthSrv
}
