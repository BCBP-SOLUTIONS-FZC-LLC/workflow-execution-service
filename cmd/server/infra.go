package main

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/redis/go-redis/v9"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events/mock"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/glue"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/pgpool"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/valkey"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/config"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
)

const (
	lockPoolMaxConns  = 4
	inboxPoolMaxConns = 16
)

func newAppPool(ctx context.Context, cfg *config.Config, log port.Logger) (*pgcommon.Pool, error) {
	pool, err := pgcommon.NewPool(ctx, appPoolConfig(cfg, log, cfg.PGMaxConns, cfg.PGMinConns))
	if err != nil {
		return nil, fmt.Errorf("app db pool: %w", err)
	}
	return pool, nil
}

func newInboxPool(ctx context.Context, cfg *config.Config, log port.Logger) (*pgcommon.Pool, error) {
	pool, err := pgcommon.NewPool(ctx, appPoolConfig(cfg, log, inboxPoolMaxConns, 0))
	if err != nil {
		return nil, fmt.Errorf("inbox db pool: %w", err)
	}
	return pool, nil
}

func appPoolConfig(cfg *config.Config, log port.Logger, maxConns, minConns int32) pgcommon.Config {
	pc := pgpool.Base(log, cfg.DatabaseURL, maxConns, minConns, cfg.PGBouncerMode)
	pc.SlowQueryThreshold = time.Duration(cfg.PGSlowQueryThresholdMS) * time.Millisecond
	pc.GUCProvider = pgcommon.GUCSetFromContext
	pc.Tracer = gincommon.NewSpanTracer(cfg.OTELServiceName)
	return pc
}

func newRelayPool(ctx context.Context, cfg *config.Config, log port.Logger) (*pgcommon.Pool, error) {
	pc := pgpool.Base(log, cfg.OutboxRelayDSN(), cfg.PGMaxConns, cfg.PGMinConns, cfg.PGBouncerMode)
	pc.Tracer = gincommon.NewSpanTracer(cfg.OTELServiceName)
	pool, err := pgcommon.NewPool(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("outbox relay db pool: %w", err)
	}
	return pool, nil
}

func newLockPool(ctx context.Context, cfg *config.Config, log port.Logger) (*pgcommon.Pool, error) {
	pool, err := pgcommon.NewPool(ctx, pgpool.Base(log, cfg.LockDSN(), lockPoolMaxConns, 0, cfg.PGBouncerMode && cfg.LockDatabaseURL == ""))
	if err != nil {
		return nil, fmt.Errorf("lock db pool: %w", err)
	}
	return pool, nil
}

func newCacheStore(ctx context.Context, cfg *config.Config, log port.Logger) (port.CacheStore, *redis.Client) {
	client := redis.NewClient(&redis.Options{
		Addr:         cfg.ValkeyAddr,
		Password:     cfg.ValkeyPassword,
		DialTimeout:  cfg.ValkeyDialTimeout,
		ReadTimeout:  cfg.ValkeyReadTimeout,
		WriteTimeout: cfg.ValkeyWriteTimeout,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		log.Warn("valkey did not answer at start; serving without it until it does", map[string]any{"addr": cfg.ValkeyAddr, "error": err.Error()})
	}
	return valkey.NewCache(client), client
}

func newGlueCodec(ctx context.Context, cfg *config.Config, log port.Logger) (*glue.Codec, error) {
	var awsCfg aws.Config
	var err error
	if !cfg.AWSUseStub {
		awsCfg, err = awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.AWSRegion))
		if err != nil {
			return nil, fmt.Errorf("load aws config for glue: %w", err)
		}
	}
	codec := glue.NewCodec(awsCfg, cfg.GlueRegistryName, cfg.AWSUseStub, cfg.AWSEndpointURL, cfg.GlueSchemaCacheTTL)
	codec.MaxStaleness = cfg.GlueSchemaMaxStaleness
	return codec.WithLogger(log), nil
}

func newPublisher(cfg *config.Config, log port.Logger, codec events.Codec) (events.Publisher, error) {
	if cfg.AWSUseStub {
		return &mock.Publisher{}, nil
	}
	pub, err := events.NewSNSPublisher(events.SNSConfig{
		TopicARN:    cfg.SNSTopicARN,
		Region:      cfg.AWSRegion,
		EndpointURL: cfg.AWSEndpointURL,
		Logger:      log,
	}, events.WithCodec(codec))
	if err != nil {
		return nil, fmt.Errorf("sns publisher: %w", err)
	}
	return pub, nil
}
