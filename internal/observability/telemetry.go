package observability

import (
	"context"
	"fmt"
	"os"
	"strings"

	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgmetrics"
)

type Logger interface {
	Debug(msg string, fields map[string]any)
	Info(msg string, fields map[string]any)
	Warn(msg string, fields map[string]any)
	Error(msg string, fields map[string]any)
}

func GinConfig(serviceName, buildVersion, environment string, log Logger) gincommon.Config {
	return gincommon.Config{
		Logger:       log,
		ServiceName:  serviceName,
		BuildVersion: buildVersion,
		Domain:       Domain,
		Environment:  environment,
	}
}

func InitTelemetry(ginCfg gincommon.Config, log Logger) (func(), error) {
	disableExportWhenNoEndpoint()
	shutdown, err := gincommon.InitTracingWithConfig(gincommon.TracingConfig{
		ServiceName:  ginCfg.ServiceName,
		BuildVersion: ginCfg.BuildVersion,
		Domain:       ginCfg.Domain,
		Environment:  ginCfg.Environment,
		Logger:       ginCfg.Logger,
	})
	if err != nil {
		return nil, fmt.Errorf("tracing: %w", err)
	}

	_ = gincommon.ObservabilityMiddlewares(ginCfg)
	Register()

	identity := gincommon.MetricsConstLabels()
	registerer := gincommon.MetricsRegisterer()

	eventWarnings, err := events.InitMetrics(events.MetricsIdentityFromLabels(identity), registerer)
	if err != nil {
		shutdown()
		return nil, fmt.Errorf("platform-events metrics: %w", err)
	}
	for _, w := range eventWarnings {
		log.Warn("platform-events metric not registered", map[string]any{"metric": w.Metric, "error": w.Error()})
	}

	pgWarnings, err := pgmetrics.InitWithIdentity(pgmetrics.IdentityFromLabels(identity), registerer)
	if err != nil {
		shutdown()
		return nil, fmt.Errorf("platform-pgcommon metrics: %w", err)
	}
	for _, w := range pgWarnings {
		log.Warn("platform-pgcommon metric not registered", map[string]any{"metric": w.Metric, "error": w.Error()})
	}

	return shutdown, nil
}

// The library falls back to localhost:4317 for an unset endpoint; this service treats unset as export off.
func disableExportWhenNoEndpoint() {
	if strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) == "" && os.Getenv("OTEL_TRACES_EXPORTER") == "" {
		_ = os.Setenv("OTEL_TRACES_EXPORTER", "none")
	}
}

func TracingClientInterceptors(exportEnabled bool) ([]interceptor.ClientInterceptor, error) {
	if !exportEnabled {
		return nil, nil
	}
	tracing, err := NewTemporalTracingInterceptor(opentelemetry.TracerOptions{})
	if err != nil {
		return nil, err
	}
	return []interceptor.ClientInterceptor{tracing}, nil
}

func StartSpan(ctx context.Context, name string) (context.Context, func()) {
	ctx, span := gincommon.NewTracer(Domain+"/"+serviceScope).Start(ctx, name)
	return ctx, func() { span.End() }
}

func TraceID(ctx context.Context) string {
	return gincommon.SpanTraceID(ctx)
}
