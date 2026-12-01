package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/logger"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/config"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/observability"
)

var version = "dev"

func main() {
	if run() != 0 {
		os.Exit(1)
	}
}

func run() int {
	if config.VersionRequested() {
		fmt.Println(version)
		return 0
	}

	cfg, err := config.Load()
	if err == nil {
		err = cfg.RequireConnectorWorker()
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}
	if err := checkRequiredConfig(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "cmd/connector-worker: %v\n", err)
		os.Exit(1)
	}

	wlog, err := logger.NewLogger(cfg.AppEnv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cmd/connector-worker: new logger: %v\n", err)
		os.Exit(1)
	}
	tracingShutdown, err := observability.InitTelemetry(observability.GinConfig(cfg.OTELServiceName, cfg.BuildVersion, cfg.AppEnv, wlog), wlog)
	if err != nil {
		wlog.Error("telemetry init failed", map[string]any{"error": err.Error()})
		os.Exit(1)
	}
	defer tracingShutdown()

	deps, cleanup, err := buildDeps(cfg, wlog)
	if err != nil {
		fatal(wlog, tracingShutdown, "startup failed", err)
	}
	defer cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	heartbeatCtx, stopHeartbeat := context.WithCancel(context.Background())
	defer stopHeartbeat()
	var wg sync.WaitGroup
	go heartbeatLoop(heartbeatCtx, deps, wlog)
	loopsDone := make(chan struct{})
	go func() {
		runDispatchLoop(ctx, deps, &wg, wlog)
		close(loopsDone)
	}()
	go runAliasRefreshLoop(ctx, deps, cfg, wlog)
	go runMaintenanceLoop(ctx, deps, cfg, wlog)

	healthSrv := newHealthServer(fmt.Sprintf(":%d", cfg.WorkerHealthPort), deps)
	serveErrs := make(chan error, 1)
	serveHealth(healthSrv, serveErrs)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	stopCause := awaitStop(sigCh, serveErrs, wlog)

	cancel()

	drained := make(chan struct{})
	go func() {
		<-loopsDone
		wg.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(shutdownDrain(cfg)):
		wlog.Warn("connector-worker: shutdown drain elapsed with dispatches still in flight", nil)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	err = healthSrv.Shutdown(shutdownCtx)
	shutdownCancel()
	if err != nil {
		wlog.Warn("health server shutdown error", map[string]any{"error": err.Error()})
	}
	if stopCause != nil {
		return 1
	}
	return 0
}

func serveHealth(srv *http.Server, serveErrs chan<- error) {
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErrs <- fmt.Errorf("health server: %w", err)
		}
	}()
}

func awaitStop(sigCh <-chan os.Signal, serveErrs <-chan error, wlog port.Logger) error {
	select {
	case <-sigCh:
		return nil
	case err := <-serveErrs:
		wlog.Error("health server failed; shutting down", map[string]any{"error": err.Error()})
		return err
	}
}

func checkRequiredConfig(cfg *config.Config) error {
	switch {
	case cfg.ConnectorStreamKey == "":
		return fmt.Errorf("CONNECTOR_STREAM_KEY is required")
	case cfg.OpenBaoAddr == "":
		return fmt.Errorf("OPENBAO_ADDR is required")
	case cfg.ExecutionServiceInternalAddr == "":
		return fmt.Errorf("EXECUTION_SERVICE_INTERNAL_ADDR is required")
	case cfg.ConnectorStreamMaxDeliveries < 1:
		return fmt.Errorf("CONNECTOR_STREAM_MAX_DELIVERIES must be >= 1")
	case cfg.ConnectorStreamDeadLetterKey == "" || cfg.ConnectorStreamDeadLetterKey == cfg.ConnectorStreamKey:
		return fmt.Errorf("CONNECTOR_STREAM_DEAD_LETTER_KEY is required and must differ from CONNECTOR_STREAM_KEY")
	case cfg.ConnectorStreamBlockTimeout < 0:
		return fmt.Errorf("CONNECTOR_STREAM_BLOCK_TIMEOUT must be >= 0 (0 waits for entries)")
	case cfg.ConnectorStreamBatchSize < 1:
		return fmt.Errorf("CONNECTOR_STREAM_BATCH_SIZE must be >= 1")
	case cfg.ConnectorStreamClaimMinIdle < 3*time.Second:
		return fmt.Errorf("CONNECTOR_STREAM_CLAIM_MIN_IDLE must be at least 3s, the heartbeat runs three times within it")
	case 2*time.Duration(cfg.ConnectorStreamMaxDeliveries)*cfg.ConnectorStreamClaimMinIdle >= outcomeTTL:
		return fmt.Errorf("2 x CONNECTOR_STREAM_MAX_DELIVERIES x CONNECTOR_STREAM_CLAIM_MIN_IDLE must stay under the %s outcome record", outcomeTTL)
	}
	return nil
}

func fatal(wlog port.Logger, flush func(), msg string, err error) {
	wlog.Error(msg, map[string]any{"error": err.Error()})
	flush()
	os.Exit(1)
}
