package config

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func setValidEnv(t *testing.T) {
	t.Helper()
	t.Setenv("APP_ENV", "dev")
	t.Setenv("DEFINITION_SERVICE_URL", "http://definition:8080")
	t.Setenv("DATABASE_URL", "postgres://wfexec:wfexec@localhost:5432/workflow_execution?sslmode=disable")
	t.Setenv("HTTP_PORT", "8080")
	t.Setenv("METRICS_PORT", "9091")
	t.Setenv("WORKER_HEALTH_PORT", "8081")
	t.Setenv("WORKER_METRICS_PORT", "8082")
	t.Setenv("PG_MAX_CONNS", "10")
	t.Setenv("PG_MIN_CONNS", "2")
	t.Setenv("OTEL_TRACES_SAMPLER_RATIO", "1.0")
	t.Setenv("OUTBOX_BATCH_SIZE", "50")
	t.Setenv("OUTBOX_POLL_INTERVAL", "500ms")
	t.Setenv("AWS_USE_STUB", "true")
	t.Setenv("SNS_TOPIC_ARN", "")
}

func TestLoad_Success(t *testing.T) {
	setValidEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v, want nil", err)
	}
	if cfg.DatabaseURL == "" {
		t.Error("DatabaseURL should not be empty")
	}
	if cfg.HTTPPort != 8080 {
		t.Errorf("HTTPPort = %d, want 8080", cfg.HTTPPort)
	}
}

func TestLoad_EntitlementsIsOffAndDefaultedWhenUnset(t *testing.T) {
	setValidEnv(t)

	cfg, err := Load()

	if err != nil {
		t.Fatalf("Load() error = %v, want nil: the Entitlements address is not required in any environment", err)
	}
	if cfg.EntitlementsBaseURL != "" {
		t.Errorf("EntitlementsBaseURL = %q, want empty", cfg.EntitlementsBaseURL)
	}
	if cfg.EntitlementsClientTimeout != 5*time.Second || cfg.EntitlementsCacheTTL != 60*time.Second || cfg.EntitlementsFreshnessBound != 10*time.Minute {
		t.Errorf("defaults = %v %v %v, want 5s 1m0s 10m0s", cfg.EntitlementsClientTimeout, cfg.EntitlementsCacheTTL, cfg.EntitlementsFreshnessBound)
	}
}

func TestLoad_EntitlementsSettingsAreRead(t *testing.T) {
	setValidEnv(t)
	t.Setenv("ENTITLEMENTS_BASE_URL", "http://entitlements.commercial:8080")
	t.Setenv("ENTITLEMENTS_CLIENT_TIMEOUT", "2s")
	t.Setenv("ENTITLEMENTS_CACHE_TTL", "30s")
	t.Setenv("ENTITLEMENTS_FRESHNESS_BOUND", "5m")

	cfg, err := Load()

	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.EntitlementsBaseURL != "http://entitlements.commercial:8080" || cfg.EntitlementsClientTimeout != 2*time.Second ||
		cfg.EntitlementsCacheTTL != 30*time.Second || cfg.EntitlementsFreshnessBound != 5*time.Minute {
		t.Errorf("settings not read: %+v", cfg)
	}
}

func TestLoad_AFreshnessBoundBelowTheTTLFailsFast(t *testing.T) {
	setValidEnv(t)
	t.Setenv("ENTITLEMENTS_CACHE_TTL", "5m")
	t.Setenv("ENTITLEMENTS_FRESHNESS_BOUND", "1m")

	_, err := Load()

	if err == nil || !strings.Contains(err.Error(), "ENTITLEMENTS_FRESHNESS_BOUND") {
		t.Fatalf("Load() error = %v, want one naming ENTITLEMENTS_FRESHNESS_BOUND", err)
	}
}

func TestLoad_InvalidIntEnvVarFailsFast(t *testing.T) {
	setValidEnv(t)
	t.Setenv("HTTP_PORT", "not-a-port")

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want error for a malformed HTTP_PORT rather than silently booting on its default")
	}
}

func TestLoad_APoolSizeThatDoesNotFitIn32BitsFailsFast(t *testing.T) {
	for _, key := range []string{"PG_MAX_CONNS", "PG_MIN_CONNS"} {
		t.Run(key, func(t *testing.T) {
			setValidEnv(t)
			t.Setenv(key, "4294967299")

			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("Load() error = %v, want one naming %s (the value used to wrap to 3)", err, key)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr bool
	}{
		{"valid", func(c *Config) {}, false},
		{"http port too low", func(c *Config) { c.HTTPPort = 0 }, true},
		{"http port too high", func(c *Config) { c.HTTPPort = 70000 }, true},
		{"metrics port too low", func(c *Config) { c.MetricsPort = 0 }, true},
		{"worker health port too low", func(c *Config) { c.WorkerHealthPort = 0 }, true},
		{"worker metrics port too low", func(c *Config) { c.WorkerMetricsPort = 0 }, true},
		{"pg max conns zero", func(c *Config) { c.PGMaxConns = 0 }, true},
		{"pg min conns negative", func(c *Config) { c.PGMinConns = -1 }, true},
		{"pg min exceeds max", func(c *Config) { c.PGMinConns = 20; c.PGMaxConns = 10 }, true},
		{"sampler ratio too high", func(c *Config) { c.OTELTracesSamplerRatio = 1.5 }, true},
		{"sampler ratio negative", func(c *Config) { c.OTELTracesSamplerRatio = -0.1 }, true},
		{"outbox batch size zero", func(c *Config) { c.OutboxBatchSize = 0 }, true},
		{"outbox poll interval zero", func(c *Config) { c.OutboxPollInterval = 0 }, true},
		{"definition client timeout zero", func(c *Config) { c.DefinitionClientTimeout = 0 }, true},
		{"eligibility client timeout zero", func(c *Config) { c.EligibilityClientTimeout = 0 }, true},
		{"token service client timeout zero", func(c *Config) { c.TokenServiceClientTimeout = 0 }, true},
		{"app env unknown", func(c *Config) { c.AppEnv = "production" }, true},
		{"app env empty", func(c *Config) { c.AppEnv = "" }, true},
		{"app env local", func(c *Config) { c.AppEnv = "local" }, false},
		{"app env staging", func(c *Config) { c.AppEnv = "staging" }, false},
		{"caller check off in local", func(c *Config) { c.AppEnv = "local"; c.CallerIdentityCheck = false; c.TenderCallers = nil }, false},
		{"caller check off in prod", func(c *Config) { c.AppEnv = "prod"; c.CallerIdentityCheck = false }, true},
		{"caller check with nobody admitted", func(c *Config) { c.TenderCallers = nil }, true},
		{"caller without a namespace", func(c *Config) { c.TenderCallers = []string{"tender-service"} }, true},
		{"rls violation export interval zero", func(c *Config) { c.RLSViolationExportInterval = 0 }, true},
		{"rls violation retention zero", func(c *Config) { c.RLSViolationRetention = 0 }, true},
		{"operational stats interval zero", func(c *Config) { c.OperationalStatsInterval = 0 }, true},
		{"outbox retention zero", func(c *Config) { c.OutboxRetention = 0 }, true},
		{"processed event retention zero", func(c *Config) { c.ProcessedEventRetention = 0 }, true},
		{"retention sweep interval zero", func(c *Config) { c.RetentionSweepInterval = 0 }, true},
		{"retention sweep batch zero", func(c *Config) { c.RetentionSweepBatch = 0 }, true},
		{"entitlements client timeout zero", func(c *Config) { c.EntitlementsClientTimeout = 0 }, true},
		{"entitlements cache ttl zero", func(c *Config) { c.EntitlementsCacheTTL = 0 }, true},
		{"entitlements freshness bound zero", func(c *Config) { c.EntitlementsFreshnessBound = 0 }, true},
		{"entitlements freshness bound below the ttl", func(c *Config) { c.EntitlementsFreshnessBound = 30 * time.Second }, true},
		{"entitlements freshness bound equal to the ttl", func(c *Config) { c.EntitlementsFreshnessBound = c.EntitlementsCacheTTL }, false},
		{"queue topology poll interval zero", func(c *Config) { c.QueueTopologyPollInterval = 0 }, true},
		{"queue topology poll interval beyond the alert's window", func(c *Config) { c.QueueTopologyPollInterval = 3 * time.Minute }, true},
		{"queue topology poll interval at the limit", func(c *Config) { c.QueueTopologyPollInterval = 2 * time.Minute }, false},
		{"tenant history retention zero while the purge is on", func(c *Config) { c.TenantPurgeEnabled = true; c.TenantHistoryRetention = 0 }, true},
		{"tenant history retention zero while the purge is off", func(c *Config) { c.TenantPurgeEnabled = false; c.TenantHistoryRetention = 0 }, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &Config{
				AppEnv:                     "dev",
				CallerIdentityCheck:        true,
				TenderCallers:              []string{"tender-app/tender-service"},
				DatabaseURL:                "postgres://x",
				HTTPPort:                   8080,
				MetricsPort:                9091,
				WorkerHealthPort:           8081,
				WorkerMetricsPort:          8082,
				PGMaxConns:                 10,
				PGMinConns:                 2,
				OTELTracesSamplerRatio:     1.0,
				OutboxBatchSize:            50,
				OutboxPollInterval:         time.Second,
				DefinitionClientTimeout:    5 * time.Second,
				EligibilityClientTimeout:   5 * time.Second,
				QueueTopologyPollInterval:  60 * time.Second,
				TokenServiceClientTimeout:  5 * time.Second,
				EntitlementsClientTimeout:  5 * time.Second,
				EntitlementsCacheTTL:       time.Minute,
				EntitlementsFreshnessBound: 10 * time.Minute,
				RLSViolationExportInterval: 30 * time.Second,
				RLSViolationRetention:      time.Hour,
				OperationalStatsInterval:   30 * time.Second,
				OutboxRetention:            time.Hour,
				ProcessedEventRetention:    time.Hour,
				RetentionSweepInterval:     time.Hour,
				RetentionSweepBatch:        100,
				TenantHistoryRetention:     time.Hour,

				ValkeyDialTimeout:                  time.Second,
				ValkeyReadTimeout:                  time.Second,
				ValkeyWriteTimeout:                 time.Second,
				IdempotencyTTL:                     time.Hour,
				GlueSchemaCacheTTL:                 5 * time.Minute,
				OpenBaoTimeout:                     time.Second,
				ConnectorAliasFetchTimeout:         time.Second,
				ConnectorAliasRefreshInterval:      time.Minute,
				ConnectorCompletionTimeout:         time.Second,
				ConnectorAuditRetention:            time.Hour,
				ConnectorStreamDeadLetterRetention: time.Hour,
				ConnectorTimeoutStorage:            time.Second,
				ConnectorTimeoutSendEmail:          time.Second,
				ConnectorTimeoutDocumentExtract:    time.Second,
				ConnectorTimeoutRestCall:           time.Second,
				ConnectorTimeoutSQLQuery:           time.Second,
				ConnectorTimeoutChatNotify:         time.Second,
				ConnectorPoolSizeStorage:           1,
				ConnectorPoolSizeSendEmail:         1,
				ConnectorPoolSizeDocumentExtract:   1,
				ConnectorPoolSizeRestCall:          1,
				ConnectorPoolSizeSQLQuery:          1,
				ConnectorPoolSizeChatNotify:        1,
			}
			tt.mutate(cfg)

			err := cfg.validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestLoad_DefaultServiceName(t *testing.T) {
	setValidEnv(t)
	t.Setenv("OTEL_SERVICE_NAME", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.OTELServiceName != "workflow-execution-service" {
		t.Errorf("OTELServiceName = %q, want workflow-execution-service", cfg.OTELServiceName)
	}
}

func TestOutboxRelayDSN(t *testing.T) {
	cfg := &Config{DatabaseURL: "postgres://primary"}
	if got := cfg.OutboxRelayDSN(); got != "postgres://primary" {
		t.Errorf("OutboxRelayDSN() = %q, want fallback to DatabaseURL", got)
	}

	cfg.OutboxRelayDatabaseURL = "postgres://relay"
	if got := cfg.OutboxRelayDSN(); got != "postgres://relay" {
		t.Errorf("OutboxRelayDSN() = %q, want OutboxRelayDatabaseURL", got)
	}
}

func TestGetEnvOrDefault(t *testing.T) {
	t.Setenv("TEST_STR_VAR", "value")
	if got := getEnvOrDefault("TEST_STR_VAR", "fallback"); got != "value" {
		t.Errorf("getEnvOrDefault() = %q, want %q", got, "value")
	}
	if got := getEnvOrDefault("TEST_STR_VAR_UNSET", "fallback"); got != "fallback" {
		t.Errorf("getEnvOrDefault() = %q, want fallback", got)
	}
}

func TestGetEnvIntOrDefault(t *testing.T) {
	t.Setenv("TEST_INT_VAR", "42")
	if got, err := getEnvIntOrDefault("TEST_INT_VAR", 1); got != 42 || err != nil {
		t.Errorf("getEnvIntOrDefault() = (%d, %v), want (42, nil)", got, err)
	}
	t.Setenv("TEST_INT_VAR_BAD", "not-an-int")
	if got, err := getEnvIntOrDefault("TEST_INT_VAR_BAD", 7); got != 7 || err == nil {
		t.Errorf("getEnvIntOrDefault() = (%d, %v), want (fallback 7, a parse error)", got, err)
	}
	if got, err := getEnvIntOrDefault("TEST_INT_VAR_UNSET", 9); got != 9 || err != nil {
		t.Errorf("getEnvIntOrDefault() = (%d, %v), want (9, nil)", got, err)
	}
}

func TestGetEnvBoolOrDefault(t *testing.T) {
	t.Setenv("TEST_BOOL_VAR", "false")
	if got, err := getEnvBoolOrDefault("TEST_BOOL_VAR", true); got || err != nil {
		t.Errorf("getEnvBoolOrDefault() = (%v, %v), want (false, nil)", got, err)
	}
	t.Setenv("TEST_BOOL_VAR_BAD", "not-a-bool")
	if got, err := getEnvBoolOrDefault("TEST_BOOL_VAR_BAD", true); !got || err == nil {
		t.Errorf("getEnvBoolOrDefault() = (%v, %v), want (fallback true, a parse error)", got, err)
	}
	if got, err := getEnvBoolOrDefault("TEST_BOOL_VAR_UNSET", true); !got || err != nil {
		t.Errorf("getEnvBoolOrDefault() = (%v, %v), want (true, nil)", got, err)
	}
}

func TestGetEnvFloat64OrDefault(t *testing.T) {
	t.Setenv("TEST_FLOAT_VAR", "0.5")
	if got, err := getEnvFloat64OrDefault("TEST_FLOAT_VAR", 1.0); got != 0.5 || err != nil {
		t.Errorf("getEnvFloat64OrDefault() = (%v, %v), want (0.5, nil)", got, err)
	}
	t.Setenv("TEST_FLOAT_VAR_BAD", "not-a-float")
	if got, err := getEnvFloat64OrDefault("TEST_FLOAT_VAR_BAD", 1.5); got != 1.5 || err == nil {
		t.Errorf("getEnvFloat64OrDefault() = (%v, %v), want (fallback 1.5, a parse error)", got, err)
	}
	if got, err := getEnvFloat64OrDefault("TEST_FLOAT_VAR_UNSET", 2.5); got != 2.5 || err != nil {
		t.Errorf("getEnvFloat64OrDefault() = (%v, %v), want (2.5, nil)", got, err)
	}
}

func TestGetEnvDurationOrDefault(t *testing.T) {
	t.Setenv("TEST_DURATION_VAR", "2s")
	if got, err := getEnvDurationOrDefault("TEST_DURATION_VAR", time.Second); got != 2*time.Second || err != nil {
		t.Errorf("getEnvDurationOrDefault() = (%v, %v), want (2s, nil)", got, err)
	}
	t.Setenv("TEST_DURATION_VAR_BAD", "not-a-duration")
	want := 30 * time.Second
	if got, err := getEnvDurationOrDefault("TEST_DURATION_VAR_BAD", want); got != want || err == nil {
		t.Errorf("getEnvDurationOrDefault() = (%v, %v), want (fallback %v, a parse error)", got, err, want)
	}
	if got, err := getEnvDurationOrDefault("TEST_DURATION_VAR_UNSET", want); got != want || err != nil {
		t.Errorf("getEnvDurationOrDefault() = (%v, %v), want (%v, nil)", got, err, want)
	}
}

// A binary needs only the settings it uses: the connector-worker has no
// database and publishes no events, and the migrate job needs only the DSN.
func TestLoad_ConnectorWorkerEnvironment(t *testing.T) {
	t.Setenv("APP_ENV", "prod")
	t.Setenv("DATABASE_URL", "")
	t.Setenv("OUTBOX_RELAY_DATABASE_URL", "")
	t.Setenv("AWS_USE_STUB", "false")
	t.Setenv("SNS_TOPIC_ARN", "")
	t.Setenv("GLUE_REGISTRY_NAME", "")
	t.Setenv("DEFINITION_SERVICE_URL", "http://definition:8080")

	if _, err := Load(); err != nil {
		t.Fatalf("Load() error = %v, want nil for the connector-worker's environment", err)
	}
}

func TestRequire(t *testing.T) {
	prod := func(c *Config) {
		c.AppEnv = "prod"
		c.OutboxRelayDatabaseURL = "postgres://relay"
		c.TokenServiceBaseURL = "http://token-service"
		c.AWSUseStub = false
		c.SNSTopicARN = "arn:aws:sns:x"
		c.GlueRegistryName = "wf-workflow-events"
		c.TemporalHostPort = "temporal:7233"
		c.TemporalNamespace = "workflow"
	}
	base := func() *Config {
		return &Config{
			AppEnv:               "dev",
			DatabaseURL:          "postgres://x",
			DefinitionServiceURL: "http://definition:8080",
			EligibilityBaseURL:   "http://eligibility",
			TokenServiceBaseURL:  "http://token-service",
			AWSUseStub:           true,

			ConnectorRetryMaxAttempts:    5,
			ConnectorRetryInitialBackoff: 500 * time.Millisecond,
			ConnectorRetryMaxBackoff:     10 * time.Second,
		}
	}
	tests := []struct {
		name    string
		require func(*Config) error
		mutate  func(*Config)
		wantErr string
	}{
		{"server valid in dev", (*Config).RequireServer, func(c *Config) {}, ""},
		{"server valid in production", (*Config).RequireServer, prod, ""},
		{"server needs a database", (*Config).RequireServer, func(c *Config) { c.DatabaseURL = "" }, "DATABASE_URL"},
		{"server needs the definition service", (*Config).RequireServer, func(c *Config) { c.DefinitionServiceURL = "" }, "DEFINITION_SERVICE_URL"},
		{"server needs the eligibility service", (*Config).RequireServer, func(c *Config) { c.EligibilityBaseURL = "" }, "ELIGIBILITY_BASE_URL"},
		{"server needs sns when not stubbed", (*Config).RequireServer, func(c *Config) { c.AWSUseStub = false; c.GlueRegistryName = "g" }, "SNS_TOPIC_ARN"},
		{"server needs glue when not stubbed", (*Config).RequireServer, func(c *Config) { c.AWSUseStub = false; c.SNSTopicARN = "arn" }, "GLUE_REGISTRY_NAME"},
		{"server refuses the stubbed publisher outside dev", (*Config).RequireServer, func(c *Config) { prod(c); c.AWSUseStub = true }, "AWS_USE_STUB"},
		{"server allows the stubbed publisher in local", (*Config).RequireServer, func(c *Config) { c.AppEnv = "local" }, ""},
		{"server needs the token service outside dev", (*Config).RequireServer, func(c *Config) { prod(c); c.TokenServiceBaseURL = "" }, "TOKEN_SERVICE_BASE_URL"},
		{"server needs the relay dsn outside dev", (*Config).RequireServer, func(c *Config) { prod(c); c.OutboxRelayDatabaseURL = "" }, "OUTBOX_RELAY_DATABASE_URL"},
		{"server behind a pooler needs a direct dsn for its locks outside dev", (*Config).RequireServer, func(c *Config) { prod(c); c.PGBouncerMode = true }, "LOCK_DATABASE_URL"},
		{"server behind a pooler is valid with a direct lock dsn", (*Config).RequireServer, func(c *Config) { prod(c); c.PGBouncerMode = true; c.LockDatabaseURL = "postgres://direct" }, ""},
		{"server behind a pooler may share the database in dev", (*Config).RequireServer, func(c *Config) { c.PGBouncerMode = true }, ""},

		{"worker valid in dev", (*Config).RequireWorker, func(c *Config) {}, ""},
		{"worker valid in production without the api's settings", (*Config).RequireWorker, func(c *Config) {
			c.AppEnv = "prod"
			c.TemporalHostPort = "temporal:7233"
			c.TemporalNamespace = "workflow"
		}, ""},
		{"worker needs a database", (*Config).RequireWorker, func(c *Config) { c.DatabaseURL = "" }, "DATABASE_URL"},
		{"worker needs the definition service", (*Config).RequireWorker, func(c *Config) { c.DefinitionServiceURL = "" }, "DEFINITION_SERVICE_URL"},

		{"connector-worker valid in production", (*Config).RequireConnectorWorker, func(c *Config) {
			c.AppEnv = "prod"
			c.OpenBaoToken = "bao-tok"
			c.ConnectorDocsBucket = "docs"
			c.OutboxRelayDatabaseURL = "postgres://relay"
		}, ""},
		{"connector-worker needs the relay database outside dev", (*Config).RequireConnectorWorker, func(c *Config) {
			c.AppEnv = "prod"
			c.OpenBaoToken = "bao-tok"
			c.ConnectorDocsBucket = "docs"
		}, "OUTBOX_RELAY_DATABASE_URL"},
		{"connector-worker needs a database", (*Config).RequireConnectorWorker, func(c *Config) { c.DatabaseURL = "" }, "DATABASE_URL"},
		{"connector-worker needs the document bucket outside dev", (*Config).RequireConnectorWorker, func(c *Config) {
			c.AppEnv = "prod"
			c.OpenBaoToken = "bao-tok"
			c.OutboxRelayDatabaseURL = "postgres://relay"
		}, "CONNECTOR_DOCS_BUCKET"},
		{"connector-worker needs a positive attempt limit", (*Config).RequireConnectorWorker, func(c *Config) { c.ConnectorRetryMaxAttempts = 0 }, "CONNECTOR_RETRY_MAX_ATTEMPTS"},
		{"connector-worker needs the backoff bounds in order", (*Config).RequireConnectorWorker, func(c *Config) {
			c.ConnectorRetryInitialBackoff = 10 * time.Second
			c.ConnectorRetryMaxBackoff = time.Second
		}, "CONNECTOR_RETRY_MAX_BACKOFF"},
		{"connector-worker needs the definition service", (*Config).RequireConnectorWorker, func(c *Config) { c.DefinitionServiceURL = "" }, "DEFINITION_SERVICE_URL"},
		{"connector-worker needs the openbao token outside dev", (*Config).RequireConnectorWorker, func(c *Config) { c.AppEnv = "prod" }, "OPENBAO_TOKEN"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := base()
			tt.mutate(cfg)
			err := tt.require(cfg)
			switch {
			case tt.wantErr == "" && err != nil:
				t.Errorf("error = %v, want nil", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Errorf("error = %v, want one naming %s", err, tt.wantErr)
			}
		})
	}
}

func TestLoad_RetentionDefaultsFollowTheLLD(t *testing.T) {
	setValidEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v, want nil", err)
	}
	if want := 7 * 365 * 24 * time.Hour; cfg.OutboxRetention != want {
		t.Errorf("OutboxRetention = %v, want the %v audit floor: outbox_events is the audit trail", cfg.OutboxRetention, want)
	}
	if want := 16 * 24 * time.Hour; cfg.ProcessedEventRetention != want {
		t.Errorf("ProcessedEventRetention = %v, want %v", cfg.ProcessedEventRetention, want)
	}
	if cfg.RetentionSweepInterval != 24*time.Hour || cfg.RetentionSweepBatch != 1000 {
		t.Errorf("sweep = %v every, batch %d; want daily, 1000", cfg.RetentionSweepInterval, cfg.RetentionSweepBatch)
	}
	if want := 7 * 365 * 24 * time.Hour; cfg.TenantHistoryRetention != want || !cfg.TenantPurgeEnabled {
		t.Errorf("tenant purge = %v retention, enabled %v; want %v and on: nothing is deleted before the audit period", cfg.TenantHistoryRetention, cfg.TenantPurgeEnabled, want)
	}
}

func TestLoad_TenantPurgeCanBeSwitchedOffAndTuned(t *testing.T) {
	setValidEnv(t)
	t.Setenv("TENANT_PURGE_ENABLED", "false")
	t.Setenv("TENANT_HISTORY_RETENTION", "720h")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.TenantPurgeEnabled || cfg.TenantHistoryRetention != 720*time.Hour {
		t.Errorf("tenant purge = enabled %v, retention %v; want off and 720h", cfg.TenantPurgeEnabled, cfg.TenantHistoryRetention)
	}
}

func TestLoad_StartRefusedStatusesDefaultToThePausedStatuses(t *testing.T) {
	setValidEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	want := []string{"suspended", "trial_expired", "cancelled"}
	if !slices.Equal(cfg.StartRefusedStatuses, want) {
		t.Errorf("StartRefusedStatuses = %v, want %v: no instance starts while the tenant's instances are paused", cfg.StartRefusedStatuses, want)
	}
}

func TestLoad_StartRefusedStatusesAreTrimmedAndLowerCased(t *testing.T) {
	setValidEnv(t)
	t.Setenv("START_REFUSED_STATUSES", " Suspended, trial_expired ,,CANCELLED")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	want := []string{"suspended", "trial_expired", "cancelled"}
	if len(cfg.StartRefusedStatuses) != len(want) {
		t.Fatalf("StartRefusedStatuses = %v, want %v", cfg.StartRefusedStatuses, want)
	}
	for i := range want {
		if cfg.StartRefusedStatuses[i] != want[i] {
			t.Errorf("StartRefusedStatuses = %v, want %v", cfg.StartRefusedStatuses, want)
		}
	}
}

func TestLoad_StartRefusedStatusesRefuseAnUnknownStatus(t *testing.T) {
	setValidEnv(t)
	t.Setenv("START_REFUSED_STATUSES", "suspended,frozen")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "START_REFUSED_STATUSES") {
		t.Fatalf("Load() error = %v, want one naming START_REFUSED_STATUSES: a misspelt status would silently refuse nothing", err)
	}
}

func TestLockDSN(t *testing.T) {
	cfg := &Config{DatabaseURL: "postgres://primary"}
	if got := cfg.LockDSN(); got != "postgres://primary" {
		t.Errorf("LockDSN() = %q, want fallback to DatabaseURL", got)
	}

	cfg.LockDatabaseURL = "postgres://direct"
	if got := cfg.LockDSN(); got != "postgres://direct" {
		t.Errorf("LockDSN() = %q, want LockDatabaseURL", got)
	}
}

func TestLoad_WorkflowCacheSizeDefaultsToTheSDKDefaultAndRefusesANegativeValue(t *testing.T) {
	setValidEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.WorkflowCacheSize != 0 {
		t.Errorf("WorkflowCacheSize = %d, want 0 (the SDK's own default)", cfg.WorkflowCacheSize)
	}

	t.Setenv("WORKFLOW_CACHE_SIZE", "500")
	cfg, err = Load()
	if err != nil || cfg.WorkflowCacheSize != 500 {
		t.Fatalf("Load() = %v, %v; want a cache size of 500", cfg, err)
	}

	t.Setenv("WORKFLOW_CACHE_SIZE", "-1")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "WORKFLOW_CACHE_SIZE") {
		t.Fatalf("Load() error = %v, want one naming WORKFLOW_CACHE_SIZE", err)
	}
}

func TestLoad_TenderActionCallers(t *testing.T) {
	cases := []struct {
		name, check, callers string
		want                 []string
	}{
		{"default", "", "", []string{"tender-app/tender-service", "tender-app/tender-worker"}},
		{"named", "true", " a/b ,, c/d", []string{"a/b", "c/d"}},
		{"check off", "false", "a/b", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setValidEnv(t)
			t.Setenv("CALLER_IDENTITY_CHECK", tc.check)
			t.Setenv("TENDER_CALLERS", tc.callers)
			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if got := cfg.TenderActionCallers(); !slices.Equal(got, tc.want) || (got == nil) != (tc.want == nil) {
				t.Fatalf("TenderActionCallers() = %v, want %v", got, tc.want)
			}
		})
	}
}
