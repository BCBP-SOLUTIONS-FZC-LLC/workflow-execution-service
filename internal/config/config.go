package config

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	AppEnv       string
	BuildVersion string

	HTTPPort          int
	MetricsPort       int
	WorkerHealthPort  int
	WorkerMetricsPort int

	OTELServiceName        string
	OTELExporterEndpoint   string
	OTELTracesExporter     string
	OTELExporterInsecure   bool
	OTELTracesSamplerRatio float64

	DatabaseURL            string
	PGMaxConns             int32
	PGMinConns             int32
	PGSlowQueryThresholdMS int
	PGBouncerMode          bool

	ValkeyAddr         string
	ValkeyPassword     string
	ValkeyDialTimeout  time.Duration
	ValkeyReadTimeout  time.Duration
	ValkeyWriteTimeout time.Duration
	IdempotencyTTL     time.Duration

	TemporalHostPort  string
	TemporalNamespace string
	TemporalTaskQueue string

	TemporalTLSCertPath string
	TemporalTLSKeyPath  string

	ShutdownDrainDelay time.Duration

	AWSUseStub     bool
	AWSRegion      string
	SNSTopicARN    string
	AWSEndpointURL string

	OutboxPollInterval time.Duration

	RLSViolationExportInterval time.Duration
	RLSViolationRetention      time.Duration
	OutboxRetention            time.Duration
	TenantPurgeEnabled         bool
	TenantHistoryRetention     time.Duration
	StartRefusedStatuses       []string
	ProcessedEventRetention    time.Duration
	RetentionSweepInterval     time.Duration
	RetentionSweepBatch        int
	OperationalStatsInterval   time.Duration
	OutboxBatchSize            int

	OutboxRelayDatabaseURL string
	LockDatabaseURL        string

	DefinitionServiceURL    string
	DefinitionClientTimeout time.Duration

	EligibilityBaseURL       string
	EligibilityClientTimeout time.Duration

	TokenServiceBaseURL       string
	TokenServiceClientTimeout time.Duration

	EntitlementsBaseURL        string
	EntitlementsClientTimeout  time.Duration
	EntitlementsCacheTTL       time.Duration
	EntitlementsFreshnessBound time.Duration

	QueueTopologyPollInterval time.Duration
	WorkflowCacheSize         int

	GlueRegistryName       string
	GlueSchemaCacheTTL     time.Duration
	GlueSchemaMaxStaleness time.Duration

	ConnectorStreamKey                 string
	ConnectorStreamGroup               string
	ConnectorStreamConsumerName        string
	ConnectorStreamBlockTimeout        time.Duration
	ConnectorStreamClaimMinIdle        time.Duration
	ConnectorStreamBatchSize           int64
	ConnectorStreamMaxDeliveries       int64
	ConnectorStreamDeadLetterKey       string
	ConnectorStreamDeadLetterRetention time.Duration

	OpenBaoAddr    string
	OpenBaoToken   string
	OpenBaoMount   string
	OpenBaoTimeout time.Duration

	ConnectorAliasFetchTimeout    time.Duration
	ConnectorAliasRefreshInterval time.Duration

	ConnectorPoolSizeStorage         int
	ConnectorPoolSizeSendEmail       int
	ConnectorPoolSizeDocumentExtract int
	ConnectorPoolSizeRestCall        int
	ConnectorPoolSizeSQLQuery        int
	ConnectorPoolSizeChatNotify      int
	ConnectorTimeoutStorage          time.Duration
	ConnectorTimeoutSendEmail        time.Duration
	ConnectorTimeoutDocumentExtract  time.Duration
	ConnectorTimeoutRestCall         time.Duration
	ConnectorTimeoutSQLQuery         time.Duration
	ConnectorTimeoutChatNotify       time.Duration

	ExecutionServiceInternalAddr string
	ConnectorCompletionTimeout   time.Duration

	ConnectorDocsBucket          string
	ConnectorRetryMaxAttempts    int
	ConnectorRetryInitialBackoff time.Duration
	ConnectorRetryMaxBackoff     time.Duration
	ConnectorAuditRetention      time.Duration

	// CallerIdentityCheck false is for a stack with no mesh: no caller has an identity there.
	CallerIdentityCheck bool
	TenderCallers       []string
}

func Load() (*Config, error) {
	if err := loadDotEnv(); err != nil {
		return nil, err
	}

	var parseErrs []string
	record := func(err error) {
		if err != nil {
			parseErrs = append(parseErrs, err.Error())
		}
	}
	envInt := func(key string, fallback int) int {
		v, err := getEnvIntOrDefault(key, fallback)
		record(err)
		return v
	}
	envInt32 := func(key string, fallback int32) int32 {
		v := envInt(key, int(fallback))
		if v < math.MinInt32 || v > math.MaxInt32 {
			record(fmt.Errorf("%s: %d does not fit in 32 bits", key, v))
			return fallback
		}
		return int32(v)
	}
	envBool := func(key string, fallback bool) bool {
		v, err := getEnvBoolOrDefault(key, fallback)
		record(err)
		return v
	}
	envFloat64 := func(key string, fallback float64) float64 {
		v, err := getEnvFloat64OrDefault(key, fallback)
		record(err)
		return v
	}
	envDuration := func(key string, fallback time.Duration) time.Duration {
		v, err := getEnvDurationOrDefault(key, fallback)
		record(err)
		return v
	}

	appEnv := getEnvOrDefault("APP_ENV", "")
	cfg := &Config{
		AppEnv:       appEnv,
		BuildVersion: getEnvOrDefault("BUILD_VERSION", "dev"),

		HTTPPort:          envInt("HTTP_PORT", 8080),
		MetricsPort:       envInt("METRICS_PORT", 9091),
		WorkerHealthPort:  envInt("WORKER_HEALTH_PORT", 8081),
		WorkerMetricsPort: envInt("WORKER_METRICS_PORT", 8082),

		OTELServiceName:        getEnvOrDefault("OTEL_SERVICE_NAME", "workflow-execution-service"),
		OTELExporterEndpoint:   getEnvOrDefault("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		OTELTracesExporter:     getEnvOrDefault("OTEL_TRACES_EXPORTER", ""),
		OTELExporterInsecure:   envBool("OTEL_EXPORTER_OTLP_INSECURE", true),
		OTELTracesSamplerRatio: envFloat64("OTEL_TRACES_SAMPLER_RATIO", 1.0),

		DatabaseURL:            getEnvOrDefault("DATABASE_URL", ""),
		PGMaxConns:             envInt32("PG_MAX_CONNS", 10),
		PGMinConns:             envInt32("PG_MIN_CONNS", 2),
		PGSlowQueryThresholdMS: envInt("PG_SLOW_QUERY_THRESHOLD_MS", 200),
		PGBouncerMode:          envBool("PG_BOUNCER_MODE", false),

		ValkeyAddr:         getEnvOrDefault("VALKEY_ADDR", "localhost:6379"),
		ValkeyPassword:     getEnvOrDefault("VALKEY_PASSWORD", ""),
		ValkeyDialTimeout:  envDuration("VALKEY_DIAL_TIMEOUT", 2*time.Second),
		ValkeyReadTimeout:  envDuration("VALKEY_READ_TIMEOUT", 1*time.Second),
		ValkeyWriteTimeout: envDuration("VALKEY_WRITE_TIMEOUT", 1*time.Second),
		IdempotencyTTL:     envDuration("IDEMPOTENCY_TTL", 24*time.Hour),

		TemporalHostPort:  getEnvOrDefault("TEMPORAL_HOST_PORT", devDefault(appEnv, "localhost:7233")),
		TemporalNamespace: getEnvOrDefault("TEMPORAL_NAMESPACE", devDefault(appEnv, "default")),
		TemporalTaskQueue: getEnvOrDefault("TEMPORAL_TASK_QUEUE", "wf-queue-default"),

		TemporalTLSCertPath: getEnvOrDefault("TEMPORAL_TLS_CERT_PATH", ""),
		TemporalTLSKeyPath:  getEnvOrDefault("TEMPORAL_TLS_KEY_PATH", ""),

		ShutdownDrainDelay: envDuration("SHUTDOWN_DRAIN_DELAY", 5*time.Second),

		AWSUseStub:     envBool("AWS_USE_STUB", true),
		AWSRegion:      getEnvOrDefault("AWS_REGION", "us-east-1"),
		SNSTopicARN:    getEnvOrDefault("SNS_TOPIC_ARN", ""),
		AWSEndpointURL: getEnvOrDefault("AWS_ENDPOINT_URL", ""),

		OutboxPollInterval: envDuration("OUTBOX_POLL_INTERVAL", 500*time.Millisecond),

		RLSViolationExportInterval: envDuration("RLS_VIOLATION_EXPORT_INTERVAL", 30*time.Second),
		RLSViolationRetention:      envDuration("RLS_VIOLATION_RETENTION", 7*24*time.Hour),
		OutboxRetention:            envDuration("OUTBOX_RETENTION", 7*365*24*time.Hour),
		TenantPurgeEnabled:         envBool("TENANT_PURGE_ENABLED", true),
		TenantHistoryRetention:     envDuration("TENANT_HISTORY_RETENTION", 7*365*24*time.Hour),
		CallerIdentityCheck:        envBool("CALLER_IDENTITY_CHECK", true),
		TenderCallers:              callerList(getEnvOrDefault("TENDER_CALLERS", "tender-app/tender-service,tender-app/tender-worker")),
		StartRefusedStatuses:       startRefusedStatuses(os.Getenv("START_REFUSED_STATUSES")),
		ProcessedEventRetention:    envDuration("PROCESSED_EVENT_RETENTION", 16*24*time.Hour),
		RetentionSweepInterval:     envDuration("RETENTION_SWEEP_INTERVAL", 24*time.Hour),
		RetentionSweepBatch:        envInt("RETENTION_SWEEP_BATCH", 1000),
		OperationalStatsInterval:   envDuration("OPERATIONAL_STATS_INTERVAL", 30*time.Second),
		OutboxBatchSize:            envInt("OUTBOX_BATCH_SIZE", 50),
		OutboxRelayDatabaseURL:     getEnvOrDefault("OUTBOX_RELAY_DATABASE_URL", ""),
		LockDatabaseURL:            getEnvOrDefault("LOCK_DATABASE_URL", ""),

		DefinitionServiceURL:    getEnvOrDefault("DEFINITION_SERVICE_URL", ""),
		DefinitionClientTimeout: envDuration("DEFINITION_CLIENT_TIMEOUT", 5*time.Second),

		EligibilityBaseURL:       getEnvOrDefault("ELIGIBILITY_BASE_URL", ""),
		EligibilityClientTimeout: envDuration("ELIGIBILITY_CLIENT_TIMEOUT", 5*time.Second),

		TokenServiceBaseURL:       getEnvOrDefault("TOKEN_SERVICE_BASE_URL", ""),
		TokenServiceClientTimeout: envDuration("TOKEN_SERVICE_CLIENT_TIMEOUT", 5*time.Second),

		EntitlementsBaseURL:        getEnvOrDefault("ENTITLEMENTS_BASE_URL", ""),
		EntitlementsClientTimeout:  envDuration("ENTITLEMENTS_CLIENT_TIMEOUT", 5*time.Second),
		EntitlementsCacheTTL:       envDuration("ENTITLEMENTS_CACHE_TTL", 60*time.Second),
		EntitlementsFreshnessBound: envDuration("ENTITLEMENTS_FRESHNESS_BOUND", 10*time.Minute),

		QueueTopologyPollInterval: envDuration("QUEUE_TOPOLOGY_POLL_INTERVAL", 60*time.Second),
		WorkflowCacheSize:         envInt("WORKFLOW_CACHE_SIZE", 0),

		GlueRegistryName:       getEnvOrDefault("GLUE_REGISTRY_NAME", ""),
		GlueSchemaCacheTTL:     envDuration("GLUE_SCHEMA_CACHE_TTL", 5*time.Minute),
		GlueSchemaMaxStaleness: envDuration("GLUE_SCHEMA_MAX_STALENESS", time.Hour),

		ConnectorStreamKey:                 getEnvOrDefault("CONNECTOR_STREAM_KEY", "connector-tasks"),
		ConnectorStreamGroup:               getEnvOrDefault("CONNECTOR_STREAM_GROUP", "connector-worker"),
		ConnectorStreamConsumerName:        getEnvOrDefault("CONNECTOR_STREAM_CONSUMER_NAME", ""),
		ConnectorStreamBlockTimeout:        envDuration("CONNECTOR_STREAM_BLOCK_TIMEOUT", 5*time.Second),
		ConnectorStreamClaimMinIdle:        envDuration("CONNECTOR_STREAM_CLAIM_MIN_IDLE", 30*time.Second),
		ConnectorStreamBatchSize:           int64(envInt("CONNECTOR_STREAM_BATCH_SIZE", 10)),
		ConnectorStreamMaxDeliveries:       int64(envInt("CONNECTOR_STREAM_MAX_DELIVERIES", 10)),
		ConnectorStreamDeadLetterKey:       getEnvOrDefault("CONNECTOR_STREAM_DEAD_LETTER_KEY", "connector-tasks-dead"),
		ConnectorStreamDeadLetterRetention: envDuration("CONNECTOR_STREAM_DEAD_LETTER_RETENTION", 30*24*time.Hour),

		OpenBaoAddr:    getEnvOrDefault("OPENBAO_ADDR", ""),
		OpenBaoToken:   getEnvOrDefault("OPENBAO_TOKEN", ""),
		OpenBaoMount:   getEnvOrDefault("OPENBAO_MOUNT", "secret"),
		OpenBaoTimeout: envDuration("OPENBAO_TIMEOUT", 5*time.Second),

		ConnectorAliasFetchTimeout:    envDuration("CONNECTOR_ALIAS_FETCH_TIMEOUT", 10*time.Second),
		ConnectorAliasRefreshInterval: envDuration("CONNECTOR_ALIAS_REFRESH_INTERVAL", 5*time.Minute),

		ConnectorPoolSizeStorage:         envInt("CONNECTOR_POOL_SIZE_STORAGE", 10),
		ConnectorPoolSizeSendEmail:       envInt("CONNECTOR_POOL_SIZE_SEND_EMAIL", 5),
		ConnectorPoolSizeDocumentExtract: envInt("CONNECTOR_POOL_SIZE_DOCUMENT_EXTRACT", 10),
		ConnectorPoolSizeRestCall:        envInt("CONNECTOR_POOL_SIZE_REST_CALL", 20),
		ConnectorPoolSizeSQLQuery:        envInt("CONNECTOR_POOL_SIZE_SQL_QUERY", 15),
		ConnectorPoolSizeChatNotify:      envInt("CONNECTOR_POOL_SIZE_CHAT_NOTIFY", 5),

		ConnectorTimeoutStorage:         envDuration("CONNECTOR_TIMEOUT_STORAGE", 60*time.Second),
		ConnectorTimeoutSendEmail:       envDuration("CONNECTOR_TIMEOUT_SEND_EMAIL", 10*time.Second),
		ConnectorTimeoutDocumentExtract: envDuration("CONNECTOR_TIMEOUT_DOCUMENT_EXTRACT", 60*time.Second),
		ConnectorTimeoutRestCall:        envDuration("CONNECTOR_TIMEOUT_REST_CALL", 30*time.Second),
		ConnectorTimeoutSQLQuery:        envDuration("CONNECTOR_TIMEOUT_SQL_QUERY", 15*time.Second),
		ConnectorTimeoutChatNotify:      envDuration("CONNECTOR_TIMEOUT_CHAT_NOTIFY", 10*time.Second),

		ExecutionServiceInternalAddr: getEnvOrDefault("EXECUTION_SERVICE_INTERNAL_ADDR", ""),
		ConnectorCompletionTimeout:   envDuration("CONNECTOR_COMPLETION_TIMEOUT", 5*time.Second),

		ConnectorDocsBucket:          getEnvOrDefault("CONNECTOR_DOCS_BUCKET", ""),
		ConnectorRetryMaxAttempts:    envInt("CONNECTOR_RETRY_MAX_ATTEMPTS", 5),
		ConnectorRetryInitialBackoff: envDuration("CONNECTOR_RETRY_INITIAL_BACKOFF", 500*time.Millisecond),
		ConnectorRetryMaxBackoff:     envDuration("CONNECTOR_RETRY_MAX_BACKOFF", 10*time.Second),
		ConnectorAuditRetention:      envDuration("CONNECTOR_AUDIT_RETENTION", 90*24*time.Hour),
	}

	if len(parseErrs) > 0 {
		return nil, fmt.Errorf("invalid environment variable(s): %s", strings.Join(parseErrs, "; "))
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

const maxShutdownDrainDelay = 15 * time.Second

var meshlessAppEnvs = []string{"local", "dev", "test"}

var callerPattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?/[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)

var appEnvs = []string{"local", "dev", "test", "staging", "prod"}

func devDefault(appEnv, value string) string {
	if appEnv == "dev" || appEnv == "local" {
		return value
	}
	return ""
}

func (c *Config) TraceExportEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(c.OTELExporterEndpoint)) {
	case "", "none", "off", "disabled":
		return false
	}
	return !strings.EqualFold(strings.TrimSpace(c.OTELTracesExporter), "none")
}

func (c *Config) IsDev() bool {
	return c.AppEnv == "dev" || c.AppEnv == "local"
}

func (c *Config) validate() error {
	if !slices.Contains(appEnvs, c.AppEnv) {
		return fmt.Errorf("APP_ENV must be one of %s", strings.Join(appEnvs, ", "))
	}
	if !c.CallerIdentityCheck && !slices.Contains(meshlessAppEnvs, c.AppEnv) {
		return fmt.Errorf("CALLER_IDENTITY_CHECK may be false only when APP_ENV is one of %s", strings.Join(meshlessAppEnvs, ", "))
	}
	if c.CallerIdentityCheck && len(c.TenderCallers) == 0 {
		return fmt.Errorf("TENDER_CALLERS must name at least one caller while CALLER_IDENTITY_CHECK is true")
	}
	for _, caller := range c.TenderCallers {
		if !callerPattern.MatchString(caller) {
			return fmt.Errorf("TENDER_CALLERS names %q, which is not <namespace>/<service account>", caller)
		}
	}
	if c.HTTPPort < 1 || c.HTTPPort > 65535 {
		return fmt.Errorf("HTTP_PORT must be in [1, 65535]")
	}
	if c.MetricsPort < 1 || c.MetricsPort > 65535 {
		return fmt.Errorf("METRICS_PORT must be in [1, 65535]")
	}
	if c.WorkerHealthPort < 1 || c.WorkerHealthPort > 65535 {
		return fmt.Errorf("WORKER_HEALTH_PORT must be in [1, 65535]")
	}
	if c.WorkerMetricsPort < 1 || c.WorkerMetricsPort > 65535 {
		return fmt.Errorf("WORKER_METRICS_PORT must be in [1, 65535]")
	}
	if err := c.validateDistinctPorts(); err != nil {
		return err
	}
	if err := c.validatePositiveSettings(); err != nil {
		return err
	}
	if c.PGMaxConns <= 0 {
		return fmt.Errorf("PG_MAX_CONNS must be > 0")
	}
	if c.PGMinConns < 0 {
		return fmt.Errorf("PG_MIN_CONNS must be >= 0")
	}
	if c.PGMinConns > c.PGMaxConns {
		return fmt.Errorf("PG_MIN_CONNS must be <= PG_MAX_CONNS")
	}
	if math.IsNaN(c.OTELTracesSamplerRatio) || c.OTELTracesSamplerRatio < 0.0 || c.OTELTracesSamplerRatio > 1.0 {
		return fmt.Errorf("OTEL_TRACES_SAMPLER_RATIO must be in [0.0, 1.0]")
	}
	if c.OutboxBatchSize <= 0 {
		return fmt.Errorf("OUTBOX_BATCH_SIZE must be > 0")
	}
	if c.RLSViolationExportInterval <= 0 {
		return fmt.Errorf("RLS_VIOLATION_EXPORT_INTERVAL must be > 0")
	}
	if c.RLSViolationRetention <= 0 {
		return fmt.Errorf("RLS_VIOLATION_RETENTION must be > 0")
	}
	if c.OutboxRetention <= 0 {
		return fmt.Errorf("OUTBOX_RETENTION must be > 0")
	}
	for _, status := range c.StartRefusedStatuses {
		if !slices.Contains(knownTenantStatuses, status) {
			return fmt.Errorf("START_REFUSED_STATUSES names %q, which is not one of %s", status, strings.Join(knownTenantStatuses, ", "))
		}
	}
	if c.TenantHistoryRetention <= 0 {
		return fmt.Errorf("TENANT_HISTORY_RETENTION must be > 0")
	}
	if c.ProcessedEventRetention <= 0 {
		return fmt.Errorf("PROCESSED_EVENT_RETENTION must be > 0")
	}
	if c.RetentionSweepInterval <= 0 {
		return fmt.Errorf("RETENTION_SWEEP_INTERVAL must be > 0")
	}
	if c.RetentionSweepBatch <= 0 {
		return fmt.Errorf("RETENTION_SWEEP_BATCH must be > 0")
	}
	if c.OperationalStatsInterval <= 0 {
		return fmt.Errorf("OPERATIONAL_STATS_INTERVAL must be > 0")
	}
	if c.OutboxPollInterval <= 0 {
		return fmt.Errorf("OUTBOX_POLL_INTERVAL must be > 0")
	}
	if c.DefinitionClientTimeout <= 0 {
		return fmt.Errorf("DEFINITION_CLIENT_TIMEOUT must be > 0")
	}
	if c.EligibilityClientTimeout <= 0 {
		return fmt.Errorf("ELIGIBILITY_CLIENT_TIMEOUT must be > 0")
	}
	if c.TokenServiceClientTimeout <= 0 {
		return fmt.Errorf("TOKEN_SERVICE_CLIENT_TIMEOUT must be > 0")
	}
	if c.EntitlementsClientTimeout <= 0 {
		return fmt.Errorf("ENTITLEMENTS_CLIENT_TIMEOUT must be > 0")
	}
	if c.EntitlementsCacheTTL <= 0 {
		return fmt.Errorf("ENTITLEMENTS_CACHE_TTL must be > 0")
	}
	if c.EntitlementsFreshnessBound <= 0 || c.EntitlementsFreshnessBound < c.EntitlementsCacheTTL {
		return fmt.Errorf("ENTITLEMENTS_FRESHNESS_BOUND must be > 0 and not below ENTITLEMENTS_CACHE_TTL")
	}
	if (c.TemporalTLSCertPath == "") != (c.TemporalTLSKeyPath == "") {
		return fmt.Errorf("TEMPORAL_TLS_CERT_PATH and TEMPORAL_TLS_KEY_PATH must be set together: a client certificate needs its key")
	}
	if c.ShutdownDrainDelay < 0 || c.ShutdownDrainDelay >= maxShutdownDrainDelay {
		return fmt.Errorf("SHUTDOWN_DRAIN_DELAY must be >= 0 and below %s: the drain and the 30s shutdown deadline must fit the API pod's 45s grace period", maxShutdownDrainDelay)
	}
	if c.GlueSchemaMaxStaleness < 0 {
		return fmt.Errorf("GLUE_SCHEMA_MAX_STALENESS must be >= 0: 0 disables serving a stale schema version id")
	}
	if c.WorkflowCacheSize < 0 {
		return fmt.Errorf("WORKFLOW_CACHE_SIZE must be >= 0")
	}
	if c.QueueTopologyPollInterval <= 0 || c.QueueTopologyPollInterval > 2*time.Minute {
		return fmt.Errorf("QUEUE_TOPOLOGY_POLL_INTERVAL must be > 0 and at most 2m: the queue polling alerts treat a queue unpolled for 5 minutes as stalled")
	}
	return nil
}

func (c *Config) RequireServer() error {
	if c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if err := c.requireDefinitionServiceURL(); err != nil {
		return err
	}
	if c.EligibilityBaseURL == "" {
		return fmt.Errorf("ELIGIBILITY_BASE_URL is required")
	}
	if err := c.requireIdentityServiceAddress(); err != nil {
		return err
	}
	if err := c.requireTemporal(); err != nil {
		return err
	}
	if c.AWSUseStub && !c.IsDev() {
		return fmt.Errorf("AWS_USE_STUB must be false outside dev and local")
	}
	if !c.AWSUseStub {
		if c.SNSTopicARN == "" {
			return fmt.Errorf("SNS_TOPIC_ARN is required when AWS_USE_STUB=false")
		}
		if c.GlueRegistryName == "" {
			return fmt.Errorf("GLUE_REGISTRY_NAME is required when AWS_USE_STUB=false")
		}
	}
	if !c.IsDev() {
		if c.OutboxRelayDatabaseURL == "" {
			return fmt.Errorf("OUTBOX_RELAY_DATABASE_URL is required outside dev and local — a missing relay DSN would silently fall back to the RLS-enforced app role and see zero rows forever")
		}
		if c.PGBouncerMode && c.LockDatabaseURL == "" {
			return fmt.Errorf("LOCK_DATABASE_URL is required outside dev and local when PG_BOUNCER_MODE is true — a session advisory lock taken through a transaction-pooling proxy can stay held on a server connection and block tenant events")
		}
	}
	return nil
}

func (c *Config) requireTemporal() error {
	if c.IsDev() {
		return nil
	}
	if c.TemporalHostPort == "" {
		return fmt.Errorf("TEMPORAL_HOST_PORT is required outside dev and local")
	}
	if c.TemporalNamespace == "" {
		return fmt.Errorf("TEMPORAL_NAMESPACE is required outside dev and local")
	}
	return nil
}

func (c *Config) requireDefinitionServiceURL() error {
	if c.DefinitionServiceURL == "" {
		return fmt.Errorf("DEFINITION_SERVICE_URL is required")
	}
	u, err := url.Parse(c.DefinitionServiceURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("DEFINITION_SERVICE_URL must be an http or https URL with a host, got %q", c.DefinitionServiceURL)
	}
	return nil
}

func (c *Config) requireIdentityServiceAddress() error {
	if c.TokenServiceBaseURL == "" {
		return fmt.Errorf("TOKEN_SERVICE_BASE_URL is required: the API reads each tenant's automation principal from the identity service")
	}
	u, err := url.Parse(c.TokenServiceBaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("TOKEN_SERVICE_BASE_URL must be an http or https URL with a host, got %q", c.TokenServiceBaseURL)
	}
	return nil
}

func (c *Config) RequireWorker() error {
	if c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if err := c.requireDefinitionServiceURL(); err != nil {
		return err
	}
	return c.requireTemporal()
}

func (c *Config) RequireConnectorWorker() error {
	if err := c.requireDefinitionServiceURL(); err != nil {
		return err
	}
	if c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if c.ConnectorRetryMaxAttempts < 1 {
		return fmt.Errorf("CONNECTOR_RETRY_MAX_ATTEMPTS must be at least 1")
	}
	if c.ConnectorRetryInitialBackoff <= 0 || c.ConnectorRetryMaxBackoff < c.ConnectorRetryInitialBackoff {
		return fmt.Errorf("CONNECTOR_RETRY_MAX_BACKOFF must not be below CONNECTOR_RETRY_INITIAL_BACKOFF, which must be positive")
	}
	if !c.IsDev() {
		if c.OpenBaoToken == "" {
			return fmt.Errorf("OPENBAO_TOKEN is required outside dev and local")
		}
		if c.ConnectorDocsBucket == "" {
			return fmt.Errorf("CONNECTOR_DOCS_BUCKET is required outside dev and local")
		}
		if c.OutboxRelayDatabaseURL == "" {
			return fmt.Errorf("OUTBOX_RELAY_DATABASE_URL is required outside dev and local: the connector audit prune needs the relay role, which bypasses row-level security")
		}
	}
	return nil
}

func (c *Config) OutboxRelayDSN() string {
	if c.OutboxRelayDatabaseURL != "" {
		return c.OutboxRelayDatabaseURL
	}
	return c.DatabaseURL
}

func (c *Config) LockDSN() string {
	if c.LockDatabaseURL != "" {
		return c.LockDatabaseURL
	}
	return c.DatabaseURL
}

const defaultStartRefusedStatuses = "suspended,trial_expired,cancelled"

// TenderActionCallers is nil when no caller can be told apart.
func (c *Config) TenderActionCallers() []string {
	if !c.CallerIdentityCheck {
		return nil
	}
	return c.TenderCallers
}

func callerList(raw string) []string {
	var callers []string
	for part := range strings.SplitSeq(raw, ",") {
		if caller := strings.TrimSpace(part); caller != "" {
			callers = append(callers, caller)
		}
	}
	return callers
}

func startRefusedStatuses(raw string) []string {
	if statuses := csvLower(raw); len(statuses) > 0 {
		return statuses
	}
	return csvLower(defaultStartRefusedStatuses)
}

func loadDotEnv() error {
	// The parser's message quotes the rest of the file, which can hold secrets, so it is not passed on.
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return errors.New("reading .env file: the file is malformed (content withheld)")
	}
	return nil
}

var knownTenantStatuses = []string{"trial", "active", "past_due", "cancelled", "suspended", "trial_expired", "offboarded"}

func csvLower(list string) []string {
	var out []string
	for _, part := range strings.Split(list, ",") {
		if v := strings.ToLower(strings.TrimSpace(part)); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func getEnvOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvIntOrDefault(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return fallback, fmt.Errorf("%s=%q: %w", key, v, err)
	}
	return i, nil
}

func getEnvBoolOrDefault(key string, fallback bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback, fmt.Errorf("%s=%q: %w", key, v, err)
	}
	return b, nil
}

func getEnvFloat64OrDefault(key string, fallback float64) (float64, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback, fmt.Errorf("%s=%q: %w", key, v, err)
	}
	return f, nil
}

func getEnvDurationOrDefault(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback, fmt.Errorf("%s=%q: %w", key, v, err)
	}
	return d, nil
}

func VersionRequested() bool {
	return len(os.Args) > 1 && os.Args[1] == "version"
}
