package pgpool

import (
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/pglogger"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

// Base is the starting Config of every pool: pgcommon's own reading of the
// PG_* settings (connection lifetimes, statement and lock timeouts, health
// period), with its warnings about an insecure or invalid value logged, and
// the service's per-pool DSN and sizing on top.
func Base(log port.Logger, dsn string, maxConns, minConns int32, pgBouncer bool) pgcommon.Config {
	cfg, warnings := pgcommon.ConfigFromEnv()
	if log != nil {
		for _, w := range warnings {
			if buildsOwnDSN(w.Key) {
				continue
			}
			log.Warn("database configuration", map[string]any{"key": w.Key, "reason": w.Reason})
		}
	}
	cfg.DSN = dsn
	cfg.MaxConns = maxConns
	cfg.MinConns = minConns
	cfg.PGBouncerMode = pgBouncer
	cfg.Logger = pglogger.New(log)
	return cfg
}

// buildsOwnDSN reports the warnings about assembling a DSN from PG_HOST, PG_USER and the like. This
// service passes every pool's DSN itself, so those environment variables are never read for it.
func buildsOwnDSN(key string) bool {
	switch key {
	case "PG_USER/PG_DBNAME", "PG_USER", "PG_DBNAME", "PG_HOST", "PG_PORT", "PG_PASSWORD", "PG_SSLMODE":
		return true
	}
	return false
}
