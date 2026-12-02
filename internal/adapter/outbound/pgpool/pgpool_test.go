package pgpool_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/pgpool"
)

type warnLog struct{ warns []map[string]any }

func (l *warnLog) Debug(string, map[string]any) {}
func (l *warnLog) Info(string, map[string]any)  {}
func (l *warnLog) Warn(_ string, f map[string]any) {
	l.warns = append(l.warns, f)
}
func (l *warnLog) Error(string, map[string]any) {}

func TestBase_TakesPgcommonEnvironmentSettingsAndKeepsTheServiceOverrides(t *testing.T) {
	t.Setenv("PG_MAX_CONN_LIFETIME", "2h")
	t.Setenv("PG_STATEMENT_TIMEOUT", "15s")
	t.Setenv("PG_MAX_CONNS", "99")
	t.Setenv("DATABASE_URL", "postgres://env@db/x")

	cfg := pgpool.Base(&warnLog{}, "postgres://app@db/exec", 7, 3, true)

	assert.Equal(t, 2*time.Hour, cfg.MaxConnLifetime)
	assert.Equal(t, 15*time.Second, cfg.StatementTimeout)
	assert.Equal(t, "postgres://app@db/exec", cfg.DSN, "the per-pool DSN wins over DATABASE_URL")
	assert.Equal(t, int32(7), cfg.MaxConns, "the per-pool size wins over PG_MAX_CONNS")
	assert.Equal(t, int32(3), cfg.MinConns)
	assert.True(t, cfg.PGBouncerMode)
	assert.NotNil(t, cfg.Logger)
}

func TestBase_LogsPgcommonsWarningsAndToleratesNoLogger(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("PG_MAX_CONN_LIFETIME", "not-a-duration")
	log := &warnLog{}

	pgpool.Base(log, "postgres://app@db/exec", 1, 0, false)
	pgpool.Base(nil, "postgres://app@db/exec", 1, 0, false)

	assert.NotEmpty(t, log.warns)
	assert.Contains(t, log.warns[0], "key")
}

func TestBase_DoesNotWarnAboutADSNItNeverBuilds(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("PG_USER", "")
	t.Setenv("PG_DBNAME", "")
	log := &warnLog{}

	pgpool.Base(log, "postgres://app@db/exec", 1, 0, false)

	assert.Empty(t, log.warns, "the service supplies every DSN itself")
}
