package temporallogger_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	tlog "go.temporal.io/sdk/log"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/temporallogger"
)

type entry struct {
	level  string
	msg    string
	fields map[string]any
}

type recorder struct{ entries []entry }

func (r *recorder) Debug(msg string, f map[string]any) { r.add("debug", msg, f) }
func (r *recorder) Info(msg string, f map[string]any)  { r.add("info", msg, f) }
func (r *recorder) Warn(msg string, f map[string]any)  { r.add("warn", msg, f) }
func (r *recorder) Error(msg string, f map[string]any) { r.add("error", msg, f) }
func (r *recorder) add(l, m string, f map[string]any) {
	r.entries = append(r.entries, entry{l, m, f})
}

func TestLogger_DelegatesEachLevelWithKeyvalsAsFields(t *testing.T) {
	rec := &recorder{}
	l := temporallogger.New(rec)

	l.Debug("d", "k", 1)
	l.Info("i")
	l.Warn("w", "a", "b")
	l.Error("e", "err", "boom")

	assert.Equal(t, []entry{
		{"debug", "d", map[string]any{"k": 1}},
		{"info", "i", nil},
		{"warn", "w", map[string]any{"a": "b"}},
		{"error", "e", map[string]any{"err": "boom"}},
	}, rec.entries)
}

func TestLogger_WithPrependsFieldsWithoutMutatingTheParent(t *testing.T) {
	rec := &recorder{}
	parent := temporallogger.New(rec)
	child := parent.(tlog.WithLogger).With("workflow_id", "w1")

	child.Info("hello", "k", "v")
	parent.Info("plain")

	assert.Equal(t, map[string]any{"workflow_id": "w1", "k": "v"}, rec.entries[0].fields)
	assert.Nil(t, rec.entries[1].fields)
}

func TestLogger_AnOddKeyvalIsKeptWithANilValue(t *testing.T) {
	rec := &recorder{}

	temporallogger.New(rec).Info("odd", "lonely")

	assert.Equal(t, map[string]any{"lonely": nil}, rec.entries[0].fields)
}
