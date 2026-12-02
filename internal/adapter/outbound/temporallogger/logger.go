package temporallogger

import (
	"fmt"

	tlog "go.temporal.io/sdk/log"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

type adapter struct {
	log  port.Logger
	base []any
}

// New routes the Temporal SDK's own log lines through port.Logger, so they
// leave the process the same way every other line does.
func New(log port.Logger) tlog.Logger {
	return adapter{log: log}
}

func (a adapter) Debug(msg string, keyvals ...any) { a.log.Debug(msg, a.fields(keyvals)) }
func (a adapter) Info(msg string, keyvals ...any)  { a.log.Info(msg, a.fields(keyvals)) }
func (a adapter) Warn(msg string, keyvals ...any)  { a.log.Warn(msg, a.fields(keyvals)) }
func (a adapter) Error(msg string, keyvals ...any) { a.log.Error(msg, a.fields(keyvals)) }

func (a adapter) With(keyvals ...any) tlog.Logger {
	base := make([]any, 0, len(a.base)+len(keyvals))
	base = append(append(base, a.base...), keyvals...)
	return adapter{log: a.log, base: base}
}

func (a adapter) fields(keyvals []any) map[string]any {
	all := append(append([]any(nil), a.base...), keyvals...)
	if len(all) == 0 {
		return nil
	}
	m := make(map[string]any, (len(all)+1)/2)
	for i := 0; i < len(all); i += 2 {
		key := fmt.Sprint(all[i])
		if i+1 == len(all) {
			m[key] = nil
			break
		}
		m[key] = all[i+1]
	}
	return m
}
