package workflow

import (
	"fmt"
	"strings"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
)

// parseISODuration reads a boundary timer's period, which has no sign.
func parseISODuration(s string) (time.Duration, error) {
	if strings.HasPrefix(s, "-") || strings.HasPrefix(s, "+") {
		return 0, fmt.Errorf("workflow: %q is not an ISO 8601 period", s)
	}
	return domain.ParseISODuration(s)
}
