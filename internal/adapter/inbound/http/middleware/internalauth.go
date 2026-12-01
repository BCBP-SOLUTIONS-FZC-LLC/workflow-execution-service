package middleware

import (
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/observability"
)

// RequireSystemCaller admits a request only when x-tenant-roles lists the
// system role and x-user-id is set. The headers are not a credential: the
// mesh authenticates the calling workload (AuthorizationPolicy).
func RequireSystemCaller() gin.HandlerFunc {
	return func(c *gin.Context) {
		if reason := rejectionReason(c); reason != "" {
			observability.IncCounterVec(observability.InternalAuthRejectedTotal, reason)
			gincommon.AbortWithProblem(c, problem.NewUnauthorizedError("missing or invalid internal caller identity"))
			return
		}
		c.Next()
	}
}

func rejectionReason(c *gin.Context) string {
	switch {
	case strings.TrimSpace(c.GetHeader("x-user-id")) == "":
		return "missing_user"
	case !hasSystemRole(c.GetHeader("x-tenant-roles")):
		return "missing_role"
	}
	return ""
}

func hasSystemRole(roles string) bool {
	for _, r := range strings.Split(roles, ",") {
		if strings.TrimSpace(r) == domain.SystemCaller {
			return true
		}
	}
	return false
}
