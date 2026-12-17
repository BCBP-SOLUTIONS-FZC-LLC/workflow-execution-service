package handler

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

const clientCertHeader = "X-Forwarded-Client-Cert"

var spiffeServiceAccount = regexp.MustCompile(`^spiffe://[^/]+/ns/([^/]+)/sa/([^/]+)$`)

// OnInstance and OnTask refuse an action on a Tender's instance that does not come from the Tender
// Service, so every such action passes that service's checks (LLD §9.2).
func (h *Handler) OnInstance(next gin.HandlerFunc) gin.HandlerFunc {
	return h.throughTenderService(next, func(ctx context.Context, tenantID, id uuid.UUID) (port.SubjectType, error) {
		return h.subjectTypes.OfInstance(ctx, tenantID, id)
	})
}

func (h *Handler) OnTask(next gin.HandlerFunc) gin.HandlerFunc {
	return h.throughTenderService(next, func(ctx context.Context, tenantID, id uuid.UUID) (port.SubjectType, error) {
		return h.subjectTypes.OfTask(ctx, tenantID, id)
	})
}

func (h *Handler) throughTenderService(
	next gin.HandlerFunc, subjectTypeOf func(ctx context.Context, tenantID, id uuid.UUID) (port.SubjectType, error),
) gin.HandlerFunc {
	return func(c *gin.Context) {
		if h.actsForTender(c) {
			next(c)
			return
		}
		tenantID, _, ok := callerIdentity(c)
		if !ok {
			return
		}
		id, err := uuid.Parse(c.Param("id"))
		if err != nil {
			next(c)
			return
		}
		subjectType, err := subjectTypeOf(c.Request.Context(), tenantID, id)
		if err != nil && !errors.Is(err, port.ErrInstanceNotFound) && !errors.Is(err, port.ErrTaskNotFound) {
			errResponse(c, err)
			return
		}
		if subjectType == port.SubjectTypeTender {
			writeTenderOnly(c)
			return
		}
		next(c)
	}
}

func writeTenderOnly(c *gin.Context) {
	writeProblem(c, http.StatusForbidden, CodeForbidden, "a Tender's instance is acted on through the Tender Service only", nil)
}

// actsForTender is true for every caller where no mesh names the callers (CALLER_IDENTITY_CHECK false).
func (h *Handler) actsForTender(c *gin.Context) bool {
	return h.tenderCallers == nil || slices.Contains(h.tenderCallers, meshCaller(c.Request.Header))
}

// meshCaller is the caller as <namespace>/<service account>. The sidecar replaces any header a client
// sends; the last element is the nearest peer.
func meshCaller(header http.Header) string {
	elements := splitOutsideQuotes(header.Get(clientCertHeader), ',')
	for _, field := range splitOutsideQuotes(elements[len(elements)-1], ';') {
		key, value, _ := strings.Cut(field, "=")
		if !strings.EqualFold(strings.TrimSpace(key), "URI") {
			continue
		}
		if m := spiffeServiceAccount.FindStringSubmatch(strings.Trim(strings.TrimSpace(value), `"`)); m != nil {
			return m[1] + "/" + m[2]
		}
		return ""
	}
	return ""
}

func splitOutsideQuotes(s string, sep rune) []string {
	quoted := false
	parts := []string{""}
	for _, r := range s {
		if r == '"' {
			quoted = !quoted
		}
		if r == sep && !quoted {
			parts = append(parts, "")
			continue
		}
		parts[len(parts)-1] += string(r)
	}
	return parts
}
