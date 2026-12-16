package handler

import (
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-models/v2/pkg/dsl"
)

type outsideAnswerReq struct {
	Variables map[string]any `json:"variables"`
}

func (h *Handler) CompleteOutsideWait(c *gin.Context) {
	h.answerOutsideWait(c, c.Param("node"))
}

func (h *Handler) FireOutsideBoundary(c *gin.Context) {
	h.answerOutsideWait(c, dsl.BoundaryWaitKey(c.Param("node"), c.Param("boundary")))
}

func (h *Handler) answerOutsideWait(c *gin.Context, key string) {
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	instanceID, ok := parseIDParam(c)
	if !ok {
		return
	}
	present, ok := requestBodyPresent(c)
	if !ok {
		return
	}
	var req outsideAnswerReq
	if present && !bindJSON(c, &req) {
		return
	}
	if err := h.instances.AnswerOutsideWait(c.Request.Context(), tenantID, instanceID, readScope(c, userID), key, req.Variables); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}

type internalOutsideAnswerReq struct {
	TenantID  uuid.UUID      `json:"tenant_id" binding:"required"`
	Variables map[string]any `json:"variables"`
}

func (h *Handler) InternalCompleteOutsideWait(c *gin.Context) {
	h.internalAnswerOutsideWait(c, c.Param("node"))
}

func (h *Handler) InternalFireOutsideBoundary(c *gin.Context) {
	h.internalAnswerOutsideWait(c, dsl.BoundaryWaitKey(c.Param("node"), c.Param("boundary")))
}

func (h *Handler) internalAnswerOutsideWait(c *gin.Context, key string) {
	instanceID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req internalOutsideAnswerReq
	if !bindInternalJSON(c, &req) {
		return
	}
	ctx := c.Request.Context()
	if !allowTenderOnly(c, func() (port.SubjectType, error) { return h.subjectTypes.OfInstance(ctx, req.TenantID, instanceID) }) {
		return
	}
	if err := h.instances.AnswerOutsideWait(ctx, req.TenantID, instanceID, systemCallerScope, key, req.Variables); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}
