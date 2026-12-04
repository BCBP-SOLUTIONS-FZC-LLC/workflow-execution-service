package handler

import (
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

// The system caller acts for a calling service across the whole tenant, so its reads carry no
// department scope.
var systemCallerScope = port.ReadScope{IsAdmin: true}

func (h *Handler) InternalGetInstance(c *gin.Context) {
	tenantID, ok := internalIDQuery(c, "tenant_id")
	if !ok {
		return
	}
	h.writeInstanceDetail(c, tenantID, systemCallerScope)
}

func (h *Handler) InternalListInstances(c *gin.Context) {
	tenantID, ok := internalIDQuery(c, "tenant_id")
	if !ok {
		return
	}
	h.writeInstanceList(c, tenantID, systemCallerScope)
}

type internalPauseInstanceReq struct {
	TenantID      uuid.UUID `json:"tenant_id" binding:"required"`
	Reason        string    `json:"reason" binding:"max=500"`
	RecordVersion int64     `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) InternalPauseInstance(c *gin.Context) {
	instanceID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req internalPauseInstanceReq
	if !bindInternalJSON(c, &req) {
		return
	}
	if err := h.instances.PauseByService(c.Request.Context(), req.TenantID, instanceID, req.Reason, req.RecordVersion); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}

type internalResumeInstanceReq struct {
	TenantID      uuid.UUID `json:"tenant_id" binding:"required"`
	RecordVersion int64     `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) InternalResumeInstance(c *gin.Context) {
	instanceID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req internalResumeInstanceReq
	if !bindInternalJSON(c, &req) {
		return
	}
	if err := h.instances.ResumeByService(c.Request.Context(), req.TenantID, instanceID, req.RecordVersion); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}

type internalCancelInstanceReq struct {
	TenantID      uuid.UUID `json:"tenant_id" binding:"required"`
	Reason        string    `json:"reason" binding:"required,notblank,max=500"`
	RecordVersion int64     `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) InternalCancelInstance(c *gin.Context) {
	instanceID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req internalCancelInstanceReq
	if !bindInternalJSON(c, &req) {
		return
	}
	if err := h.instances.CancelByService(c.Request.Context(), req.TenantID, instanceID, req.Reason, req.RecordVersion); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}

type internalMoveBaseDateReq struct {
	TenantID      uuid.UUID `json:"tenant_id" binding:"required"`
	BaseDate      time.Time `json:"base_date" binding:"required"`
	RecordVersion int64     `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) InternalMoveBaseDate(c *gin.Context) {
	instanceID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req internalMoveBaseDateReq
	if !bindInternalJSON(c, &req) {
		return
	}
	if err := h.instances.MoveBaseDate(c.Request.Context(), req.TenantID, instanceID, req.BaseDate, req.RecordVersion); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}
