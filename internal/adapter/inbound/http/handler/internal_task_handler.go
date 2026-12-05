package handler

import (
	"github.com/gin-gonic/gin"
)

func (h *Handler) InternalListTasks(c *gin.Context) {
	tenantID, ok := internalIDQuery(c, "tenant_id")
	if !ok {
		return
	}
	h.writeTaskList(c, tenantID, systemCallerScope)
}
