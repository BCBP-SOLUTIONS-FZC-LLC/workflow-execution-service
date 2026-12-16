package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// SubjectType is the kind of business entity an instance runs for, empty when the caller named none.
type SubjectType string

const SubjectTypeTender SubjectType = "tender"

type Instance struct {
	ID                 uuid.UUID
	TenantID           uuid.UUID
	WorkflowID         uuid.UUID
	WorkflowVersionID  uuid.UUID
	SubjectID          string
	SubjectType        SubjectType
	BusinessKey        string
	TemporalWorkflowID string
	TemporalRunID      string
	Status             InstanceStatus
	CurrentNodeKeys    []string
	SavedNodeKeys      []string
	ContextJSON        json.RawMessage
	OverrideMap        json.RawMessage
	TaskQueue          string
	StartedByUserID    uuid.UUID
	BaseDate           *time.Time
	StartedAt          *time.Time
	CompletedAt        *time.Time
	RecordVersion      int64
	CreatedAt          time.Time
	UpdatedAt          time.Time
}
