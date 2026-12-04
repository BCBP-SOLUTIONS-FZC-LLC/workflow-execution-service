package service_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/service"
)

type serviceCallerAction struct {
	name       string
	status     domain.InstanceStatus
	signal     string
	reason     string
	act        func(s *service.InstanceService, tenantID, id uuid.UUID, version int64) error
	wrongState domain.InstanceStatus
}

func serviceCallerActions() []serviceCallerAction {
	ctx := context.Background()
	return []serviceCallerAction{
		{
			name: "pause", status: domain.InstanceStatusRunning, signal: port.SignalInstancePause, reason: "tender on hold", wrongState: domain.InstanceStatusPaused,
			act: func(s *service.InstanceService, tenantID, id uuid.UUID, v int64) error {
				return s.PauseByService(ctx, tenantID, id, "tender on hold", v)
			},
		},
		{
			name: "resume", status: domain.InstanceStatusPaused, signal: port.SignalInstanceResume, wrongState: domain.InstanceStatusRunning,
			act: func(s *service.InstanceService, tenantID, id uuid.UUID, v int64) error {
				return s.ResumeByService(ctx, tenantID, id, v)
			},
		},
		{
			name: "cancel", status: domain.InstanceStatusRunning, signal: port.SignalInstanceCancel, reason: "tender withdrawn",
			act: func(s *service.InstanceService, tenantID, id uuid.UUID, v int64) error {
				return s.CancelByService(ctx, tenantID, id, "tender withdrawn", v)
			},
		},
	}
}

var movedBaseDate = time.Date(2027, 1, 15, 9, 0, 0, 0, time.UTC)

func baseDateMoveAction() serviceCallerAction {
	return serviceCallerAction{
		name: "base-date move", status: domain.InstanceStatusRunning, signal: port.SignalInstanceBaseDate, wrongState: domain.InstanceStatusDegraded,
		act: func(s *service.InstanceService, tenantID, id uuid.UUID, v int64) error {
			return s.MoveBaseDate(context.Background(), tenantID, id, movedBaseDate, v)
		},
	}
}

func TestInstanceService_MoveBaseDate_SignalsTheBaseDateToTheMicrosecond(t *testing.T) {
	rig := w13aNewLifecycleRig(t, compiledPlanJSON(t, assignedStage("review")))
	inst := rig.seed(domain.InstanceStatusRunning, 7)

	require.NoError(t, rig.svc.MoveBaseDate(context.Background(), rig.tenantID, inst.ID, movedBaseDate.Add(123456789*time.Nanosecond), 7))

	require.Len(t, rig.temporal.signals, 1)
	raw, err := json.Marshal(rig.temporal.signals[0].Payload)
	require.NoError(t, err)
	var got struct{ BaseDate time.Time }
	require.NoError(t, json.Unmarshal(raw, &got))
	want := movedBaseDate.Add(123456 * time.Microsecond)
	assert.True(t, got.BaseDate.Equal(want), "base date %s, want %s", got.BaseDate, want)
}

func everyServiceCallerAction() []serviceCallerAction {
	return append(serviceCallerActions(), baseDateMoveAction())
}

func TestInstanceService_MoveBaseDate_SignalsTheNewBaseDate(t *testing.T) {
	for _, status := range []domain.InstanceStatus{domain.InstanceStatusRunning, domain.InstanceStatusPaused} {
		t.Run(string(status), func(t *testing.T) {
			rig := w13aNewLifecycleRig(t, compiledPlanJSON(t, assignedStage("review")))
			inst := rig.seed(status, 7)

			require.NoError(t, rig.svc.MoveBaseDate(context.Background(), rig.tenantID, inst.ID, movedBaseDate, 7))

			require.Len(t, rig.temporal.signals, 1)
			sig := rig.temporal.signals[0]
			assert.Equal(t, port.SignalInstanceBaseDate, sig.SignalName)
			assert.Equal(t, inst.TemporalWorkflowID, sig.TemporalWorkflowID)
			raw, err := json.Marshal(sig.Payload)
			require.NoError(t, err)
			var got struct {
				BaseDate      time.Time
				RecordVersion int64
			}
			require.NoError(t, json.Unmarshal(raw, &got))
			assert.True(t, got.BaseDate.Equal(movedBaseDate), "base date %s", got.BaseDate)
			assert.Equal(t, int64(7), got.RecordVersion)
		})
	}
}

func TestInstanceService_ServiceCallerActions_SignalTheServiceInitiatorWithNoActor(t *testing.T) {
	for _, tc := range serviceCallerActions() {
		t.Run(tc.name, func(t *testing.T) {
			rig := w13aNewLifecycleRig(t, compiledPlanJSON(t, assignedStage("review")))
			inst := rig.seed(tc.status, 7)

			require.NoError(t, tc.act(rig.svc, rig.tenantID, inst.ID, 7))

			require.Len(t, rig.temporal.signals, 1)
			sig := rig.temporal.signals[0]
			assert.Equal(t, tc.signal, sig.SignalName)
			assert.Equal(t, inst.TemporalWorkflowID, sig.TemporalWorkflowID)
			raw, err := json.Marshal(sig.Payload)
			require.NoError(t, err)
			var got w16aAdminWire
			require.NoError(t, json.Unmarshal(raw, &got))
			assert.Equal(t, w16aAdminWire{Reason: tc.reason, Initiator: domain.InitiatorService, RecordVersion: 7}, got)
		})
	}
}

func TestInstanceService_ServiceCallerActions_AreRefusedLikeThePersonActions(t *testing.T) {
	for _, tc := range everyServiceCallerAction() {
		t.Run(tc.name+": an instance of another tenant is not found", func(t *testing.T) {
			rig := w13aNewLifecycleRig(t, compiledPlanJSON(t, assignedStage("review")))
			inst := rig.seed(tc.status, 7)

			err := tc.act(rig.svc, uuid.New(), inst.ID, 7)

			require.ErrorIs(t, err, port.ErrInstanceNotFound)
			assert.Empty(t, rig.temporal.signals)
		})
		t.Run(tc.name+": a stale record version is a conflict", func(t *testing.T) {
			rig := w13aNewLifecycleRig(t, compiledPlanJSON(t, assignedStage("review")))
			inst := rig.seed(tc.status, 7)

			require.ErrorIs(t, tc.act(rig.svc, rig.tenantID, inst.ID, 6), port.ErrRecordVersionConflict)
			assert.Empty(t, rig.temporal.signals)
		})
		t.Run(tc.name+": an ended instance is already terminal", func(t *testing.T) {
			rig := w13aNewLifecycleRig(t, compiledPlanJSON(t, assignedStage("review")))
			inst := rig.seed(domain.InstanceStatusTerminated, 7)

			require.ErrorIs(t, tc.act(rig.svc, rig.tenantID, inst.ID, 7), port.ErrInstanceAlreadyTerminal)
			assert.Empty(t, rig.temporal.signals)
		})
		if tc.wrongState == "" {
			continue
		}
		t.Run(tc.name+": an instance in another state is refused", func(t *testing.T) {
			rig := w13aNewLifecycleRig(t, compiledPlanJSON(t, assignedStage("review")))
			inst := rig.seed(tc.wrongState, 7)

			require.ErrorIs(t, tc.act(rig.svc, rig.tenantID, inst.ID, 7), port.ErrInvalidInstanceState)
			assert.Empty(t, rig.temporal.signals)
		})
	}
}

func TestInstanceService_ServiceCallerActions_AnEndedWorkflowEndsTheRowWithTheServiceInitiator(t *testing.T) {
	for _, tc := range everyServiceCallerAction() {
		t.Run(tc.name, func(t *testing.T) {
			svc, instances, _, _, outbox, temporal, _, _ := newInstanceServiceHarness()
			tenantID, instanceID := uuid.New(), uuid.New()
			instances.byID[instanceID] = &domain.Instance{
				ID: instanceID, TenantID: tenantID, Status: tc.status, RecordVersion: 7,
				TemporalWorkflowID: "wf-" + instanceID.String(),
			}
			temporal.signalFunc = func(context.Context, string, uuid.UUID, string, any) error {
				return fmt.Errorf("signal workflow: %w", port.ErrWorkflowNotFound)
			}

			require.NoError(t, tc.act(svc, tenantID, instanceID, 7))

			assert.Equal(t, domain.InstanceStatusTerminated, instances.byID[instanceID].Status)
			require.Len(t, outbox.enqueued, 1)
			assert.Equal(t, domain.EventWorkflowInstanceTerminated, outbox.enqueued[0].Type)
			var payload map[string]any
			require.NoError(t, json.Unmarshal(outbox.enqueued[0].Payload, &payload))
			assert.Equal(t, domain.TerminatedInitiatorService, payload["initiator"])
			assert.NotContains(t, payload, "actor_user_id")
		})
	}
}
