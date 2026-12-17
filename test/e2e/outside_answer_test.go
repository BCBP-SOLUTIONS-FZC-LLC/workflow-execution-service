//go:build e2e

package e2e_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/eventbus"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/postgres"
	temporaladapter "github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/temporal"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/test/fixtures"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-models/v2/pkg/dsl"
)

// outsidePlan is Prepare, then a receive task only an outside party's answer
// completes, then Award.
func outsidePlan(assigneeUserID uuid.UUID) *dsl.CompiledCollaboration {
	human := func(nodeID string) dsl.StageDef {
		return dsl.StageDef{Type: "approve", NodeID: nodeID, Role: "reviewer", DefaultAssignees: []string{assigneeUserID.String()}}
	}
	return &dsl.CompiledCollaboration{
		SchemaVersion: dsl.CurrentSchemaVersion,
		MainPlan:      "main",
		Plans: []*dsl.CompiledPlan{{
			Name:      "main",
			TaskQueue: "wf-e2e-test-queue",
			Departments: []dsl.DepartmentDef{{
				ID: "Ops", Label: "Ops", IAMDepartmentID: uuid.New().String(),
				Stages: []dsl.StageDef{
					human("Prepare"),
					{Type: "receive_task", NodeID: "Receive_Bid", Extras: map[string]string{"message": "bid-received"}},
					human("Award"),
				},
			}},
			Execution: dsl.ExecutionPlan{Steps: []dsl.ExecutionStep{{Sequential: []string{"Ops"}}}},
		}},
	}
}

type outsideFixture struct {
	srv                         *httptest.Server
	assignments                 port.TaskAssignmentRepository
	tenantID, userID, versionID uuid.UUID
}

func (f outsideFixture) client(t *testing.T, roles string) *apiClient {
	return &apiClient{t: t, http: f.srv.Client(), baseURL: f.srv.URL, tenantID: f.tenantID, userID: f.userID, tenantRoles: roles}
}

func newOutsideFixture(t *testing.T, plan func(assigneeUserID uuid.UUID) *dsl.CompiledCollaboration) outsideFixture {
	t.Helper()
	pool := fixtures.NewTestPool(t)
	sdk := fixtures.NewTestTemporalServer(t)

	tenantID, userID, versionID := uuid.New(), uuid.New(), uuid.New()
	definitions := &fakeDefinitionClient{
		versionID: versionID,
		workflow: &port.CompiledWorkflow{
			WorkflowID: uuid.New(), VersionID: versionID, Status: "PUBLISHED", IsValid: true,
			CompiledPlanJSON: string(mustMarshal(t, plan(userID))),
		},
	}
	validator, err := eventbus.NewSchemaValidator()
	if err != nil {
		t.Fatalf("new schema validator: %v", err)
	}
	deps := &temporaladapter.Deps{
		Instances: postgres.NewInstanceRepo(pool), Tasks: postgres.NewTaskRepo(pool), Assignments: postgres.NewTaskAssignmentRepo(pool),
		Outbox: postgres.NewOutboxRepo(pool), Transactor: postgres.NewTransactor(pool), Validator: validator, Definitions: definitions,
	}
	startWorker(t, sdk, deps, "wf-e2e-test-queue")
	srv := httptest.NewServer(buildRouter(t, pool, sdk, definitions).Handler())
	t.Cleanup(srv.Close)
	return outsideFixture{srv: srv, assignments: deps.Assignments, tenantID: tenantID, userID: userID, versionID: versionID}
}

func startInstance(t *testing.T, c *apiClient, versionID uuid.UUID, subjectType *string) uuid.UUID {
	t.Helper()
	var started struct {
		ID uuid.UUID `json:"id"`
	}
	resp := c.do(http.MethodPost, "/api/v1/instances", map[string]any{
		"subject_id": "e2e-subject-" + uuid.NewString(), "business_key": "e2e-outside-" + uuid.NewString(),
		"workflow_version_id": versionID, "subject_type": subjectType,
	}, &started)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /instances status = %d, want 201", resp.StatusCode)
	}
	return started.ID
}

// answerOnceWaiting sends the answer until the instance has reached the wait.
func answerOnceWaiting(t *testing.T, c *apiClient, path string, answer map[string]any) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		got := c.do(http.MethodPost, path, answer, nil).StatusCode
		if got == http.StatusAccepted {
			return
		}
		if got != http.StatusConflict || time.Now().After(deadline) {
			t.Fatalf("answer to the outside wait: status = %d, want 202 once it waits", got)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestE2E_OutsideAnswer runs a plan with an outside wait through a real
// Temporal server, Postgres and the HTTP API: the answer is refused while the
// instance has not reached the wait, then accepted once it waits, and the
// instance goes on to its next task and completes.
func TestE2E_OutsideAnswer(t *testing.T) {
	f := newOutsideFixture(t, outsidePlan)
	admin, assignee := f.client(t, "tenant_admin"), f.client(t, "")
	instanceID := startInstance(t, admin, f.versionID, nil)
	answerPath := "/api/v1/instances/" + instanceID.String() + "/nodes/Ops%2FReceive_Bid/complete"
	answer := map[string]any{"variables": map[string]any{"bid": "42"}}

	prepare := pollInstance(t, admin, instanceID, func(d instanceDetail) bool { return taskAt(d, "Ops/Prepare", "READY") != nil })
	if got := admin.do(http.MethodPost, answerPath, answer, nil).StatusCode; got != http.StatusConflict {
		t.Fatalf("an answer before the instance waits: status = %d, want 409 NOT_WAITING", got)
	}
	completeTask(t, assignee, *taskAt(prepare, "Ops/Prepare", "READY"))

	answerOnceWaiting(t, admin, answerPath, answer)

	award := pollInstance(t, admin, instanceID, func(d instanceDetail) bool { return taskAt(d, "Ops/Award", "READY") != nil })
	completeTask(t, assignee, *taskAt(award, "Ops/Award", "READY"))
	pollInstance(t, admin, instanceID, func(d instanceDetail) bool { return d.Status == "COMPLETED" })
}

func taskAt(d instanceDetail, nodeKey, status string) *taskSummary {
	for i := range d.Tasks {
		if d.Tasks[i].NodeKey == nodeKey && d.Tasks[i].Status == status {
			return &d.Tasks[i]
		}
	}
	return nil
}

func completeTask(t *testing.T, c *apiClient, task taskSummary) {
	t.Helper()
	resp := c.do(http.MethodPost, "/api/v1/tasks/"+task.ID.String()+"/complete", map[string]any{
		"result_json": map[string]any{}, "record_version": task.RecordVersion,
	}, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /tasks/:id/complete status = %d, want 202", resp.StatusCode)
	}
}

// tenderPlan is a receive step whose answer decides between Decide and Close.
func tenderPlan(assigneeUserID uuid.UUID) *dsl.CompiledCollaboration {
	dept := func(id string, stages ...dsl.StageDef) dsl.DepartmentDef {
		return dsl.DepartmentDef{ID: id, Label: id, IAMDepartmentID: uuid.New().String(), Stages: stages}
	}
	human := dsl.StageDef{Type: "approve", NodeID: "Task", Role: "reviewer", DefaultAssignees: []string{assigneeUserID.String()}}
	return &dsl.CompiledCollaboration{
		SchemaVersion: dsl.CurrentSchemaVersion,
		MainPlan:      "main",
		Plans: []*dsl.CompiledPlan{{
			Name: "main", TaskQueue: "wf-e2e-test-queue",
			Departments: []dsl.DepartmentDef{
				dept("Ops", dsl.StageDef{Type: "receive_task", NodeID: "Receive_Bid", Extras: map[string]string{"message": "bid-received"}}),
				dept("Decide", human), dept("Close", human),
			},
			Execution: dsl.ExecutionPlan{Steps: []dsl.ExecutionStep{
				{Sequential: []string{"Ops"}},
				{Exclusive: []dsl.ExclusiveBranch{{Target: "Decide", ConditionExpression: `bid == "received"`}, {Target: "Close"}}},
			}},
		}},
	}
}

func TestE2E_TenderServiceActsOnATendersInstanceOnly(t *testing.T) {
	f := newOutsideFixture(t, tenderPlan)
	admin, system := f.client(t, "tenant_admin"), f.client(t, "iam-system")
	tender := "tender"
	instanceID, other := startInstance(t, admin, f.versionID, &tender), startInstance(t, admin, f.versionID, nil)
	answer := map[string]any{"tenant_id": f.tenantID, "variables": map[string]any{"bid": "received"}}
	answerPath := func(id uuid.UUID) string {
		return "/api/v1/internal/instances/" + id.String() + "/nodes/Ops%2FReceive_Bid/complete"
	}
	if got := system.do(http.MethodPost, answerPath(other), answer, nil).StatusCode; got != http.StatusForbidden {
		t.Fatalf("an answer on another instance: status = %d, want 403", got)
	}

	answerOnceWaiting(t, system, answerPath(instanceID), answer)

	detail := pollInstance(t, admin, instanceID, func(d instanceDetail) bool { return len(d.Tasks) > 0 })
	task := taskAt(detail, "Decide/Task", "READY")
	if task == nil {
		t.Fatalf("tasks = %+v, want Decide/Task: the gateway reads the answer", detail.Tasks)
	}
	decider := uuid.New()
	resp := system.do(http.MethodPost, "/api/v1/internal/tasks/"+task.ID.String()+"/complete", map[string]any{
		"tenant_id": f.tenantID, "completed_by_user_id": decider, "record_version": task.RecordVersion,
		"result_json": map[string]any{"decision": "approve"},
	}, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("the decision: status = %d, want 202", resp.StatusCode)
	}
	pollInstance(t, admin, instanceID, func(d instanceDetail) bool { return d.Status == "COMPLETED" })

	for _, userID := range []uuid.UUID{f.userID, decider} {
		rows, err := f.assignments.ListByTaskAndUser(t.Context(), f.tenantID, task.ID, userID)
		if err != nil {
			t.Fatalf("list assignments: %v", err)
		}
		if len(rows) != 1 || rows[0].IsActive || (rows[0].CompletedAt != nil) != (userID == decider) {
			t.Errorf("assignments of %s = %+v, want one closed, completed only by the decider %s", userID, rows, decider)
		}
	}
}
