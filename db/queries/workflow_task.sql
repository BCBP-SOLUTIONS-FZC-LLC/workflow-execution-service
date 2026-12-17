-- name: GetWorkflowTask :one
SELECT * FROM workflow_task WHERE id = $1;

-- name: ListWorkflowTasksByInstance :many
SELECT * FROM workflow_task
WHERE workflow_instance_id = $1
  AND (
    sqlc.narg('cursor_created_at')::timestamptz IS NULL
    OR (created_at, id) < (sqlc.narg('cursor_created_at')::timestamptz, sqlc.narg('cursor_id')::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT $2;

-- name: ListWorkflowTasksByTenant :many
-- Every filter is optional (NULL = unfiltered). enforce_scope=false is the
-- admin/unscoped path; when true, a row is visible only if its department is
-- in scope_department_ids or the caller has an active assignment on it.
-- scope_tender_instances also admits every task of a Tender's instance.
-- include_vacated narrows the assignee filter to open tasks and also matches a
-- vacated assignment of the assignee while the task has no active assignment,
-- so a read before and after a membership vacate gives the same rows.
SELECT t.* FROM workflow_task t
WHERE t.tenant_id = $1
  AND (sqlc.narg('status')::workflow_task_status IS NULL OR t.status = sqlc.narg('status')::workflow_task_status)
  AND (sqlc.narg('workflow_instance_id')::uuid IS NULL OR t.workflow_instance_id = sqlc.narg('workflow_instance_id')::uuid)
  AND (sqlc.narg('department_id')::uuid IS NULL OR t.department_id = sqlc.narg('department_id')::uuid)
  AND (sqlc.narg('due_before')::timestamptz IS NULL OR t.due_at < sqlc.narg('due_before')::timestamptz)
  AND (
    sqlc.narg('assignee_user_id')::uuid IS NULL
    OR (
      (NOT sqlc.arg('include_vacated')::bool OR t.status IN ('READY', 'IN_PROGRESS'))
      AND EXISTS (
        SELECT 1 FROM workflow_task_assignment a
        WHERE a.task_id = t.id AND a.user_id = sqlc.narg('assignee_user_id')::uuid AND a.is_active
      )
    )
    OR (
      sqlc.arg('include_vacated')::bool
      AND t.status IN ('READY', 'IN_PROGRESS')
      AND EXISTS (
        SELECT 1 FROM workflow_task_assignment va
        WHERE va.task_id = t.id AND va.user_id = sqlc.narg('assignee_user_id')::uuid
          AND NOT va.is_active AND va.vacated_at IS NOT NULL
      )
      AND NOT EXISTS (
        SELECT 1 FROM workflow_task_assignment ra
        WHERE ra.task_id = t.id AND ra.is_active
      )
    )
  )
  AND (
    NOT sqlc.arg('enforce_scope')::bool
    OR t.department_id = ANY(sqlc.arg('scope_department_ids')::uuid[])
    OR (sqlc.arg('scope_tender_instances')::bool AND EXISTS (
      SELECT 1 FROM workflow_instance si
      WHERE si.id = t.workflow_instance_id AND si.subject_type = 'tender'
    ))
    OR EXISTS (
      SELECT 1 FROM workflow_task_assignment sa
      WHERE sa.task_id = t.id AND sa.user_id = sqlc.arg('scope_caller_user_id')::uuid AND sa.is_active
    )
  )
  AND (
    sqlc.narg('cursor_created_at')::timestamptz IS NULL
    OR (t.created_at, t.id) < (sqlc.narg('cursor_created_at')::timestamptz, sqlc.narg('cursor_id')::uuid)
  )
ORDER BY t.created_at DESC, t.id DESC
LIMIT $2;

-- name: GetWorkflowTaskByInstanceAndNode :one
-- Returns the current (most recently created) task at this node — a node
-- revisited via force-back/an exclusive-gateway back-edge can have more than
-- one workflow_task row over an instance's lifetime (VisitCount-derived
-- task IDs, LLD's deterministic-task-ID convention), so this is always the
-- latest, not necessarily the only, row for (instance, node_key).
SELECT * FROM workflow_task
WHERE workflow_instance_id = $1 AND node_key = $2
ORDER BY created_at DESC
LIMIT 1;

-- name: CreateWorkflowTask :one
INSERT INTO workflow_task (
    id, tenant_id, workflow_instance_id, node_key, department_id,
    status, assignee_mode, connector_type, extras_json, deferred_from_task_id,
    due_at, follow_up_at, visit_count
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13
)
RETURNING *;

-- name: UpdateWorkflowTaskStatus :one
-- completed_at is set whenever the task leaves the active (READY/IN_PROGRESS)
-- state for any terminal status — COMPLETED, DEFERRED, FAILED, or SUPERSEDED
-- all mean the task is no longer actionable, matching how the instance-level
-- completed_at covers TERMINATED/FAILED alongside COMPLETED.
UPDATE workflow_task
SET status = $2,
    completed_at = CASE WHEN $2::workflow_task_status IN ('COMPLETED', 'DEFERRED', 'FAILED', 'SUPERSEDED')
                       THEN now() ELSE completed_at END,
    updated_at = now(), record_version = record_version + 1
WHERE id = $1 AND record_version = $3
RETURNING *;

-- name: BumpWorkflowTaskRecordVersion :one
-- Optimistic-concurrency guard for TaskAssignmentRepository.Complete/SetLead:
-- the LLD frames the task, not the assignment (which carries no
-- record_version of its own), as claim/complete's contested resource.
UPDATE workflow_task
SET updated_at = now(), record_version = record_version + 1
WHERE id = $1 AND record_version = $2
RETURNING *;

-- name: CountActiveAssignmentsByTasks :many
-- One row per task that has an active assignment; backs the assignee_count of task reads.
SELECT task_id, count(*)::int AS assignee_count
FROM workflow_task_assignment
WHERE tenant_id = $1 AND task_id = ANY(sqlc.arg('task_ids')::uuid[]) AND is_active
GROUP BY task_id;

-- name: ListActiveAssignmentsByTasks :many
-- The active assignments of a page of tasks; backs the assignments of the task lists.
SELECT * FROM workflow_task_assignment
WHERE tenant_id = $1 AND task_id = ANY(sqlc.arg('task_ids')::uuid[]) AND is_active
ORDER BY task_id, is_lead DESC, id;

-- name: UpdateWorkflowTaskScheduleDates :one
-- A base-date move rewrites an open task's due and follow-up dates.
UPDATE workflow_task
SET due_at = $2, follow_up_at = $3, updated_at = now(), record_version = record_version + 1
WHERE id = $1 AND record_version = $4
RETURNING *;
