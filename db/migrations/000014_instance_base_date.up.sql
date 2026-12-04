-- The date a calling domain measures its workflow's due dates from (LLD §4.2,
-- §3.4): a task's due or follow-up date written as a duration is relative to
-- it. Nullable: an instance started without one has no relative due dates
-- until a base-date move sets it.
ALTER TABLE workflow_instance
    ADD COLUMN base_date TIMESTAMPTZ;
