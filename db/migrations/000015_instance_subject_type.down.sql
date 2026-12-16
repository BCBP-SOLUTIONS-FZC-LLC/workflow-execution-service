ALTER TABLE workflow_instance
    DROP COLUMN IF EXISTS subject_type;

DROP TYPE IF EXISTS workflow_subject_type;
