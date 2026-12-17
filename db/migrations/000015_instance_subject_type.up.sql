-- What kind of business entity an instance runs for, when the calling domain
-- names one (LLD §4.2). A Tender's instance admits a Tender Admin on the admin
-- routes. Nullable: an instance started without a type belongs to no such domain.
CREATE TYPE workflow_subject_type AS ENUM ('tender');

ALTER TABLE workflow_instance
    ADD COLUMN subject_type workflow_subject_type;
