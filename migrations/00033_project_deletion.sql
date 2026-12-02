-- +goose Up
ALTER TABLE system_recovery_controls ADD COLUMN deletion_replay_required boolean NOT NULL DEFAULT false;

ALTER TABLE projects ADD COLUMN deletion_requested_at timestamptz;

ALTER TABLE environment_admissions
    ADD COLUMN project_deletion_mode text CHECK (project_deletion_mode IN ('CANCEL', 'WAIT'));

ALTER TABLE deletion_ledger
    ADD COLUMN project_deletion_mode text CHECK (project_deletion_mode IN ('CANCEL', 'WAIT')),
    ADD COLUMN archived_at timestamptz,
    ADD COLUMN workers_frozen_at timestamptz;

CREATE UNIQUE INDEX idx_project_deletion_identity
    ON deletion_ledger (organization_id, resource_id)
    WHERE resource_type = 'PROJECT' AND project_deletion_mode IS NOT NULL;

CREATE INDEX idx_pending_project_deletions
    ON deletion_ledger (organization_id, purge_due_at, id)
    WHERE resource_type = 'PROJECT' AND project_deletion_mode IS NOT NULL AND purge_status = 'PENDING';

-- +goose Down
DROP INDEX idx_pending_project_deletions;
DROP INDEX idx_project_deletion_identity;
ALTER TABLE deletion_ledger DROP COLUMN workers_frozen_at, DROP COLUMN archived_at, DROP COLUMN project_deletion_mode;
ALTER TABLE environment_admissions DROP COLUMN project_deletion_mode;
ALTER TABLE projects DROP COLUMN deletion_requested_at;
ALTER TABLE system_recovery_controls DROP COLUMN deletion_replay_required;
