-- +goose Up
ALTER TABLE deletion_ledger ADD COLUMN last_attempted_at timestamptz;

CREATE INDEX idx_pending_project_deletion_rotation
    ON deletion_ledger (organization_id, last_attempted_at ASC NULLS FIRST, purge_due_at, id)
    WHERE resource_type = 'PROJECT' AND project_deletion_mode IS NOT NULL AND purge_status = 'PENDING';

-- +goose Down
DROP INDEX idx_pending_project_deletion_rotation;
ALTER TABLE deletion_ledger DROP COLUMN last_attempted_at;
