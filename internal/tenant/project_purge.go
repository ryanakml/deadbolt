package tenant

import (
	"context"
	"errors"
	"fmt"

	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/jackc/pgx/v5"
)

// ReapplyProjectDeletion prepares a restored project for purge using an
// independently archived tombstone. It also handles a backup predating the
// deletion command entirely.
func (s *Service) ReapplyProjectDeletion(ctx context.Context, orgID, projectID string) (bool, error) {
	var exists bool
	err := s.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		var locked string
		err := tx.QueryRow(ctx, `SELECT id::text FROM projects WHERE organization_id=$1::uuid AND id=$2::uuid FOR UPDATE`, orgID, projectID).Scan(&locked)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		exists = true
		if err := closeProjectAdmission(ctx, tx, orgID, projectID, ProjectDeletionCancel); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO deletion_ledger
				(organization_id, resource_type, resource_id, project_deletion_mode, purge_due_at, archived_at)
			VALUES ($1::uuid, 'PROJECT', $2::uuid, 'CANCEL', statement_timestamp(), statement_timestamp())
			ON CONFLICT (organization_id, resource_id)
				WHERE resource_type='PROJECT' AND project_deletion_mode IS NOT NULL
			DO UPDATE SET purge_status='PENDING', archived_at=EXCLUDED.archived_at
		`, orgID, projectID)
		return err
	})
	return exists, err
}

// BeginProjectCancellation stops new claims before the cancellation batch.
func (s *Service) BeginProjectCancellation(ctx context.Context, orgID, projectID string) error {
	return s.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		var locked string
		err := tx.QueryRow(ctx, `SELECT id::text FROM projects
			WHERE organization_id=$1::uuid AND id=$2::uuid AND deletion_requested_at IS NOT NULL FOR UPDATE`, orgID, projectID).Scan(&locked)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		return closeProjectAdmission(ctx, tx, orgID, projectID, ProjectDeletionCancel)
	})
}

// FreezeProjectWorkers revokes sessions once the project has drained. Recovery
// may bypass the drain only on a restored database isolated from workers.
func (s *Service) FreezeProjectWorkers(ctx context.Context, orgID, projectID string, restoring bool) (bool, error) {
	var frozen bool
	err := s.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		var locked string
		err := tx.QueryRow(ctx, `
			SELECT id::text FROM projects
			WHERE organization_id=$1::uuid AND id=$2::uuid AND deletion_requested_at IS NOT NULL FOR UPDATE
		`, orgID, projectID).Scan(&locked)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if !restoring {
			var active bool
			if err := tx.QueryRow(ctx, `
				SELECT EXISTS (
					SELECT 1 FROM runs r JOIN environments e
					  ON e.organization_id=r.organization_id AND e.id=r.environment_id
					WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
					  AND r.status NOT IN ('SUCCEEDED', 'FAILED', 'CANCELLED')
				)
			`, orgID, projectID).Scan(&active); err != nil || active {
				return err
			}
		}
		if err := closeProjectAdmission(ctx, tx, orgID, projectID, ProjectDeletionCancel); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE workers w SET status='REVOKED' FROM environments e
			WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
			  AND w.organization_id=e.organization_id AND w.environment_id=e.id AND w.status <> 'REVOKED'
		`, orgID, projectID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE worker_sessions s SET revoked_at=statement_timestamp() FROM environments e
			WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
			  AND s.organization_id=e.organization_id AND s.environment_id=e.id AND s.revoked_at IS NULL
		`, orgID, projectID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE deletion_ledger SET workers_frozen_at=COALESCE(workers_frozen_at, statement_timestamp())
			WHERE organization_id=$1::uuid AND resource_type='PROJECT' AND resource_id=$2::uuid
			  AND project_deletion_mode IS NOT NULL AND archived_at IS NOT NULL
		`, orgID, projectID); err != nil {
			return err
		}
		frozen = true
		return nil
	})
	return frozen, err
}

// PurgeProjectRecords removes one batch after object deletion. It marks the
// ledger complete only when the project and its dependent rows are gone.
func (s *Service) PurgeProjectRecords(ctx context.Context, orgID, projectID string) (bool, error) {
	var purged bool
	err := s.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		var status string
		if err := tx.QueryRow(ctx, `
			SELECT purge_status FROM deletion_ledger
			WHERE organization_id=$1::uuid AND resource_type='PROJECT' AND resource_id=$2::uuid
			  AND project_deletion_mode IS NOT NULL AND archived_at IS NOT NULL FOR UPDATE
		`, orgID, projectID).Scan(&status); err != nil {
			return err
		}
		if status == "PURGED" {
			purged = true
			return nil
		}
		var objectsPending bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM artifacts a JOIN environments e
				  ON e.organization_id=a.organization_id AND e.id=a.environment_id
				WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid AND a.status <> 'DELETED'
			)
		`, orgID, projectID).Scan(&objectsPending); err != nil || objectsPending {
			return err
		}
		tag, err := tx.Exec(ctx, `
			WITH victims AS (
				SELECT r.id FROM runs r JOIN environments e
				  ON e.organization_id=r.organization_id AND e.id=r.environment_id
				WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
				ORDER BY r.id LIMIT 10
			), notifications AS (
				DELETE FROM outbox_events o USING victims v
				WHERE o.organization_id=$1::uuid AND o.payload ? 'runId' AND o.payload->>'runId'=v.id::text
			), timers_removed AS (
				DELETE FROM timers t USING victims v
				WHERE t.organization_id=$1::uuid AND t.run_id=v.id
			)
			DELETE FROM runs r USING victims v WHERE r.organization_id=$1::uuid AND r.id=v.id
		`, orgID, projectID)
		if err != nil || tag.RowsAffected() > 0 {
			return err
		}

		// Remove cached responses for this project's environment and credential
		// commands before their resource IDs disappear from the database.
		if _, err := tx.Exec(ctx, `
			DELETE FROM tenant_commands c
			WHERE c.organization_id=$1::uuid AND (
				(c.resource_id=$2::uuid::text AND c.operation <> 'POST /projects/' || $2::uuid::text || '/deletion')
				OR EXISTS (
					SELECT 1 FROM environments e LEFT JOIN api_keys k
					  ON k.organization_id=e.organization_id AND k.environment_id=e.id
					WHERE e.organization_id=c.organization_id AND e.project_id=$2::uuid
					  AND (c.resource_id=e.id::text OR c.resource_id=k.id::text)
				)
			)
		`, orgID, projectID); err != nil {
			return err
		}

		// These rows pin deployments with RESTRICT, so remove them explicitly
		// before the environment cascades remove deployments.
		if _, err := tx.Exec(ctx, `
			DELETE FROM schedules s USING environments e
			WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
			  AND s.organization_id=e.organization_id AND s.environment_id=e.id
		`, orgID, projectID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM workflow_channels c USING environments e
			WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
			  AND c.organization_id=e.organization_id AND c.environment_id=e.id
		`, orgID, projectID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM projects WHERE organization_id=$1::uuid AND id=$2::uuid AND deletion_requested_at IS NOT NULL
		`, orgID, projectID); err != nil {
			return err
		}
		tag, err = tx.Exec(ctx, `
			UPDATE deletion_ledger SET purge_status='PURGED', applied_at=statement_timestamp()
			WHERE organization_id=$1::uuid AND resource_type='PROJECT' AND resource_id=$2::uuid
			  AND project_deletion_mode IS NOT NULL AND NOT EXISTS (
				SELECT 1 FROM projects WHERE organization_id=$1::uuid AND id=$2::uuid
			)
		`, orgID, projectID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("project deletion did not remove the project")
		}
		purged = true
		return nil
	})
	return purged, err
}
