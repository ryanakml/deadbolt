package controlplane

import (
	"context"
	"errors"
	"fmt"

	"github.com/Ryanakml/Deadbolt/internal/artifacts"
	"github.com/Ryanakml/Deadbolt/internal/execution"
	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/tenant"
	"github.com/jackc/pgx/v5"
)

// SweepProjectDeletions advances one due project each pass. Wait-mode
// projects with active runs become eligible one hour before the deadline.
func SweepProjectDeletions(ctx context.Context, pool *storage.Pool, tenants *tenant.Service, engine *execution.WorkerEngine, objects *artifacts.Service, orgID string) error {
	var request tenant.ProjectDeletion
	request.OrganizationID = orgID
	var archived, cancelOutstanding bool
	// Record each selection before doing provider work. Failed or unfinished
	// projects rotate behind other eligible deletions, including after a restart.
	err := pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		err := tx.QueryRow(ctx, `
			WITH candidate AS (
				SELECT d.id FROM deletion_ledger d
				WHERE d.organization_id=$1::uuid AND d.resource_type='PROJECT'
				  AND d.project_deletion_mode IS NOT NULL AND d.purge_status='PENDING'
				  AND (
					d.archived_at IS NULL OR d.project_deletion_mode='CANCEL'
					OR d.purge_due_at <= statement_timestamp()+INTERVAL '1 hour'
					OR NOT EXISTS (
						SELECT 1 FROM runs r JOIN environments e
						  ON e.organization_id=r.organization_id AND e.id=r.environment_id
						WHERE e.organization_id=d.organization_id AND e.project_id=d.resource_id
						  AND r.status NOT IN ('SUCCEEDED', 'FAILED', 'CANCELLED')
					)
				  )
				ORDER BY d.last_attempted_at NULLS FIRST, d.purge_due_at, d.id
				LIMIT 1 FOR UPDATE OF d SKIP LOCKED
			)
			UPDATE deletion_ledger d SET last_attempted_at=statement_timestamp()
			FROM candidate c WHERE d.id=c.id
			RETURNING d.resource_id::text, d.project_deletion_mode, d.purge_status, d.created_at, d.purge_due_at,
			          d.archived_at IS NOT NULL,
			          d.project_deletion_mode='CANCEL' OR d.purge_due_at <= statement_timestamp()+INTERVAL '1 hour'
		`, orgID).Scan(&request.ProjectID, &request.RunDisposition, &request.Status,
			&request.RequestedAt, &request.PurgeDueAt, &archived, &cancelOutstanding)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})

	if err != nil || request.ProjectID == "" {
		return err
	}
	if !archived {
		if err := tenants.ArchiveProjectDeletion(ctx, request); err != nil {
			return err
		}
	}
	if cancelOutstanding {
		if err := tenants.BeginProjectCancellation(ctx, orgID, request.ProjectID); err != nil {
			return err
		}
		if err := cancelProjectRuns(ctx, pool, engine, orgID, request.ProjectID); err != nil {
			return err
		}
	}
	frozen, err := tenants.FreezeProjectWorkers(ctx, orgID, request.ProjectID, false)
	if err != nil || !frozen {
		return err
	}
	objectsPurged, err := objects.PurgeProjectObjects(ctx, orgID, request.ProjectID)
	if err != nil || !objectsPurged {
		return err
	}
	_, err = tenants.PurgeProjectRecords(ctx, orgID, request.ProjectID)
	return err
}

func cancelProjectRuns(ctx context.Context, pool *storage.Pool, engine *execution.WorkerEngine, orgID, projectID string) error {
	type run struct {
		id       string
		revision int64
	}
	var runs []run
	err := pool.WithTenantReadOnlyRepeatableReadTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT r.id::text, r.revision FROM runs r JOIN environments e
			  ON e.organization_id=r.organization_id AND e.id=r.environment_id
			WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
			  AND r.status IN ('QUEUED', 'RUNNING', 'WAITING', 'PAUSING', 'PAUSED')
			ORDER BY r.id LIMIT 10
		`, orgID, projectID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var r run
			if err := rows.Scan(&r.id, &r.revision); err != nil {
				return err
			}
			runs = append(runs, r)
		}
		return rows.Err()
	})
	if err != nil {
		return err
	}
	for _, r := range runs {
		_, err := engine.CancelRun(ctx, orgID, r.id, execution.CancelRunRequest{ExpectedRevision: r.revision}, &tenant.AuditContext{
			CorrelationID: projectID, Reason: "project_deletion",
		})
		if err != nil && !errors.Is(err, execution.ErrRevisionConflict) && !errors.Is(err, execution.ErrRunTerminal) && !errors.Is(err, execution.ErrRunNotFound) {
			return fmt.Errorf("cancel project run: %w", err)
		}
	}
	return nil
}
