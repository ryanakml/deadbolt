package execution

import (
	"context"
	"fmt"

	"github.com/Ryanakml/Deadbolt/internal/storage"
)

// PruneExpiredLifecycleRecords clears an expired run and prunes bounded batches
// of replay identities, usage meters and audit records.
func (s *Service) PruneExpiredLifecycleRecords(ctx context.Context, orgID string) error {
	return s.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		// Mark and scrub atomically. Preserve the summary and its event cursor
		// so clients can distinguish an expired run from an unknown run.
		if _, err := tx.Exec(ctx, `
			WITH victim AS (
				SELECT id FROM runs
				WHERE organization_id = $1::uuid AND status IN ('SUCCEEDED', 'FAILED', 'CANCELLED')
				  AND payload_expired_at IS NULL
				  AND COALESCE(terminal_at, updated_at) <= statement_timestamp() - INTERVAL '30 days'
				ORDER BY COALESCE(terminal_at, updated_at), id
				LIMIT 1 FOR UPDATE SKIP LOCKED
			), expired AS (
				UPDATE runs r SET input = '{}'::jsonb, output = NULL, payload_expired_at = statement_timestamp(),
				    terminal_at = COALESCE(r.terminal_at, r.updated_at)
				FROM victim v WHERE r.organization_id = $1::uuid AND r.id = v.id
				RETURNING r.id
			), scrub_steps AS (
				UPDATE run_steps s SET output = NULL
				FROM expired e WHERE s.organization_id = $1::uuid AND s.run_id = e.id
				RETURNING s.id
			), scrub_attempts AS (
				UPDATE task_attempts a SET error = NULL
				FROM scrub_steps s WHERE a.organization_id = $1::uuid AND a.step_id = s.id
			), scrub_approvals AS (
				UPDATE approvals a SET payload = '{}'::jsonb, decision_reason = NULL, decision_comment = NULL
				FROM scrub_steps s WHERE a.organization_id = $1::uuid AND a.step_id = s.id
			), scrub_reconciliations AS (
				UPDATE reconciliation_cases c SET evidence = '{}'::jsonb
				FROM scrub_steps s WHERE c.organization_id = $1::uuid AND c.step_id = s.id
			), erase_notifications AS (
				DELETE FROM outbox_events o USING expired e
				WHERE o.organization_id = $1::uuid AND o.payload ? 'runId' AND o.payload->>'runId' = e.id::text
			), erase_deliveries AS (
				DELETE FROM webhook_deliveries w USING expired e
				WHERE w.organization_id = $1::uuid AND w.run_id = e.id
			)
			DELETE FROM run_events h USING expired e WHERE h.organization_id = $1::uuid AND h.run_id = e.id
		`, orgID); err != nil {
			return fmt.Errorf("prune expired run payload and history: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			WITH victims AS (
				SELECT i.id
				FROM runs r JOIN idempotency_records i
				  ON i.organization_id = r.organization_id AND i.environment_id = r.environment_id
				 AND i.response_identity = r.id AND i.operation_type = 'CREATE_RUN'
				WHERE r.organization_id = $1::uuid AND r.status IN ('SUCCEEDED', 'FAILED', 'CANCELLED')
				  AND COALESCE(r.terminal_at, r.updated_at) <= statement_timestamp() - INTERVAL '30 days'
				ORDER BY COALESCE(r.terminal_at, r.updated_at), r.id, i.id
				LIMIT 1000
				FOR UPDATE OF i SKIP LOCKED
			)
			DELETE FROM idempotency_records i USING victims v WHERE i.id = v.id
		`, orgID); err != nil {
			return fmt.Errorf("prune expired run replay identities: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			WITH victims AS (
				SELECT id FROM usage_records
				WHERE organization_id = $1::uuid AND recorded_at < statement_timestamp() - INTERVAL '90 days'
				ORDER BY recorded_at, id
				LIMIT 1000
				FOR UPDATE SKIP LOCKED
			)
			DELETE FROM usage_records u USING victims v WHERE u.id = v.id
		`, orgID); err != nil {
			return fmt.Errorf("prune expired usage records: %w", err)
		}
		if _, err := tx.Exec(ctx, `SELECT app.prune_expired_audit_events(1000)`); err != nil {
			return fmt.Errorf("prune expired audit records: %w", err)
		}
		return nil
	})
}
