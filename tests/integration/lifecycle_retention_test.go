package integration_test

import (
	"context"
	"testing"

	"github.com/Ryanakml/Deadbolt/internal/execution"
	"github.com/Ryanakml/Deadbolt/internal/storage"
)

func TestLifecycleRetentionExpiresOnlyEligibleTenantRecords(t *testing.T) {
	tc, server, orgID, envID, _ := setupRunLifecycleTest(t)
	defer tc.cleanup()
	defer server.Close()

	other, otherServer, otherOrgID, otherEnvID, _ := setupRunLifecycleTest(t)
	defer other.cleanup()
	defer otherServer.Close()

	ctx := context.Background()
	deploymentID := seedRetryDeployment(t, tc, orgID, envID, "lifecycle-retention", safeManifest(1, 1000, 1000))
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.Exec(ctx, `
			WITH seeded AS (
				INSERT INTO runs (organization_id, environment_id, deployment_id, workflow_name, status, updated_at, created_at, terminal_at)
				VALUES
					($1::uuid, $2::uuid, $3::uuid, 'active', 'WAITING', now() - interval '100 days', now() - interval '100 days', NULL),
					($1::uuid, $2::uuid, $3::uuid, 'recent', 'SUCCEEDED', now() - interval '29 days', now() - interval '100 days', now() - interval '29 days'),
					($1::uuid, $2::uuid, $3::uuid, 'expired', 'FAILED', now(), now() - interval '100 days', now() - interval '31 days'),
					($1::uuid, $2::uuid, $3::uuid, 'legacy', 'FAILED', now() - interval '31 days', now() - interval '100 days', NULL)
				RETURNING id, workflow_name
			), history AS (
				INSERT INTO run_events (organization_id, run_id, sequence, event_type, payload)
				SELECT $1::uuid, id, 1, 'RUN_CREATED', '{"fixture": true}'::jsonb FROM seeded
			)
			INSERT INTO idempotency_records (organization_id, environment_id, key_hash, request_hash, response_identity)
			SELECT $1::uuid, $2::uuid, workflow_name, 'seeded', id FROM seeded
		`, orgID, envID, deploymentID)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	for _, scope := range []struct{ org, env string }{{orgID, envID}, {otherOrgID, otherEnvID}} {
		if err := tc.pool.WithTenantTx(ctx, scope.org, func(ctx context.Context, tx storage.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO usage_records
				(organization_id, environment_id, source_event_id, meter_type, quantity, recorded_at)
				VALUES ($1::uuid, $2::uuid, gen_random_uuid(), 'RETENTION_FIXTURE', 1, now() - interval '91 days'),
				       ($1::uuid, $2::uuid, gen_random_uuid(), 'RETENTION_FIXTURE', 1, now() - interval '89 days')`, scope.org, scope.env); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO audit_events (organization_id, action, target_type, target_id, created_at)
				VALUES ($1::uuid, 'retention.fixture', 'environment', $2::uuid, now() - interval '91 days'),
				       ($1::uuid, 'retention.fixture', 'environment', $2::uuid, now() - interval '89 days')`, scope.org, scope.env)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}

	service := execution.NewService(tc.pool, nil)
	for range 2 {
		if err := service.PruneExpiredLifecycleRecords(ctx, orgID); err != nil {
			t.Fatal(err)
		}
	}

	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		var keys []string
		err := tx.QueryRow(ctx, `SELECT array_agg(key_hash ORDER BY key_hash)
			FROM idempotency_records WHERE environment_id=$1::uuid`, envID).Scan(&keys)
		if err == nil && (len(keys) != 2 || keys[0] != "active" || keys[1] != "recent") {
			t.Errorf("active and recent keys must remain, got %v", keys)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		rows, err := tx.Query(ctx, `SELECT r.workflow_name, r.payload_expired_at IS NOT NULL, count(e.id)
			FROM runs r LEFT JOIN run_events e ON e.organization_id=r.organization_id AND e.run_id=r.id
			WHERE r.environment_id=$1::uuid GROUP BY r.id`, envID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var workflow string
			var expired bool
			var events int
			if err := rows.Scan(&workflow, &expired, &events); err != nil {
				return err
			}
			wantExpired := workflow == "expired" || workflow == "legacy"
			if expired != wantExpired || (events == 0) != wantExpired {
				t.Errorf("%s: got expired=%t events=%d, want expired=%t", workflow, expired, events, wantExpired)
			}
		}
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}

	for _, scope := range []struct {
		org  string
		want int
	}{{orgID, 1}, {otherOrgID, 2}} {
		if err := tc.pool.WithTenantTx(ctx, scope.org, func(ctx context.Context, tx storage.Tx) error {
			var usage, audit int
			err := tx.QueryRow(ctx, `SELECT
				(SELECT count(*) FROM usage_records WHERE meter_type='RETENTION_FIXTURE'),
				(SELECT count(*) FROM audit_events WHERE action='retention.fixture')`).Scan(&usage, &audit)
			if err == nil && (usage != scope.want || audit != scope.want) {
				t.Errorf("tenant %s after cleanup: got %d usage and %d audit records, want %d of each", scope.org, usage, audit, scope.want)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
}
