-- +goose Up
ALTER TABLE worker_sessions ADD COLUMN last_poll_at timestamptz,
    ADD COLUMN advertised_slots integer NOT NULL DEFAULT 0 CHECK (advertised_slots >= 0);

CREATE INDEX idx_runs_environment_page ON runs (environment_id, created_at DESC, id DESC);

-- +goose StatementBegin
CREATE FUNCTION app.get_execution_metrics()
RETURNS TABLE (
    oldest_idle_ready_seconds double precision,
    oldest_workerless_ready_seconds double precision,
    oldest_hold_seconds double precision,
    oldest_expired_lease_seconds double precision
)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
    WITH ready_by_bundle AS (
        SELECT rs.organization_id, rs.environment_id, d.bundle_digest, min(rs.eligible_at) AS ready_since
        FROM run_steps rs
        JOIN runs r ON r.id = rs.run_id AND r.organization_id = rs.organization_id
        JOIN deployments d ON d.id = r.deployment_id AND d.organization_id = r.organization_id
        WHERE rs.kind = 'task' AND rs.state = 'READY' AND rs.eligible_at <= statement_timestamp()
          AND (r.status IN ('QUEUED', 'RUNNING') OR (r.status = 'WAITING' AND r.reason_code IN ('QUOTA_WAIT', 'NO_COMPATIBLE_WORKERS')))
          AND NOT r.pause_requested AND (r.deadline_at IS NULL OR r.deadline_at > statement_timestamp())
          AND NOT EXISTS (
              SELECT 1 FROM run_steps held
              JOIN reconciliation_cases rc ON rc.step_id = held.id AND rc.organization_id = held.organization_id
              WHERE held.run_id = r.id AND held.organization_id = r.organization_id AND rc.status = 'OPEN'
          )
        GROUP BY rs.organization_id, rs.environment_id, d.bundle_digest
    ), workers_by_bundle AS (
        SELECT ws.organization_id, ws.environment_id, wd.bundle_digest,
            bool_or(ws.last_poll_at >= statement_timestamp() - interval '45 seconds'
                AND ws.advertised_slots > (
                    SELECT count(*) FROM task_attempts a
                    WHERE a.session_id = ws.id AND a.organization_id = ws.organization_id
                      AND a.status IN ('CLAIMED', 'RUNNING') AND a.created_at >= ws.last_poll_at
                )) AS idle
        FROM worker_sessions ws
        JOIN workers w ON w.id = ws.worker_id AND w.organization_id = ws.organization_id
        JOIN worker_deployments wd ON wd.session_id = ws.id AND wd.organization_id = ws.organization_id
        WHERE w.status = 'ACTIVE' AND ws.revoked_at IS NULL AND ws.expires_at > statement_timestamp()
          AND w.last_seen_at >= statement_timestamp() - interval '45 seconds'
        GROUP BY ws.organization_id, ws.environment_id, wd.bundle_digest
    )
    SELECT
        coalesce(extract(epoch FROM statement_timestamp() - min(r.ready_since) FILTER (WHERE w.idle)), 0)::double precision,
        coalesce(extract(epoch FROM statement_timestamp() - min(r.ready_since) FILTER (WHERE w.bundle_digest IS NULL)), 0)::double precision,
        coalesce((SELECT extract(epoch FROM statement_timestamp() - min(created_at)) FROM reconciliation_cases WHERE status = 'OPEN'), 0)::double precision,
        coalesce((SELECT extract(epoch FROM statement_timestamp() - min(expires_at)) FROM task_leases WHERE expires_at < statement_timestamp()), 0)::double precision
    FROM ready_by_bundle r
    LEFT JOIN workers_by_bundle w USING (organization_id, environment_id, bundle_digest)
$$;
-- +goose StatementEnd

REVOKE ALL ON FUNCTION app.get_execution_metrics() FROM PUBLIC;
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'deadbolt_runtime') THEN
        GRANT EXECUTE ON FUNCTION app.get_execution_metrics() TO deadbolt_runtime;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'deadbolt_system') THEN
        GRANT EXECUTE ON FUNCTION app.get_execution_metrics() TO deadbolt_system;
    END IF;
END $$;
-- +goose StatementEnd

-- +goose Down
-- Local migration tests may reset their isolated databases.
DROP FUNCTION app.get_execution_metrics();
DROP INDEX idx_runs_environment_page;
ALTER TABLE worker_sessions DROP COLUMN advertised_slots, DROP COLUMN last_poll_at;
