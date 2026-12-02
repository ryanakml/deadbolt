-- +goose Up
ALTER TABLE runs
    ADD COLUMN terminal_at timestamptz,
    ADD COLUMN payload_expired_at timestamptz;

CREATE INDEX idx_runs_unpurged_terminal
    ON runs (organization_id, (COALESCE(terminal_at, updated_at)), id)
    WHERE status IN ('SUCCEEDED', 'FAILED', 'CANCELLED') AND payload_expired_at IS NULL;

CREATE INDEX idx_outbox_events_run_retention
    ON outbox_events (organization_id, (payload->>'runId'))
    WHERE payload ? 'runId';

-- Terminal runs can still receive history entries, so updated_at is only a
-- fallback for runs that reached terminal state before this migration.
-- +goose StatementBegin
CREATE FUNCTION app.record_run_terminal_time()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
BEGIN
    IF OLD.status NOT IN ('SUCCEEDED', 'FAILED', 'CANCELLED')
       AND NEW.status IN ('SUCCEEDED', 'FAILED', 'CANCELLED') THEN
        NEW.terminal_at := clock_timestamp();
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER record_run_terminal_time
    BEFORE UPDATE OF status ON runs
    FOR EACH ROW EXECUTE FUNCTION app.record_run_terminal_time();

CREATE INDEX idx_runs_terminal_retention
    ON runs (organization_id, (COALESCE(terminal_at, updated_at)), id)
    WHERE status IN ('SUCCEEDED', 'FAILED', 'CANCELLED');

CREATE INDEX idx_create_run_replay_identity
    ON idempotency_records (organization_id, response_identity)
    WHERE operation_type = 'CREATE_RUN';

CREATE INDEX idx_audit_events_retention ON audit_events (organization_id, created_at, id);

-- Keep audit rows immutable during their retention window. Only the narrowly
-- scoped maintenance function below can delete expired rows at runtime.
DROP TRIGGER trg_audit_events_immutable ON audit_events;

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION app.prevent_audit_events_mutation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF current_user = pg_get_userbyid((SELECT relowner FROM pg_class WHERE oid = TG_RELID)) THEN
            IF TG_LEVEL = 'STATEMENT' THEN
                RETURN NULL;
            END IF;
            IF OLD.created_at < statement_timestamp() - INTERVAL '90 days' THEN
                RETURN OLD;
            END IF;
        END IF;
    END IF;
    RAISE EXCEPTION 'audit_events is immutable during its retention window';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER trg_audit_events_immutable
    BEFORE UPDATE OR DELETE ON audit_events
    FOR EACH STATEMENT EXECUTE FUNCTION app.prevent_audit_events_mutation();

CREATE TRIGGER trg_audit_events_retention_window
    BEFORE DELETE ON audit_events
    FOR EACH ROW EXECUTE FUNCTION app.prevent_audit_events_mutation();

-- +goose StatementBegin
CREATE FUNCTION app.prune_expired_audit_events(p_limit integer)
RETURNS bigint
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    WITH victims AS (
        SELECT id FROM public.audit_events
        WHERE organization_id = app.current_organization_id()
          AND created_at < statement_timestamp() - INTERVAL '90 days'
        ORDER BY created_at, id
        LIMIT least(greatest(p_limit, 1), 1000)
        FOR UPDATE SKIP LOCKED
    ),
    removed AS (
        DELETE FROM public.audit_events a USING victims v WHERE a.id = v.id RETURNING 1
    )
    SELECT count(*) FROM removed;
$$;
-- +goose StatementEnd

REVOKE ALL ON FUNCTION app.prune_expired_audit_events(integer), app.record_run_terminal_time() FROM PUBLIC;

-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'deadbolt_runtime') THEN
        GRANT EXECUTE ON FUNCTION app.prune_expired_audit_events(integer) TO deadbolt_runtime;
    END IF;
END;
$$;
-- +goose StatementEnd

-- +goose Down
DROP FUNCTION app.prune_expired_audit_events(integer);
DROP TRIGGER trg_audit_events_retention_window ON audit_events;
DROP TRIGGER trg_audit_events_immutable ON audit_events;
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION app.prevent_audit_events_mutation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'audit_events is an immutable append-only table; UPDATE and DELETE are prohibited';
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER trg_audit_events_immutable
    BEFORE UPDATE OR DELETE ON audit_events
    FOR EACH STATEMENT EXECUTE FUNCTION app.prevent_audit_events_mutation();
DROP INDEX idx_audit_events_retention;
DROP INDEX idx_create_run_replay_identity;
DROP INDEX idx_runs_terminal_retention;
DROP TRIGGER record_run_terminal_time ON runs;
DROP FUNCTION app.record_run_terminal_time();
DROP INDEX idx_outbox_events_run_retention;
DROP INDEX idx_runs_unpurged_terminal;
ALTER TABLE runs DROP COLUMN payload_expired_at, DROP COLUMN terminal_at;
