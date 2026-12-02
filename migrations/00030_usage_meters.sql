-- +goose Up
CREATE INDEX idx_usage_records_environment ON usage_records (organization_id, environment_id, recorded_at);
CREATE INDEX idx_usage_records_retention ON usage_records (organization_id, recorded_at, id);

-- Each meter shares a transaction with its source. The source row ID and
-- existing unique constraint make retries independent of outbox delivery.
-- +goose StatementBegin
CREATE FUNCTION app.meter_run_acceptance()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
BEGIN
    INSERT INTO public.usage_records (organization_id, environment_id, source_event_id, meter_type, quantity, recorded_at)
    VALUES (NEW.organization_id, NEW.environment_id, NEW.id, 'RUN_ACCEPTED', 1, NEW.created_at)
    ON CONFLICT (source_event_id, meter_type) DO NOTHING;
    RETURN NULL;
END;
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION app.meter_task_attempt()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
DECLARE
    attempt_environment uuid;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD.completed_at IS NOT NULL OR NEW.completed_at IS NULL OR NEW.started_at IS NULL THEN
            RETURN NULL;
        END IF;
    END IF;

    SELECT environment_id INTO STRICT attempt_environment FROM public.run_steps
    WHERE organization_id = NEW.organization_id AND id = NEW.step_id;

    IF TG_OP = 'INSERT' THEN
        INSERT INTO public.usage_records (organization_id, environment_id, source_event_id, meter_type, quantity, recorded_at)
        VALUES (NEW.organization_id, attempt_environment, NEW.id, 'TASK_ATTEMPT', 1, NEW.created_at)
        ON CONFLICT (source_event_id, meter_type) DO NOTHING;
    END IF;

    IF NEW.started_at IS NOT NULL AND NEW.completed_at IS NOT NULL THEN
        INSERT INTO public.usage_records (organization_id, environment_id, source_event_id, meter_type, quantity, recorded_at)
        VALUES (
            NEW.organization_id, attempt_environment, NEW.id, 'TASK_EXECUTION_MS',
            greatest(0, floor(extract(epoch FROM (least(NEW.completed_at, NEW.deadline_at) - NEW.started_at)) * 1000))::bigint,
            NEW.completed_at
        )
        ON CONFLICT (source_event_id, meter_type) DO NOTHING;
    END IF;

    RETURN NULL;
END;
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION app.meter_artifact_storage()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
BEGIN
    INSERT INTO public.usage_records (organization_id, environment_id, source_event_id, meter_type, quantity)
    VALUES (NEW.organization_id, NEW.environment_id, NEW.id, 'ARTIFACT_BYTES_FINALIZED', NEW.size_bytes)
    ON CONFLICT (source_event_id, meter_type) DO NOTHING;
    RETURN NULL;
END;
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION app.meter_task_log_volume()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
BEGIN
    INSERT INTO public.usage_records (organization_id, environment_id, source_event_id, meter_type, quantity, recorded_at)
    SELECT organization_id, environment_id, id, 'TASK_LOG_BYTES', octet_length(message), created_at
    FROM inserted_logs
    ON CONFLICT (source_event_id, meter_type) DO NOTHING;
    RETURN NULL;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER meter_run_acceptance
    AFTER INSERT ON runs
    FOR EACH ROW EXECUTE FUNCTION app.meter_run_acceptance();

CREATE TRIGGER meter_task_attempt
    AFTER INSERT OR UPDATE OF completed_at ON task_attempts
    FOR EACH ROW EXECUTE FUNCTION app.meter_task_attempt();

CREATE TRIGGER meter_artifact_storage
    AFTER UPDATE OF status ON artifacts
    FOR EACH ROW WHEN (NEW.status = 'READY' AND OLD.status <> 'READY')
    EXECUTE FUNCTION app.meter_artifact_storage();

CREATE TRIGGER meter_task_log_volume
    AFTER INSERT ON task_logs
    REFERENCING NEW TABLE AS inserted_logs
    FOR EACH STATEMENT EXECUTE FUNCTION app.meter_task_log_volume();

REVOKE ALL ON FUNCTION app.meter_run_acceptance(), app.meter_task_attempt(),
    app.meter_artifact_storage(), app.meter_task_log_volume() FROM PUBLIC;

-- +goose Down
DROP TRIGGER meter_task_log_volume ON task_logs;
DROP TRIGGER meter_artifact_storage ON artifacts;
DROP TRIGGER meter_task_attempt ON task_attempts;
DROP TRIGGER meter_run_acceptance ON runs;
DROP FUNCTION app.meter_run_acceptance(), app.meter_task_attempt(),
    app.meter_artifact_storage(), app.meter_task_log_volume();
DROP INDEX idx_usage_records_retention;
DROP INDEX idx_usage_records_environment;
