-- +goose Up
-- Keep a pending deletion closed if an operator has to roll back the binary.
-- In the current binary these gates are also checked before taking dependent
-- locks, so normal requests receive the scoped domain error.
-- +goose StatementBegin
CREATE FUNCTION app.guard_project_deletion_admission()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
DECLARE
    admitted_environment uuid;
    disposition text;
    deletion_requested timestamptz;
BEGIN
    IF TG_TABLE_NAME = 'environments' THEN
        SELECT deletion_requested_at INTO deletion_requested FROM public.projects
        WHERE organization_id = NEW.organization_id AND id = NEW.project_id FOR SHARE;
        IF deletion_requested IS NOT NULL THEN
            RAISE EXCEPTION 'PROJECT_DELETING';
        END IF;
        RETURN NEW;
    END IF;

    IF TG_TABLE_NAME = 'task_attempts' THEN
        SELECT environment_id INTO admitted_environment FROM public.run_steps
        WHERE organization_id = NEW.organization_id AND id = NEW.step_id;
    ELSE
        admitted_environment := NEW.environment_id;
    END IF;

    SELECT project_deletion_mode INTO disposition
    FROM public.environment_admissions
    WHERE organization_id = NEW.organization_id AND environment_id = admitted_environment
    FOR SHARE;

    IF disposition IS NULL THEN
        RETURN NEW;
    END IF;
    IF disposition = 'WAIT' AND TG_TABLE_NAME IN ('worker_sessions', 'task_attempts') THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'PROJECT_DELETING';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER guard_project_deletion_admission BEFORE INSERT ON environments
    FOR EACH ROW EXECUTE FUNCTION app.guard_project_deletion_admission();
CREATE TRIGGER guard_project_deletion_admission BEFORE INSERT ON runs
    FOR EACH ROW EXECUTE FUNCTION app.guard_project_deletion_admission();
CREATE TRIGGER guard_project_deletion_admission BEFORE INSERT ON api_keys
    FOR EACH ROW EXECUTE FUNCTION app.guard_project_deletion_admission();
CREATE TRIGGER guard_project_deletion_admission BEFORE INSERT ON workers
    FOR EACH ROW EXECUTE FUNCTION app.guard_project_deletion_admission();
CREATE TRIGGER guard_project_deletion_admission BEFORE INSERT ON worker_sessions
    FOR EACH ROW EXECUTE FUNCTION app.guard_project_deletion_admission();
CREATE TRIGGER guard_project_deletion_admission BEFORE INSERT ON worker_enrollments
    FOR EACH ROW EXECUTE FUNCTION app.guard_project_deletion_admission();
CREATE TRIGGER guard_project_deletion_admission BEFORE INSERT ON task_attempts
    FOR EACH ROW EXECUTE FUNCTION app.guard_project_deletion_admission();
CREATE TRIGGER guard_project_deletion_admission BEFORE INSERT OR UPDATE OF paused ON schedules
    FOR EACH ROW WHEN (NOT NEW.paused) EXECUTE FUNCTION app.guard_project_deletion_admission();

REVOKE ALL ON FUNCTION app.guard_project_deletion_admission() FROM PUBLIC;

-- +goose Down
DROP TRIGGER guard_project_deletion_admission ON schedules;
DROP TRIGGER guard_project_deletion_admission ON task_attempts;
DROP TRIGGER guard_project_deletion_admission ON worker_enrollments;
DROP TRIGGER guard_project_deletion_admission ON worker_sessions;
DROP TRIGGER guard_project_deletion_admission ON workers;
DROP TRIGGER guard_project_deletion_admission ON api_keys;
DROP TRIGGER guard_project_deletion_admission ON runs;
DROP TRIGGER guard_project_deletion_admission ON environments;
DROP FUNCTION app.guard_project_deletion_admission();
