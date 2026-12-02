-- +goose Up
-- Keep the MVP bucket intact for rolling binary rollback. The V1 runtime uses
-- a separate bucket so its larger burst never violates the MVP constraint.
ALTER TABLE environment_admissions
    ADD COLUMN create_rate_v1_tokens double precision NOT NULL DEFAULT 40
        CHECK (create_rate_v1_tokens >= 0 AND create_rate_v1_tokens <= 40),
    ADD COLUMN create_rate_v1_updated_at timestamptz NOT NULL DEFAULT clock_timestamp();

-- +goose Down
ALTER TABLE environment_admissions
    DROP COLUMN create_rate_v1_updated_at,
    DROP COLUMN create_rate_v1_tokens;
