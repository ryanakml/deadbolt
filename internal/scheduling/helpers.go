package scheduling

// Small helpers shared by the schedule service and the occurrence engine.

import (
	"context"
	"errors"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/tenant"
	"github.com/jackc/pgx/v5"
)

// acquireAdmissionLock takes the environment row before the schedule, as
// required by §17. Project deletion uses the same row before pausing schedules.
func acquireAdmissionLock(ctx context.Context, tx storage.Tx, envID string) error {
	var deletionMode *string
	if err := tx.QueryRow(ctx, `SELECT project_deletion_mode
		FROM environment_admissions WHERE environment_id=$1::uuid FOR UPDATE`, envID).Scan(&deletionMode); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrScheduleNotFound
		}
		return err
	}
	if deletionMode != nil {
		return tenant.ErrProjectDeleting
	}
	return nil
}

// emptyToNil normalizes an optional pointer so an empty string is stored as
// SQL NULL rather than as an empty UUID, which the composite foreign key
// would reject.
func emptyToNil(v *string) *string {
	if v == nil {
		return nil
	}
	if *v == "" {
		return nil
	}
	return v
}

// nullableTime renders an optional timestamp for audit metadata.
func nullableTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}
