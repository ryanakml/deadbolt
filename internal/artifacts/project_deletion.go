package artifacts

import (
	"context"
	"errors"
	"fmt"

	"github.com/Ryanakml/Deadbolt/internal/storage"
)

// PurgeProjectObjects removes one bounded batch before database cascades can
// discard the storage keys. A false result means another pass is required.
func (s *Service) PurgeProjectObjects(ctx context.Context, orgID, projectID string) (bool, error) {
	type object struct{ id, key string }
	var objects []object
	err := s.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT a.id::text, a.storage_key FROM artifacts a
			JOIN environments e ON e.organization_id=a.organization_id AND e.id=a.environment_id
			JOIN deletion_ledger d ON d.organization_id=e.organization_id AND d.resource_id=e.project_id
			  AND d.resource_type='PROJECT' AND d.project_deletion_mode IS NOT NULL
			WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid AND a.status <> 'DELETED'
			  AND d.workers_frozen_at IS NOT NULL
			  AND GREATEST(a.created_at, d.workers_frozen_at) <= statement_timestamp() - ($3::bigint * INTERVAL '1 second')
			ORDER BY a.created_at, a.id LIMIT 50 FOR UPDATE OF a SKIP LOCKED
		`, orgID, projectID, int64(PresignPutTTL.Seconds()))
		if err != nil {
			return err
		}
		for rows.Next() {
			var item object
			if err := rows.Scan(&item.id, &item.key); err != nil {
				rows.Close()
				return err
			}
			objects = append(objects, item)
		}
		rows.Close()
		if err := rows.Err(); err != nil || len(objects) == 0 {
			return err
		}
		ids := make([]string, len(objects))
		for i, item := range objects {
			ids[i] = item.id
		}
		_, err = tx.Exec(ctx, `UPDATE artifacts SET status='DELETING'
			WHERE organization_id=$1::uuid AND id=ANY($2::uuid[])`, orgID, ids)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("select project artifacts: %w", err)
	}
	if len(objects) > 0 && s.store == nil {
		return false, ErrStoreUnavailable
	}
	for _, item := range objects {
		if err := s.store.Delete(ctx, item.key); err != nil && !errors.Is(err, ErrObjectNotFound) {
			return false, fmt.Errorf("delete project artifact: %w", err)
		}
		if err := s.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE artifacts SET status='DELETED' WHERE organization_id=$1::uuid AND id=$2::uuid AND status='DELETING'`, orgID, item.id)
			return err
		}); err != nil {
			return false, err
		}
	}
	var remaining bool
	err = s.pool.WithTenantReadOnlyRepeatableReadTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		return tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM artifacts a JOIN environments e
				  ON e.organization_id=a.organization_id AND e.id=a.environment_id
				WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid AND a.status <> 'DELETED'
			)
		`, orgID, projectID).Scan(&remaining)
	})
	return !remaining, err
}
