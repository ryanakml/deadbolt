package recovery

import (
	"context"
	"fmt"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/artifacts"
	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/tenant"
)

type projectDeletionJournal interface {
	ListProjectDeletions(context.Context) ([]artifacts.ProjectDeletionIdentity, error)
}

func (m *Manager) SetProjectDeletionJournal(journal projectDeletionJournal) {
	m.deletionJournal = journal
}

func (m *Manager) reapplyProjectDeletions(ctx context.Context, drill bool) error {
	if m.deletionJournal == nil || m.artifacts == nil {
		return ErrDeletionReplayRequired
	}
	entries, err := m.deletionJournal.ListProjectDeletions(ctx)
	if err != nil {
		return fmt.Errorf("read restore deletion journal: %w", err)
	}
	tenants := tenant.NewService(m.pool)
	for _, entry := range entries {
		orgID, projectID := entry.OrganizationID, entry.ProjectID
		exists, err := tenants.ReapplyProjectDeletion(ctx, orgID, projectID)
		if err != nil {
			return fmt.Errorf("apply restored project tombstone: %w", err)
		}
		if !exists {
			continue
		}
		frozen, err := tenants.FreezeProjectWorkers(ctx, orgID, projectID, true)
		if err != nil {
			return err
		}
		if !frozen {
			return fmt.Errorf("restored project could not be frozen for purge")
		}
		if drill {
			// The isolated restored database may reference live objects.
			// Exercise the SQL purge without changing the shared bucket.
			err := m.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
				_, err := tx.Exec(ctx, `UPDATE artifacts a SET status='DELETED' FROM environments e
					WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
					  AND a.organization_id=e.organization_id AND a.environment_id=e.id`, orgID, projectID)
				return err
			})
			if err != nil {
				return err
			}
		} else {
			for {
				done, err := m.artifacts.PurgeProjectObjects(ctx, orgID, projectID)
				if err != nil {
					return err
				}
				if done {
					break
				}
				timer := time.NewTimer(time.Second)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
		}
		for {
			done, err := tenants.PurgeProjectRecords(ctx, orgID, projectID)
			if err != nil {
				return err
			}
			if done {
				break
			}
		}
	}
	return nil
}
