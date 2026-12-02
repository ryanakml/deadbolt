package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	ProjectDeletionCancel = "CANCEL"
	ProjectDeletionWait   = "WAIT"
)

var (
	ErrDeletionJournal     = errors.New("DELETION_JOURNAL_UNAVAILABLE: Unable to archive the deletion request")
	ErrProjectDeleting     = errors.New("PROJECT_DELETING: The project's deletion is in progress")
	ErrProjectDeletionMode = errors.New("INVALID_DELETION_MODE: Choose CANCEL or WAIT for active runs")
)

type ProjectDeletion struct {
	OrganizationID string    `json:"organizationId"`
	ProjectID      string    `json:"projectId"`
	RunDisposition string    `json:"runDisposition"`
	Status         string    `json:"status"`
	RequestedAt    time.Time `json:"requestedAt"`
	PurgeDueAt     time.Time `json:"purgeDueAt"`
}

type ProjectDeletionJournal interface {
	ArchiveProjectDeletion(context.Context, string, string) error
}

func (s *Service) SetProjectDeletionJournal(journal ProjectDeletionJournal) {
	s.deletionJournal = journal
}

// RequestProjectDeletion acknowledges a request only after its tombstone
// survives a PostgreSQL point-in-time restore.
func (s *Service) RequestProjectDeletion(ctx context.Context, orgID, projectID, mode string, audit *AuditContext) (*ProjectDeletion, error) {
	if s.deletionJournal == nil {
		return nil, ErrDeletionJournal
	}
	request, err := s.queueProjectDeletion(ctx, orgID, projectID, mode, audit)
	if err != nil {
		return nil, err
	}
	if err := s.ArchiveProjectDeletion(ctx, *request); err != nil {
		return nil, err
	}
	return request, nil
}

func (s *Service) ArchiveProjectDeletion(ctx context.Context, request ProjectDeletion) error {
	if s.deletionJournal == nil {
		return ErrDeletionJournal
	}
	if err := s.deletionJournal.ArchiveProjectDeletion(ctx, request.OrganizationID, request.ProjectID); err != nil {
		return fmt.Errorf("%w: %v", ErrDeletionJournal, err)
	}
	return s.pool.WithTenantTx(ctx, request.OrganizationID, func(ctx context.Context, tx storage.Tx) error {
		if _, err := tx.Exec(ctx, `
			UPDATE deletion_ledger SET archived_at=COALESCE(archived_at, statement_timestamp())
			WHERE organization_id=$1::uuid AND resource_type='PROJECT' AND resource_id=$2::uuid
			  AND project_deletion_mode IS NOT NULL
		`, request.OrganizationID, request.ProjectID); err != nil {
			return err
		}
		if command, ok := commandFromContext(ctx); ok {
			outcome, err := json.Marshal(request)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `
				UPDATE tenant_commands SET status='COMPLETED', resource_id=$3, response_code=$4,
				    outcome=$5::jsonb, completed_at=statement_timestamp()
				WHERE command_scope=$1 AND idempotency_key=$2 AND status='PROCESSING'
			`, command.Scope, command.Key, request.ProjectID, http.StatusAccepted, outcome)
			return err
		}
		return nil
	})
}

// queueProjectDeletion closes admission atomically with the deletion ledger
// entry. The request can be retried against the same project and disposition.
func (s *Service) queueProjectDeletion(ctx context.Context, orgID, projectID, mode string, audit *AuditContext) (*ProjectDeletion, error) {
	if audit == nil || audit.ActorID == nil {
		return nil, ErrAuditRequired
	}
	if audit.ActorType != IdentityTypeHuman {
		return nil, ErrForbidden
	}
	if mode != ProjectDeletionCancel && mode != ProjectDeletionWait {
		return nil, ErrProjectDeletionMode
	}
	var id pgtype.UUID
	if err := id.Scan(projectID); err != nil || !id.Valid {
		return nil, ErrNotFound
	}

	result := &ProjectDeletion{OrganizationID: orgID, ProjectID: id.String(), RunDisposition: mode}
	err := s.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		if command, ok := commandFromContext(ctx); ok {
			if err := reserveProjectDeletionCommand(ctx, tx, orgID, command); err != nil {
				return err
			}
		}
		var organization string
		err := tx.QueryRow(ctx, `SELECT id::text FROM organizations WHERE id=$1::uuid FOR SHARE`, orgID).Scan(&organization)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrForbidden
		}
		if err != nil {
			return err
		}
		var activeOwner string
		err = tx.QueryRow(ctx, `
			SELECT role FROM organization_members
			WHERE organization_id=$1::uuid AND user_id=$2::uuid AND status='ACTIVE' AND role='Owner'
			FOR SHARE
		`, orgID, audit.ActorID).Scan(&activeOwner)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrForbidden
		}
		if err != nil {
			return fmt.Errorf("authorize project deletion: %w", err)
		}

		var lockedID string
		err = tx.QueryRow(ctx, `
			SELECT id::text FROM projects WHERE organization_id=$1::uuid AND id=$2 FOR UPDATE
		`, orgID, id).Scan(&lockedID)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("lock project deletion scope: %w", err)
		}

		var existingDisposition string
		err = tx.QueryRow(ctx, `
			SELECT project_deletion_mode, purge_status, created_at, purge_due_at
			FROM deletion_ledger
			WHERE organization_id=$1::uuid AND resource_type='PROJECT' AND resource_id=$2
			  AND project_deletion_mode IS NOT NULL
		`, orgID, id).Scan(&existingDisposition, &result.Status, &result.RequestedAt, &result.PurgeDueAt)
		if err == nil {
			if existingDisposition != mode {
				return ErrProjectDeleting
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("lookup project deletion: %w", err)
		}
		if lockedID == "" {
			return ErrNotFound
		}

		if err := closeProjectAdmission(ctx, tx, orgID, projectID, mode); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO deletion_ledger (organization_id, resource_type, resource_id, requested_by, purge_due_at, project_deletion_mode)
			VALUES ($1::uuid, 'PROJECT', $2, $3::uuid, statement_timestamp()+INTERVAL '7 days', $4)
			RETURNING purge_status, created_at, purge_due_at
		`, orgID, id, audit.ActorID, mode).Scan(&result.Status, &result.RequestedAt, &result.PurgeDueAt); err != nil {
			return fmt.Errorf("record project deletion: %w", err)
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO audit_events (organization_id, actor_id, action, target_type, target_id, reason, correlation_id, metadata)
			VALUES ($1::uuid, $2::uuid, 'project.deletion_requested', 'PROJECT', $3, $4, $5,
			        jsonb_build_object('runDisposition', $6::text))
		`, orgID, audit.ActorID, id, audit.Reason, audit.CorrelationID, mode)
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func closeProjectAdmission(ctx context.Context, tx storage.Tx, orgID, projectID, mode string) error {
	// Serialize against environment creation and admission before touching
	// keys and schedules that in-flight admissions may be using.
	if _, err := tx.Exec(ctx, `
		UPDATE projects SET deletion_requested_at=COALESCE(deletion_requested_at, statement_timestamp())
		WHERE organization_id=$1::uuid AND id=$2::uuid
	`, orgID, projectID); err != nil {
		return fmt.Errorf("mark project for deletion: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		WITH locked AS (
			SELECT ea.environment_id FROM environment_admissions ea
			JOIN environments e ON e.organization_id=ea.organization_id AND e.id=ea.environment_id
			WHERE ea.organization_id=$1::uuid AND e.project_id=$2::uuid
			ORDER BY ea.environment_id FOR UPDATE OF ea
		)
		UPDATE environment_admissions ea SET project_deletion_mode=$3
		FROM locked l WHERE ea.environment_id=l.environment_id AND ea.organization_id=$1::uuid
	`, orgID, projectID, mode); err != nil {
		return fmt.Errorf("close project admission: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE api_keys k SET revoked_at=statement_timestamp()
		FROM environments e WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
		  AND k.organization_id=e.organization_id AND k.environment_id=e.id AND k.revoked_at IS NULL
	`, orgID, projectID); err != nil {
		return fmt.Errorf("revoke project keys: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE schedules s SET paused=true, next_due_at=NULL, revision=s.revision+1, updated_at=statement_timestamp()
		FROM environments e WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
		  AND s.organization_id=e.organization_id AND s.environment_id=e.id AND NOT s.paused
	`, orgID, projectID); err != nil {
		return fmt.Errorf("pause project schedules: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE webhook_endpoints w SET active=false, revision=w.revision+1, updated_at=statement_timestamp()
		FROM environments e WHERE e.organization_id=$1::uuid AND e.project_id=$2::uuid
		  AND w.organization_id=e.organization_id AND w.environment_id=e.id AND w.active
	`, orgID, projectID); err != nil {
		return fmt.Errorf("disable project webhooks: %w", err)
	}

	return nil
}

// CheckEnvironmentAdmission serializes admission of new project resources with
// the deletion request. The caller must check before locking dependent rows.
func CheckEnvironmentAdmission(ctx context.Context, tx storage.Tx, orgID, environmentID string) error {
	var mode *string
	err := tx.QueryRow(ctx, `
		SELECT project_deletion_mode FROM environment_admissions
		WHERE organization_id=$1::uuid AND environment_id=$2::uuid FOR SHARE
	`, orgID, environmentID).Scan(&mode)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("check project admission: %w", err)
	}
	if mode != nil {
		return ErrProjectDeleting
	}
	return nil
}

// Reserve the command before freezing a project. An incomplete external
// archive remains PROCESSING so generic replay cannot acknowledge it early.
func reserveProjectDeletionCommand(ctx context.Context, tx storage.Tx, orgID string, command Command) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO tenant_commands (command_scope, organization_id, idempotency_key, request_fingerprint, operation, status, response_code, outcome)
		VALUES ($1, $2::uuid, $3, $4, $5, 'PROCESSING', $6, '{}'::jsonb)
		ON CONFLICT (command_scope, idempotency_key) DO NOTHING
	`, command.Scope, orgID, command.Key, command.Fingerprint, command.Operation, http.StatusAccepted); err != nil {
		return err
	}
	var fingerprint, operation string
	if err := tx.QueryRow(ctx, `
		SELECT request_fingerprint, operation FROM tenant_commands
		WHERE command_scope=$1 AND idempotency_key=$2 FOR UPDATE
	`, command.Scope, command.Key).Scan(&fingerprint, &operation); err != nil {
		return err
	}
	if fingerprint != command.Fingerprint || operation != command.Operation {
		return ErrIdempotencyConflict
	}
	return nil
}

func (h *HTTPHandler) HandleRequestProjectDeletion(w http.ResponseWriter, r *http.Request) {
	caller, _ := CallerFromContext(r.Context())
	if caller.Type != IdentityTypeHuman || caller.Role != RoleOwner {
		writeJSONError(w, r, http.StatusForbidden, "FORBIDDEN", "Only an active organization Owner may request project deletion.")
		return
	}
	var body struct {
		RunDisposition string `json:"runDisposition"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSONError(w, r, http.StatusBadRequest, "INVALID_REQUEST", "Choose CANCEL or WAIT for active runs.")
		return
	}
	request, err := h.service.RequestProjectDeletion(r.Context(), caller.OrganizationID, r.PathValue("projectId"), body.RunDisposition, &AuditContext{
		ActorID: &caller.UserID, ActorType: caller.Type, Role: caller.Role, CorrelationID: RequestIDFromContext(r.Context()),
	})
	switch {
	case errors.Is(err, ErrProjectDeletionMode):
		writeJSONError(w, r, http.StatusBadRequest, "INVALID_DELETION_MODE", err.Error())
	case errors.Is(err, ErrNotFound):
		writeJSONError(w, r, http.StatusNotFound, "NOT_FOUND", "Project not found.")
	case errors.Is(err, ErrForbidden):
		writeJSONError(w, r, http.StatusForbidden, "FORBIDDEN", "Only an active organization Owner may request project deletion.")
	case errors.Is(err, ErrProjectDeleting):
		writeJSONError(w, r, http.StatusConflict, "PROJECT_DELETING", err.Error())
	case errors.Is(err, ErrIdempotencyConflict):
		writeJSONError(w, r, http.StatusConflict, "IDEMPOTENCY_CONFLICT", err.Error())
	case errors.Is(err, ErrDeletionJournal):
		writeJSONError(w, r, http.StatusServiceUnavailable, "DELETION_JOURNAL_UNAVAILABLE", "The deletion request could not be archived. Retry with the same idempotency key.")
	case err != nil:
		writeInternalError(w, r, err)
	default:
		writeJSON(w, http.StatusAccepted, request)
	}
}
