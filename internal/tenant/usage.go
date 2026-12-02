package tenant

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/Ryanakml/Deadbolt/internal/limits"
	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// EnvironmentUsage exposes only aggregate meters and published limits.
type EnvironmentUsage struct {
	LimitVersion         string           `json:"limitVersion"`
	Limits               map[string]int64 `json:"limits"`
	RetentionDays        map[string]int   `json:"retentionDays"`
	Meters               map[string]int64 `json:"meters"`
	ReservedStorageBytes int64            `json:"reservedStorageBytes"`
}

func (s *Service) GetEnvironmentUsage(ctx context.Context, orgID, environmentID string) (*EnvironmentUsage, error) {
	var id pgtype.UUID
	if err := id.Scan(environmentID); err != nil || !id.Valid {
		return nil, ErrNotFound
	}

	report := &EnvironmentUsage{
		LimitVersion: limits.Version,
		Limits: map[string]int64{
			"workflowNodes":        limits.WorkflowNodes,
			"concurrentAttempts":   limits.ConcurrentAttempts,
			"nonterminalRuns":      limits.NonterminalRuns,
			"createRunsPerSecond":  limits.CreateRunsPerSecond,
			"createRunBurst":       limits.CreateRunBurst,
			"workerSessions":       limits.WorkerSessions,
			"inlinePayloadBytes":   limits.InlinePayloadBytes,
			"artifactObjectBytes":  limits.ArtifactObjectBytes,
			"artifactStorageBytes": limits.EnvironmentArtifactStorageBytes,
			"attemptLogBytes":      limits.AttemptLogBytes,
			"logLineBytes":         limits.LogLineBytes,
			"defaultTaskAttempts":  limits.DefaultTaskAttempts,
			"taskAttempts":         limits.TaskAttempts,
			"activeSchedules":      limits.ActiveSchedules,
			"runEvents":            limits.RunEvents,
		},
		RetentionDays: map[string]int{
			"terminalRun": 30, "taskLogs": 7, "audit": 90, "usage": 90,
		},
		Meters: map[string]int64{
			"RUN_ACCEPTED": 0, "TASK_ATTEMPT": 0, "TASK_EXECUTION_MS": 0,
			"ARTIFACT_BYTES_FINALIZED": 0, "TASK_LOG_BYTES": 0,
		},
	}
	err := s.pool.WithTenantReadOnlyRepeatableReadTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		var configuredConcurrency int64
		err := tx.QueryRow(ctx, `
			SELECT ea.max_concurrency, (
				SELECT COALESCE(sum(a.size_bytes), 0) FROM artifacts a
				WHERE a.organization_id=ea.organization_id AND a.environment_id=ea.environment_id
				  AND a.status IN ('PENDING_UPLOAD', 'READY')
			)
			FROM environment_admissions ea
			WHERE ea.organization_id=$1::uuid AND ea.environment_id=$2
		`, orgID, id).Scan(&configuredConcurrency, &report.ReservedStorageBytes)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("query usage scope: %w", err)
		}
		report.Limits["concurrentAttempts"] = min(configuredConcurrency, limits.ConcurrentAttempts)

		rows, err := tx.Query(ctx, `
			SELECT meter_type, sum(quantity) FROM usage_records
			WHERE organization_id=$1::uuid AND environment_id=$2
			  AND recorded_at >= statement_timestamp() - INTERVAL '90 days'
			GROUP BY meter_type
		`, orgID, id)
		if err != nil {
			return fmt.Errorf("query usage meters: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var meter string
			var quantity int64
			if err := rows.Scan(&meter, &quantity); err != nil {
				return err
			}
			if _, published := report.Meters[meter]; published {
				report.Meters[meter] = quantity
			}
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return report, nil
}

func (h *HTTPHandler) HandleGetEnvironmentUsage(w http.ResponseWriter, r *http.Request) {
	caller, _ := CallerFromContext(r.Context())
	report, err := h.service.GetEnvironmentUsage(r.Context(), caller.OrganizationID, r.PathValue("envId"))
	if errors.Is(err, ErrNotFound) {
		writeJSONError(w, r, http.StatusNotFound, "NOT_FOUND", "Environment not found")
		return
	}
	if err != nil {
		writeInternalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}
