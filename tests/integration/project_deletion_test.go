package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/artifacts"
	"github.com/Ryanakml/Deadbolt/internal/controlplane"
	"github.com/Ryanakml/Deadbolt/internal/execution"
	"github.com/Ryanakml/Deadbolt/internal/recovery"
	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/storage/testdb"
	"github.com/Ryanakml/Deadbolt/internal/tenant"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestProjectDeletionPurgesAndReappliesAfterDatabaseRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	fixtureID, err := tenant.NewUUID()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DEADBOLT_ARTIFACTS_S3_BUCKET", "deadbolt-deletion-"+fixtureID)
	tc, server, orgID, envID, _, rawStore := setupArtifactSuite(t, "project-deletion")
	defer func() {
		server.Close()
		tc.cleanup()
	}()
	store := rawStore.(*artifacts.S3Store)

	deploymentID := seedRetryDeployment(t, tc, orgID, envID, "deletion-restore", artifactManifest())
	session, ids := claimStartedArtifactAttempt(t, tc, server, orgID, envID, "deletion-restore", deploymentID, "deletion-restore")
	payload := []byte("project data scheduled for deletion")
	status, reservation := postArtifactJSON(t, server, session.SessionToken, "/v1/artifacts", map[string]any{
		"runId": ids.runID, "attemptId": ids.attemptID, "ownershipEpoch": ids.epoch,
		"sizeBytes": len(payload), "sha256": sha256Hex(payload),
	})
	if status != http.StatusOK {
		t.Fatalf("reserve object: HTTP %d", status)
	}
	artifactID, uploadURL := reservation["id"].(string), reservation["uploadUrl"].(string)
	putObjectBytes(t, uploadURL, payload)
	status, _ = postArtifactJSON(t, server, session.SessionToken, "/v1/artifacts/"+artifactID+"/finalize", map[string]any{
		"attemptId": ids.attemptID, "ownershipEpoch": ids.epoch, "sha256": sha256Hex(payload),
	})
	if status != http.StatusOK {
		t.Fatalf("finalize object: HTTP %d", status)
	}

	var projectID, ownerID, objectKey string
	err = tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		if err := tx.QueryRow(ctx, `
			SELECT e.project_id::text, m.user_id::text, a.storage_key
			FROM environments e
			JOIN organization_members m ON m.organization_id=e.organization_id AND m.role='Owner'
			JOIN artifacts a ON a.organization_id=e.organization_id AND a.environment_id=e.id
			WHERE e.id=$1::uuid AND a.id=$2::uuid`, envID, artifactID).Scan(&projectID, &ownerID, &objectKey); err != nil {
			return err
		}
		// The original PUT has expired by the time deletion reaches the store.
		_, err := tx.Exec(ctx, `UPDATE artifacts SET created_at=statement_timestamp()-interval '10 minutes' WHERE id=$1::uuid`, artifactID)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	projectKey := bootstrapTestKey(t, tc.service, orgID, envID, []string{tenant.CapRunsRead, tenant.CapOrgRead})

	// Copy the database before the request, then resume against the original.
	// The copy contains the original run, key and object pointer but no ledger
	// entry. Only the object store is shared between the two timelines.
	server.Close()
	tc.cleanup()
	snapshotDB := "deadbolt_deletion_" + strings.ReplaceAll(fixtureID, "-", "")
	adminDB, err := sql.Open("pgx", testdb.GetAdminDatabaseURL())
	if err != nil {
		t.Fatal(err)
	}
	defer adminDB.Close()
	if _, err := adminDB.ExecContext(ctx, "CREATE DATABASE "+snapshotDB+" TEMPLATE deadbolt_integration_test"); err != nil {
		t.Fatalf("capture PostgreSQL snapshot: %v", err)
	}
	t.Cleanup(func() {
		db, err := sql.Open("pgx", testdb.GetAdminDatabaseURL())
		if err == nil {
			defer db.Close()
			if _, err := db.Exec("DROP DATABASE " + snapshotDB + " WITH (FORCE)"); err != nil {
				t.Errorf("remove isolated snapshot database: %v", err)
			}
		}
	})
	tc = setupTenantContext(t)
	server = httptest.NewServer(controlplane.BuildMux(tc.authCfg, tc.runtimePool, nil, nil))
	tc.service.SetProjectDeletionJournal(store)
	liveArtifacts := artifacts.NewService(tc.pool, store)
	engine := execution.NewWorkerEngine(tc.pool, nil)

	requestUsage, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/v1/environments/"+envID+"/usage", nil)
	if err != nil {
		t.Fatal(err)
	}
	requestUsage.Header.Set("Authorization", "Bearer "+projectKey.PlaintextKey)
	usageResponse, err := http.DefaultClient.Do(requestUsage)
	if err != nil {
		t.Fatal(err)
	}
	var usage tenant.EnvironmentUsage
	decodeErr := json.NewDecoder(usageResponse.Body).Decode(&usage)
	usageResponse.Body.Close()
	if usageResponse.StatusCode != http.StatusOK || decodeErr != nil ||
		usage.LimitVersion != "v1" || usage.Limits["workflowNodes"] != 200 ||
		usage.Meters["ARTIFACT_BYTES_FINALIZED"] != int64(len(payload)) ||
		usage.ReservedStorageBytes != int64(len(payload)) {
		t.Fatalf("unexpected usage response: HTTP %d, %+v, decode=%v", usageResponse.StatusCode, usage, decodeErr)
	}

	adminID, _ := tenant.NewUUID()
	if _, err := tc.pool.Exec(ctx, `
		INSERT INTO users (id, email) VALUES ($1::uuid, $1::text || '@test.invalid'), ($2::uuid, $2::text || '@test.invalid')
		ON CONFLICT (id) DO NOTHING`, ownerID, adminID); err != nil {
		t.Fatal(err)
	}
	if _, err := tc.service.AddMember(ctx, orgID, adminID, tenant.RoleAdmin); err != nil {
		t.Fatal(err)
	}
	submit := func(actor, disposition, idempotencyKey string, want int) []byte {
		t.Helper()
		_, token, csrf, err := tc.sessionStore.CreateSession(ctx, actor, &orgID, "127.0.0.1", "",
			tc.authCfg.SessionIdleTimeout, tc.authCfg.SessionAbsoluteTimeout)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/projects/"+projectID+"/deletion",
			strings.NewReader(`{"runDisposition":"`+disposition+`"}`))
		if err != nil {
			t.Fatal(err)
		}
		req.AddCookie(&http.Cookie{Name: tc.authCfg.SessionCookieName(), Value: token})
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-CSRF-Token", csrf)
		req.Header.Set("Idempotency-Key", idempotencyKey)
		req.Header.Set("Origin", tc.authCfg.AllowedOrigins[0])
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != want {
			t.Fatalf("request deletion: want HTTP %d, got %d (%s), err=%v", want, resp.StatusCode, body, err)
		}
		return body
	}

	submit(adminID, "WAIT", "admin-delete-project", http.StatusForbidden)
	var accepted, replay tenant.ProjectDeletion
	if err := json.Unmarshal(submit(ownerID, "WAIT", "owner-delete-project", http.StatusAccepted), &accepted); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(submit(ownerID, "WAIT", "owner-delete-project", http.StatusAccepted), &replay); err != nil {
		t.Fatal(err)
	}
	if accepted != replay {
		t.Fatalf("idempotent deletion response changed: original=%+v replay=%+v", accepted, replay)
	}

	submit(ownerID, "CANCEL", "owner-delete-project", http.StatusConflict)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/v1/environments/"+envID+"/usage", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+projectKey.PlaintextKey)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("project key still authenticated after deletion request: HTTP %d", res.StatusCode)
	}

	sweep := func() {
		t.Helper()
		if err := controlplane.SweepProjectDeletions(ctx, tc.pool, tc.service, engine, liveArtifacts, orgID); err != nil {
			t.Fatal(err)
		}
	}
	sweep()
	if _, err := store.Stat(ctx, objectKey); err != nil {
		t.Fatalf("WAIT must preserve objects while work is active: %v", err)
	}

	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO runs (organization_id, environment_id, deployment_id, workflow_name)
			VALUES ($1::uuid, $2::uuid, $3::uuid, 'legacy-admission')`, orgID, envID, deploymentID)
		return err
	}); err == nil || !strings.Contains(err.Error(), "PROJECT_DELETING") {
		t.Fatalf("deletion admission must also block a previous binary's direct insert: %v", err)
	}

	// Exercise deadline fallback through canonical cancellation and then
	// advance its finite stop grace, using database-time fixtures.
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE deletion_ledger SET purge_due_at=statement_timestamp()
			WHERE resource_type='PROJECT' AND resource_id=$1::uuid`, projectID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	sweep()
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE stop_commands SET deadline_at=statement_timestamp()-interval '1 second'`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ReconcileExpiredLeases(ctx, orgID); err != nil {
		t.Fatal(err)
	}
	sweep()
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE deletion_ledger SET workers_frozen_at=statement_timestamp()-interval '10 minutes'
			WHERE resource_type='PROJECT' AND resource_id=$1::uuid AND workers_frozen_at IS NOT NULL`, projectID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	sweep()
	sweep()
	if _, err := tc.service.GetProject(ctx, orgID, projectID); !errors.Is(err, tenant.ErrNotFound) {
		t.Fatalf("project remains after purge: %v", err)
	}
	if _, err := store.Stat(ctx, objectKey); !errors.Is(err, artifacts.ErrObjectNotFound) {
		t.Fatalf("project object remains after purge: %v", err)
	}

	restoredRaw, err := pgxpool.New(ctx, testdb.GetRoleDatabaseURL("deadbolt_migrator", snapshotDB))
	if err != nil {
		t.Fatal(err)
	}
	defer restoredRaw.Close()
	restored := storage.NewPool(restoredRaw)
	restoredTenants := tenant.NewService(restored)
	if _, err := restoredTenants.GetProject(ctx, orgID, projectID); err != nil {
		t.Fatalf("snapshot must predate deletion: %v", err)
	}
	manager := recovery.NewManager(restored)
	prepare := recovery.PrepareRequest{
		RecoveryPoint: time.Now().Add(-time.Minute), IncidentAt: time.Now(), RequireDeletionJournal: true, DeletionReplayDrill: true,
	}
	if _, err := manager.PrepareDisasterRecovery(ctx, prepare); !errors.Is(err, recovery.ErrDeletionReplayRequired) {
		t.Fatalf("restore without journal should fail closed, got %v", err)
	}
	if _, err := manager.GradualResume(ctx, "ACTIVE"); !errors.Is(err, recovery.ErrDeletionReplayRequired) {
		t.Fatalf("resume skipped required replay, got %v", err)
	}
	gated := httptest.NewRecorder()
	controlplane.BuildMux(tc.authCfg, restoredRaw, nil, nil).ServeHTTP(gated, httptest.NewRequest(http.MethodGet, "/v1/projects", nil))
	if gated.Code != http.StatusServiceUnavailable {
		t.Fatalf("customer access should be blocked before replay, got HTTP %d", gated.Code)
	}
	manager.SetArtifacts(artifacts.NewService(restored, store))
	manager.SetProjectDeletionJournal(store)
	if _, err := manager.PrepareDisasterRecovery(ctx, prepare); err != nil {
		t.Fatal(err)
	}
	if _, err := restoredTenants.GetProject(ctx, orgID, projectID); !errors.Is(err, tenant.ErrNotFound) {
		t.Fatalf("journal did not remove project restored from older copy: %v", err)
	}
	report, err := manager.VerifyIntegrity(ctx)
	if err != nil || !report.DeletionLedgerValid {
		t.Fatalf("verify restored deletion: report=%+v err=%v", report, err)
	}
}

type deletionFailureStore struct {
	artifacts.ObjectStore
	failedKey string
	failure   error
}

func (s *deletionFailureStore) Delete(ctx context.Context, key string) error {
	if key == s.failedKey {
		return s.failure
	}
	return s.ObjectStore.Delete(ctx, key)
}

func TestProjectDeletionObjectFailureDoesNotStarveOtherProjects(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tc, server, orgID, _, _, rawStore := setupArtifactSuite(t, "deletion-order")
	defer tc.cleanup()
	defer server.Close()
	tc.service.SetProjectDeletionJournal(rawStore.(*artifacts.S3Store))

	var ownerID string
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		return tx.QueryRow(ctx, `SELECT user_id::text FROM organization_members
			WHERE organization_id=$1::uuid AND role='Owner'`, orgID).Scan(&ownerID)
	}); err != nil {
		t.Fatal(err)
	}
	audit := &tenant.AuditContext{ActorID: &ownerID, ActorType: tenant.IdentityTypeHuman, Role: tenant.RoleOwner}

	queue := func(name string, dueInDays int) (string, string) {
		t.Helper()
		project, err := tc.service.CreateProject(ctx, orgID, name)
		if err != nil {
			t.Fatal(err)
		}
		env, err := tc.service.CreateEnvironment(ctx, orgID, project.ID, tenant.EnvStaging, 5)
		if err != nil {
			t.Fatal(err)
		}
		key := "deletion-order/" + project.ID
		payload := []byte(name)
		url, _, err := rawStore.PresignPut(ctx, key, "application/octet-stream", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		putObjectBytes(t, url, payload)
		if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO artifacts
				(organization_id, environment_id, storage_key, size_bytes, sha256_hash, status, created_at)
				VALUES ($1::uuid, $2::uuid, $3, $4, $5, 'READY', statement_timestamp()-interval '10 minutes')`,
				orgID, env.ID, key, len(payload), sha256Hex(payload))
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tc.service.RequestProjectDeletion(ctx, orgID, project.ID, tenant.ProjectDeletionCancel, audit); err != nil {
			t.Fatal(err)
		}
		if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE deletion_ledger
				SET workers_frozen_at=statement_timestamp()-interval '10 minutes',
				    purge_due_at=statement_timestamp()+($3::integer * interval '1 day')
				WHERE organization_id=$1::uuid AND resource_type='PROJECT' AND resource_id=$2::uuid`,
				orgID, project.ID, dueInDays)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return project.ID, key
	}

	blockedID, blockedKey := queue("Project whose object deletion fails", 1)
	readyID, readyKey := queue("Project with healthy object deletion", 2)
	providerErr := errors.New("simulated object deletion failure")
	store := &deletionFailureStore{ObjectStore: rawStore, failedKey: blockedKey, failure: providerErr}
	engine := execution.NewWorkerEngine(tc.pool, nil)
	sweep := func() error {
		return controlplane.SweepProjectDeletions(ctx, tc.pool, tc.service, engine, artifacts.NewService(tc.pool, store), orgID)
	}

	if err := sweep(); !errors.Is(err, providerErr) {
		t.Fatalf("earliest project should encounter the provider error, got %v", err)
	}
	if err := sweep(); err != nil {
		t.Fatalf("another project should progress despite the provider error: %v", err)
	}
	if _, err := tc.service.GetProject(ctx, orgID, blockedID); err != nil {
		t.Fatalf("failed project should remain pending: %v", err)
	}
	if _, err := rawStore.Stat(ctx, blockedKey); err != nil {
		t.Fatalf("failed project object should remain available to retry: %v", err)
	}
	if _, err := tc.service.GetProject(ctx, orgID, readyID); !errors.Is(err, tenant.ErrNotFound) {
		t.Fatalf("later project should be purged: %v", err)
	}
	if _, err := rawStore.Stat(ctx, readyKey); !errors.Is(err, artifacts.ErrObjectNotFound) {
		t.Fatalf("later project object should be gone: %v", err)
	}

	store.failedKey = ""
	if err := sweep(); err != nil {
		t.Fatalf("failed project should retry: %v", err)
	}
	if _, err := tc.service.GetProject(ctx, orgID, blockedID); !errors.Is(err, tenant.ErrNotFound) {
		t.Fatalf("first project should purge after recovering: %v", err)
	}
}
