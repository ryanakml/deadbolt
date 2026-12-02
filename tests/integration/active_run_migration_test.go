package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/storage/migrator"
	"github.com/Ryanakml/Deadbolt/internal/storage/testdb"
	"github.com/Ryanakml/Deadbolt/internal/tenant"
	"github.com/Ryanakml/Deadbolt/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestActiveRunMigrationAndReadinessRollback exercises the actual previous
// release and candidate binaries across the same forward-only database.
func TestActiveRunMigrationAndReadinessRollback(t *testing.T) {
	if testing.Short() {
		t.Skip("requires two control-plane builds and Docker PostgreSQL")
	}
	const previousRevision = "78795650318db81ee5407537811f2f491ac879dd"
	const previousSchemaVersion = 35

	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	head := strings.TrimSpace(string(commandOutput(t, repo, "git", "rev-parse", "HEAD")))
	oldSource := t.TempDir()
	archivePath := filepath.Join(t.TempDir(), "previous.tar")
	commandOutput(t, repo, "git", "archive", "--output="+archivePath, previousRevision, "cmd", "internal", "contracts", "go.mod", "go.sum")
	commandOutput(t, oldSource, "tar", "-xf", archivePath)
	previousBinary := filepath.Join(t.TempDir(), "previous")
	candidateBinary := filepath.Join(t.TempDir(), "candidate")
	commandOutput(t, oldSource, "go", "build", "-ldflags", "-X main.CommitSHA="+previousRevision, "-o", previousBinary, "./cmd/control-plane")
	commandOutput(t, repo, "go", "build", "-ldflags", "-X main.CommitSHA="+head, "-o", candidateBinary, "./cmd/control-plane")

	dbSuffix, err := tenant.NewUUID()
	if err != nil {
		t.Fatal(err)
	}
	dbName := "deadbolt_upgrade_" + strings.ReplaceAll(dbSuffix, "-", "")
	migratorURL, runtimeURL, systemURL, err := testdb.SetupIsolatedDatabase(dbName, filepath.Join(repo, "scripts", "bootstrap-db-roles.sql"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin, err := sql.Open("pgx", testdb.GetAdminDatabaseURL())
		if err != nil {
			t.Error(err)
			return
		}
		defer admin.Close()
		if _, err := admin.Exec("DROP DATABASE " + dbName + " WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	migrationDB, err := sql.Open("pgx", migratorURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = migrationDB.Close() })
	dbCtx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	runner := migrator.NewRunner(migrationDB, filepath.Join(repo, "migrations"))
	if err := runner.UpTo(dbCtx, previousSchemaVersion); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(dbCtx, runtimeURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	session, orgID, envID := seedMigrationWorker(t, pool)
	tc := &tenantTestContext{pool: storage.NewPool(pool)}
	const digest = "bundle-active-release-drill"
	deploymentID := seedRetryDeployment(t, tc, orgID, envID, digest, safeManifest(3, 1000, 30000))
	runID, stepID := seedExecutionRun(t, tc, orgID, envID, deploymentID, "node-a")

	previous, stopPrevious := startMigrationControlPlane(t, previousBinary, runtimeURL, systemURL)
	requireMigrationReadiness(t, previous.URL, http.StatusOK, "current", previousRevision)

	assignment := claimExecution(t, previous, session, digest, "pre-upgrade-claim")
	startNode(t, previous, session, assignment.AttemptID, assignment.OwnershipEpoch)
	badCandidate, stopBadCandidate := startMigrationControlPlane(t, candidateBinary, runtimeURL, systemURL)
	requireMigrationReadiness(t, badCandidate.URL, http.StatusServiceUnavailable, "outdated", head)
	stopBadCandidate()
	requireMigrationReadiness(t, previous.URL, http.StatusOK, "current", previousRevision)

	if err := runner.Up(dbCtx); err != nil {
		t.Fatal(err)
	}
	candidate, stopCandidate := startMigrationControlPlane(t, candidateBinary, runtimeURL, systemURL)
	requireMigrationReadiness(t, candidate.URL, http.StatusOK, "current", head)
	stopPrevious()
	stopCandidate()

	restored, _ := startMigrationControlPlane(t, previousBinary, runtimeURL, systemURL)
	requireMigrationReadiness(t, restored.URL, http.StatusOK, "current", previousRevision)
	complete := worker.CompleteRequestDTO{
		ProtocolVersion: worker.ProtocolVersion, RequestID: "post-rollback-completion",
		WorkerID: session.WorkerID, SessionID: session.SessionID,
		AttemptID: assignment.AttemptID, OwnershipEpoch: assignment.OwnershipEpoch,
		Outcome: "SUCCEEDED", Output: map[string]any{},
	}
	complete.ResultDigest, err = worker.CanonicalCompletionDigest(&complete)
	if err != nil {
		t.Fatal(err)
	}
	var result worker.CompleteResponseDTO
	if status := postWorkerJSON(t, restored, "/worker/v1/complete", session.SessionToken, complete, &result); status != http.StatusOK || !result.Accepted {
		t.Fatalf("previous binary did not accept the active attempt after rollback: HTTP %d", status)
	}

	if version, err := runner.Version(dbCtx); err != nil || version != migrator.LatestSchemaVersion {
		t.Fatalf("binary rollback changed schema version: version=%d err=%v", version, err)
	}
	if err := tc.pool.WithTenantReadOnlyRepeatableReadTx(dbCtx, orgID, func(ctx context.Context, tx storage.Tx) error {
		var status, pinned string
		var attempts, leases int
		if err := tx.QueryRow(ctx, `SELECT r.status, r.deployment_id::text,
			(SELECT count(*) FROM task_attempts WHERE step_id=$2::uuid),
			(SELECT count(*) FROM task_leases WHERE step_id=$2::uuid)
			FROM runs r WHERE r.id=$1::uuid`, runID, stepID).Scan(&status, &pinned, &attempts, &leases); err != nil {
			return err
		}
		if status != "SUCCEEDED" || pinned != deploymentID || attempts != 1 || leases != 0 {
			t.Errorf("run changed across release drill: status=%s deployment=%s attempts=%d leases=%d", status, pinned, attempts, leases)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func seedMigrationWorker(t *testing.T, db *pgxpool.Pool) (*testWorkerSession, string, string) {
	t.Helper()
	ctx := context.Background()
	newID := func() string {
		id, err := tenant.NewUUID()
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	ownerID, projectID, envID := newID(), newID(), newID()
	workerID, sessionID := newID(), newID()
	token, tokenHash, err := worker.GenerateSessionToken()
	if err != nil {
		t.Fatal(err)
	}
	pool := storage.NewPool(db)
	org, err := tenant.NewService(pool).CreateOrganization(ctx, ownerID, "Release drill")
	if err != nil {
		t.Fatal(err)
	}
	orgID := org.ID
	err = pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		for _, statement := range []struct {
			query string
			args  []any
		}{
			{"INSERT INTO projects (id, organization_id, name) VALUES ($1,$2,'Release drill')", []any{projectID, orgID}},
			{"INSERT INTO environments (id, organization_id, project_id, name) VALUES ($1,$2,$3,'staging')", []any{envID, orgID, projectID}},
			{"INSERT INTO environment_admissions (environment_id, organization_id) VALUES ($1,$2)", []any{envID, orgID}},
			{"INSERT INTO workers (id, organization_id, environment_id, public_key) VALUES ($1,$2,$3,'fixture')", []any{workerID, orgID, envID}},
			{"INSERT INTO worker_sessions (id, organization_id, worker_id, environment_id, session_token_hash, expires_at) VALUES ($1,$2,$3,$4,$5,clock_timestamp()+interval '10 minutes')",
				[]any{sessionID, orgID, workerID, envID, tokenHash}},
		} {
			if _, err := tx.Exec(ctx, statement.query, statement.args...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return &testWorkerSession{SessionResponseDTO: worker.SessionResponseDTO{
		WorkerID: workerID, SessionID: sessionID, SessionToken: token,
	}}, orgID, envID
}

func commandOutput(t *testing.T, dir, name string, args ...string) []byte {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s failed: %v\n%s", name, err, out)
	}
	return out
}

func startMigrationControlPlane(t *testing.T, binary, runtimeURL, systemURL string) (*httptest.Server, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	cmd := exec.Command(binary)
	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(), "RUNTIME_MODE=local", "LISTEN_ADDR="+address,
		"DATABASE_URL="+runtimeURL, "SYSTEM_DATABASE_URL="+systemURL, "NATS_URL=nats://127.0.0.1:1",
		"DEADBOLT_ARTIFACTS_S3_ENDPOINT=", "OTEL_EXPORTER_OTLP_ENDPOINT=")
	var output synchronizedBuffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	stop := func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	}
	t.Cleanup(stop)
	baseURL := "http://" + address
	client := &http.Client{Timeout: time.Second}
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		if response, err := client.Get(baseURL + "/livez"); err == nil {
			response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return &httptest.Server{URL: baseURL}, stop
			}
		}
		select {
		case <-done:
			t.Fatalf("control plane exited before /livez: %s", output.String())
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatalf("control plane did not start: %s", output.String())
	return nil, nil
}

func requireMigrationReadiness(t *testing.T, baseURL string, wantStatus int, wantSchema, revision string) {
	t.Helper()
	client := &http.Client{Timeout: 3 * time.Second}
	var lastBody []byte
	for deadline := time.Now().Add(8 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		response, err := client.Get(baseURL + "/readyz")
		if err != nil {
			continue
		}
		lastBody, _ = io.ReadAll(response.Body)
		response.Body.Close()
		var ready struct {
			Schema string `json:"schema"`
		}
		if err := json.Unmarshal(lastBody, &ready); err != nil || response.StatusCode != wantStatus || ready.Schema != wantSchema {
			continue
		}
		ver, err := client.Get(baseURL + "/version")
		if err != nil {
			t.Fatal(err)
		}
		defer ver.Body.Close()
		var version struct {
			Commit string `json:"commit"`
		}
		if err := json.NewDecoder(ver.Body).Decode(&version); err != nil || ver.StatusCode != http.StatusOK || version.Commit != revision {
			t.Fatalf("unexpected control-plane provenance: HTTP %d, commit=%s, err=%v", ver.StatusCode, version.Commit, err)
		}
		return
	}
	t.Fatalf("expected /readyz HTTP %d with schema %q, last body: %s", wantStatus, wantSchema, lastBody)
}
