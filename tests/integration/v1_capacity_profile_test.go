package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/execution"
	"github.com/Ryanakml/Deadbolt/internal/limits"
	"github.com/Ryanakml/Deadbolt/internal/scheduling"
	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/tenant"
	"github.com/Ryanakml/Deadbolt/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

func TestV1CapacityProfile(t *testing.T) {
	if os.Getenv("DEADBOLT_TEST_CAPACITY") != "1" {
		t.Skip("set DEADBOLT_TEST_CAPACITY=1 with a dedicated Docker PostgreSQL database")
	}
	// This fixture times the real HTTP middleware and worker protocol. The
	// protocol clients hold ownership at a barrier to measure aggregate
	// concurrency independently of customer task execution time.
	tc, server, orgID, firstEnv, firstKey := setupRunLifecycleTest(t)
	defer tc.cleanup()
	defer server.Close()
	external := setCapacityControlPlane(server)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client := &http.Client{Timeout: 24 * time.Second}

	project, err := tc.service.CreateProject(ctx, orgID, "Capacity second project")
	if err != nil {
		t.Fatal(err)
	}
	second, err := tc.service.CreateEnvironment(ctx, orgID, project.ID, tenant.EnvStaging, limits.ConcurrentAttempts)
	if err != nil {
		t.Fatal(err)
	}
	secondKey := bootstrapTestKey(t, tc.service, orgID, second.ID, []string{
		tenant.CapDeploymentsRegister, tenant.CapDeploymentsActivateStaging, tenant.CapRunsCreate, tenant.CapRunsRead,
	})
	environments := []string{firstEnv, second.ID}
	keys := []*tenant.GeneratedKey{firstKey, secondKey}
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE environment_admissions SET max_concurrency=$2 WHERE environment_id=$1::uuid",
			firstEnv, limits.ConcurrentAttempts)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	var postgresVersion string
	if err := tc.runtimePool.QueryRow(ctx, "SHOW server_version").Scan(&postgresVersion); err != nil {
		t.Fatal(err)
	}
	var beforeSize int64
	if err := tc.runtimePool.QueryRow(ctx, "SELECT pg_database_size(current_database())").Scan(&beforeSize); err != nil {
		t.Fatal(err)
	}
	t.Logf("driver go=%s os=%s arch=%s cpus=%d gomaxprocs=%d postgres=%s separate_control_plane=%t", runtime.Version(),
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.GOMAXPROCS(0), postgresVersion, external)

	const (
		workflowName = "capacity-ten"
		nodeCount    = 10
		payloadBytes = 10 << 10
	)
	digest := strings.Repeat("8", 64)
	schema := map[string]any{
		"type": "object", "properties": map[string]any{"value": map[string]any{"type": "string"}},
		"required": []string{"value"}, "additionalProperties": false,
	}
	nodes := make([]map[string]any, 0, nodeCount)
	outputMapping := make(map[string]any, nodeCount)
	outputProperties := make(map[string]any, nodeCount)
	requiredOutputs := make([]string, 0, nodeCount)
	for i := range nodeCount {
		nodeID := fmt.Sprintf("step-%d", i)
		outputMapping[nodeID] = map[string]any{"$ref": "step.output", "stepId": nodeID, "pointer": "/value"}
		outputProperties[nodeID] = map[string]any{"type": "string"}
		requiredOutputs = append(requiredOutputs, nodeID)
		nodes = append(nodes, map[string]any{
			"id": nodeID, "type": "task", "task": "capacity-task", "after": []string{},
			"input": map[string]any{"value": map[string]any{"$ref": "run.input", "pointer": "/value"}},
		})
	}
	manifest := createLifecycleManifest(digest,
		[]map[string]any{{
			"name": "capacity-task", "entrypoint": "tasks/capacity.js", "recovery": "safe",
			"timeoutMs": 30000, "inputSchema": schema, "outputSchema": schema,
		}},
		[]map[string]any{{
			"manifestVersion": 1, "name": workflowName, "inputSchema": schema, "nodes": nodes,
			"outputSchema": map[string]any{"type": "object", "properties": outputProperties, "required": requiredOutputs},
			"output":       outputMapping,
		}},
	)
	type capacityWorker struct {
		envID   string
		session *testWorkerSession
	}
	workers := make([]capacityWorker, 0, 50)
	for i, envID := range environments {
		registerAndActivateTestWorkflow(t, tc, server, keys[i], orgID, envID, workflowName, manifest)
		for j := range limits.ConcurrentAttempts / worker.DefaultSlots {
			session, _ := enrollExecutionWorker(t, tc, server, orgID, envID, fmt.Sprintf("capacity-%d-%d", i, j))
			workers = append(workers, capacityWorker{envID: envID, session: session})
		}
	}

	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	random := rand.New(rand.NewPCG(45, 1))
	data := make([]byte, payloadBytes-len(`{"value":""}`))
	for i := range data {
		data[i] = alphabet[random.IntN(len(alphabet))]
	}
	payload := string(data)
	type capacityRun struct {
		id, key string
	}
	runs := make([]capacityRun, 2*(limits.ConcurrentAttempts/nodeCount))
	acceptance := make([]time.Duration, len(runs))
	var group errgroup.Group
	for i := range runs {
		group.Go(func() error {
			env := i / (limits.ConcurrentAttempts / nodeCount)
			req := map[string]any{"environment": environments[env], "input": map[string]any{"value": payload}}
			started := time.Now()
			var run execution.RunDTO
			err := capacityRequest(ctx, client, http.MethodPost, server.URL+"/v1/workflows/"+workflowName+"/runs",
				keys[env].PlaintextKey, orgID, fmt.Sprintf("capacity-create-%d", i), req, &run, http.StatusAccepted)
			acceptance[i] = time.Since(started)
			runs[i] = capacityRun{run.ID, keys[env].PlaintextKey}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}

	type activeAttempt struct {
		worker  *testWorkerSession
		attempt worker.AssignmentDTO
	}
	assignments := make([]activeAttempt, 0, 2*limits.ConcurrentAttempts)
	var assignmentMu sync.Mutex
	for _, fixture := range workers {
		group.Go(func() error {
			session := fixture.session
			poll := worker.PollRequestDTO{
				ProtocolVersion: worker.ProtocolVersion, RequestID: "capacity-claim-" + session.SessionID,
				WorkerID: session.WorkerID, SessionID: session.SessionID, AvailableSlots: worker.DefaultSlots,
				DeploymentDigests: []string{digest}, Pool: "default",
			}
			for poll.AvailableSlots > 0 {
				var response worker.PollResponseDTO
				if err := capacityRequest(ctx, client, http.MethodPost, server.URL+"/worker/v1/poll",
					session.SessionToken, "", "", poll, &response, http.StatusOK); err != nil {
					return err
				}
				if len(response.Assignments) == 0 {
					return fmt.Errorf("worker timed out while waiting for %d attempts", poll.AvailableSlots)
				}
				for _, a := range response.Assignments {
					var start worker.StartResponseDTO
					req := worker.StartRequestDTO{
						ProtocolVersion: worker.ProtocolVersion, RequestID: "capacity-start-" + a.AttemptID,
						WorkerID: session.WorkerID, SessionID: session.SessionID, AttemptID: a.AttemptID, OwnershipEpoch: a.OwnershipEpoch,
					}
					if err := capacityRequest(ctx, client, http.MethodPost, server.URL+"/worker/v1/start", session.SessionToken,
						"", "", req, &start, http.StatusOK); err != nil {
						return err
					}
					if !start.Accepted {
						return fmt.Errorf("start rejected for a claimed attempt")
					}
					assignmentMu.Lock()
					assignments = append(assignments, activeAttempt{session, a})
					assignmentMu.Unlock()
					poll.AvailableSlots--
				}
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}

	var dispatch []time.Duration
	if err := tc.pool.WithTenantReadOnlyRepeatableReadTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		for _, envID := range environments {
			var active int
			if err := tx.QueryRow(ctx, `
				SELECT count(*) FROM task_leases l JOIN run_steps rs ON rs.organization_id=l.organization_id AND rs.id=l.step_id
				WHERE rs.environment_id=$1::uuid AND l.expires_at > clock_timestamp()`, envID).Scan(&active); err != nil {
				return err
			}
			if active != limits.ConcurrentAttempts {
				return fmt.Errorf("expected %d live leases in environment, got %d", limits.ConcurrentAttempts, active)
			}
		}
		rows, err := tx.Query(ctx, `
			SELECT extract(epoch FROM a.created_at-rs.eligible_at)::float8
			FROM task_attempts a JOIN run_steps rs ON rs.organization_id=a.organization_id AND rs.id=a.step_id
			WHERE rs.environment_id=ANY($1::uuid[]) AND a.status='RUNNING'`, environments)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var seconds float64
			if err := rows.Scan(&seconds); err != nil {
				return err
			}
			dispatch = append(dispatch, time.Duration(seconds*float64(time.Second)))
		}
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if len(dispatch) != len(assignments) || len(assignments) != 100 {
		t.Fatalf("expected 100 active attempts, got %d assignments and %d samples", len(assignments), len(dispatch))
	}

	// Poll the same history API used by the Inspector and time the first
	// observation of its committed terminal event.
	for _, item := range assignments {
		group.Go(func() error {
			a, s := item.attempt, item.worker
			req := worker.CompleteRequestDTO{
				ProtocolVersion: worker.ProtocolVersion, RequestID: "capacity-complete-" + a.AttemptID,
				WorkerID: s.WorkerID, SessionID: s.SessionID, AttemptID: a.AttemptID, OwnershipEpoch: a.OwnershipEpoch,
				Outcome: "SUCCEEDED", Output: map[string]any{"value": "ok"},
			}
			var err error
			req.ResultDigest, err = worker.CanonicalCompletionDigest(&req)
			if err != nil {
				return err
			}
			var res worker.CompleteResponseDTO
			if err := capacityRequest(ctx, client, http.MethodPost, server.URL+"/worker/v1/complete", s.SessionToken,
				"", "", req, &res, http.StatusOK); err != nil {
				return err
			}
			if !res.Accepted {
				return fmt.Errorf("completion rejected for an owned attempt")
			}
			return nil
		})
	}
	// Observe each run concurrently as it settles so other runs do not add
	// unrelated latency to a visibility sample.
	visibility := make([]time.Duration, len(runs))
	for i, run := range runs {
		group.Go(func() error {
			for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
				var history execution.RunEventsResponseDTO
				if err := capacityRequest(ctx, client, http.MethodGet, server.URL+"/v1/runs/"+run.id+"/events?limit=100",
					run.key, orgID, "", nil, &history, http.StatusOK); err != nil {
					return err
				}
				for _, event := range history.Events {
					if event.Type != "run.completed" && event.Type != "run.succeeded" {
						continue
					}
					committed, err := time.Parse(time.RFC3339Nano, event.CommittedAt)
					if err != nil {
						return err
					}
					var observed time.Time
					if err := tc.runtimePool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&observed); err != nil {
						return err
					}
					visibility[i] = observed.Sub(committed)
					return nil
				}
			}
			return fmt.Errorf("Inspector did not expose terminal status within the observation window")
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}
	var afterSize int64
	if err := tc.runtimePool.QueryRow(ctx, "SELECT pg_database_size(current_database())").Scan(&afterSize); err != nil {
		t.Fatal(err)
	}
	if err := tc.pool.WithTenantReadOnlyRepeatableReadTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		var runsMetered, attemptsMetered int
		if err := tx.QueryRow(ctx, `SELECT
			coalesce(sum(quantity) FILTER (WHERE meter_type='RUN_ACCEPTED'),0),
			coalesce(sum(quantity) FILTER (WHERE meter_type='TASK_ATTEMPT'),0)
			FROM usage_records`).Scan(&runsMetered, &attemptsMetered); err != nil {
			return err
		}
		if runsMetered != len(runs) || attemptsMetered != len(assignments) {
			return fmt.Errorf("incorrect usage during saturation: accepted=%d attempts=%d", runsMetered, attemptsMetered)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := tc.runtimePool.Query(ctx, `SELECT relname, pg_total_relation_size(oid)
		FROM pg_class WHERE oid IN ('runs'::regclass, 'run_events'::regclass, 'task_attempts'::regclass,
			'outbox_events'::regclass, 'task_logs'::regclass, 'usage_records'::regclass) ORDER BY relname`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var table string
		var size int64
		if err := rows.Scan(&table, &size); err != nil {
			t.Fatal(err)
		}
		t.Logf("storage table=%s bytes=%d", table, size)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	t.Logf("nodes=%d payload_bytes=%d runs=%d worker_sessions=%d concurrent_attempts=%d db_size_before=%d db_size_after=%d",
		nodeCount, payloadBytes, len(runs), len(workers), len(assignments), beforeSize, afterSize)
	reportCapacityLatency(t, "create_run", acceptance, 500*time.Millisecond)
	reportCapacityLatency(t, "ready_to_claim", dispatch, 2*time.Second)
	reportCapacityLatency(t, "inspector_committed_event", visibility, 2*time.Second)
}

func capacityRequest(ctx context.Context, client *http.Client, method, endpoint, token, org, key string, body, result any, wantStatus int) error {
	var input io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		input = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, input)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if org != "" {
		req.Header.Set("X-Organization-ID", org)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != wantStatus {
		var envelope struct {
			Code string `json:"code"`
		}
		_ = json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&envelope)
		return fmt.Errorf("%s %s: HTTP %d (%s), expected %d", method, req.URL.Path, response.StatusCode, envelope.Code, wantStatus)
	}
	return json.NewDecoder(response.Body).Decode(result)
}

func reportCapacityLatency(t *testing.T, name string, samples []time.Duration, target time.Duration) {
	t.Helper()
	if len(samples) == 0 {
		t.Fatalf("%s has no latency samples", name)
	}
	slices.Sort(samples)
	percentile := func(rank float64) time.Duration {
		return samples[int(math.Ceil(float64(len(samples))*rank))-1]
	}
	p95 := percentile(0.95)
	t.Logf("%s n=%d p50=%s p95=%s p99=%s target=%s target_met=%t",
		name, len(samples), percentile(0.50), p95, percentile(0.99), target, p95 < target)
}

func TestV1CapacityRecoveryLatencies(t *testing.T) {
	if os.Getenv("DEADBOLT_TEST_CAPACITY") != "1" {
		t.Skip("set DEADBOLT_TEST_CAPACITY=1 with a dedicated Docker PostgreSQL database")
	}
	tc, server, orgID, envID, _ := setupRunLifecycleTest(t)
	defer tc.cleanup()
	defer server.Close()
	external := setCapacityControlPlane(server)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE environment_admissions SET max_concurrency=$2 WHERE environment_id=$1::uuid", envID, limits.ConcurrentAttempts)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	delayDeployment := seedDelayDeployment(t, tc, orgID, envID, "capacity-delay")
	svc := execution.NewService(tc.pool, tc.service)
	const sampleSize = 10
	for i := range sampleSize {
		if _, _, err := svc.CreateRun(ctx, orgID, envID, "delay-flow", fmt.Sprintf("capacity-delay-%d", i),
			&delayDeployment, map[string]any{}, &tenant.AuditContext{ActorType: tenant.IdentityTypeMachine}); err != nil {
			t.Fatal(err)
		}
	}

	const digest = "capacity-expired-lease"
	taskDeployment := seedRetryDeployment(t, tc, orgID, envID, digest, safeManifest(3, 100, 200))
	original, _ := enrollExecutionWorker(t, tc, server, orgID, envID, "capacity-original")
	replacement, _ := enrollExecutionWorker(t, tc, server, orgID, envID, "capacity-replacement")
	for i := range sampleSize {
		seedExecutionRun(t, tc, orgID, envID, taskDeployment, "node-a")
		// A distinct session is needed for a lease per run while the
		// server-side slots ceiling remains enforced.
		session := original
		if i != 0 {
			session, _ = enrollExecutionWorker(t, tc, server, orgID, envID, fmt.Sprintf("capacity-original-%d", i))
		}
		assignment := claimExecution(t, server, session, digest, "capacity-lost-"+session.SessionID)
		startNode(t, server, session, assignment.AttemptID, assignment.OwnershipEpoch)
	}
	var expiry time.Time
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()+interval '250 milliseconds'").Scan(&expiry); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE task_leases SET expires_at=$1", expiry); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "UPDATE timers SET due_at=$1 WHERE kind='DELAY'", expiry)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if !external {
		defer startCapacityReconciler(t, ctx, tc, orgID)()
	}
	for i := range sampleSize {
		session := replacement
		if i != 0 {
			session, _ = enrollExecutionWorker(t, tc, server, orgID, envID, fmt.Sprintf("capacity-replacement-%d", i))
		}
		assignment := claimExecution(t, server, session, digest, "capacity-recovered-"+session.SessionID)
		if assignment.OwnershipEpoch <= 1 {
			t.Fatalf("replacement claim did not advance ownership: epoch %d", assignment.OwnershipEpoch)
		}
	}

	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(25 * time.Millisecond) {
		var fired int
		if err := tc.pool.WithTenantReadOnlyRepeatableReadTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
			return tx.QueryRow(ctx, "SELECT count(*) FROM timers WHERE kind='DELAY' AND state='FIRED'").Scan(&fired)
		}); err != nil {
			t.Fatal(err)
		}
		if fired == sampleSize {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("scheduler fired %d of %d delay timers within the observation window", fired, sampleSize)
		}
	}

	delays := make([]time.Duration, 0, sampleSize)
	recoveries := make([]time.Duration, 0, sampleSize)
	if err := tc.pool.WithTenantReadOnlyRepeatableReadTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT kind, extract(epoch FROM CASE
				WHEN kind='DELAY' THEN fired_at-due_at
				ELSE a.created_at-$1::timestamptz-greatest(due_at-t.created_at, interval '0')
			END)::float8
			FROM timers t LEFT JOIN task_attempts a ON a.organization_id=t.organization_id
				AND a.step_id=t.step_id AND a.attempt_number=2
			WHERE t.state='FIRED' AND t.kind IN ('DELAY','RETRY_BACKOFF')`, expiry)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var kind string
			var secs float64
			if err := rows.Scan(&kind, &secs); err != nil {
				return err
			}
			duration := time.Duration(secs * float64(time.Second))
			if kind == "DELAY" {
				delays = append(delays, duration)
			} else {
				recoveries = append(recoveries, duration)
			}
		}
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if len(delays) != sampleSize || len(recoveries) != sampleSize {
		t.Fatalf("expected %d samples each, got %d timer samples and %d lease samples", sampleSize, len(delays), len(recoveries))
	}
	reportCapacityLatency(t, "overdue_timer", delays, 2*time.Second)
	reportCapacityLatency(t, "expired_lease_to_claim_excluding_backoff", recoveries, 10*time.Second)
}

func setCapacityControlPlane(server *httptest.Server) bool {
	baseURL := os.Getenv("DEADBOLT_CAPACITY_CONTROL_PLANE_URL")
	if baseURL != "" {
		server.URL = strings.TrimRight(baseURL, "/")
	}
	return baseURL != ""
}

func startCapacityReconciler(t *testing.T, ctx context.Context, tc *tenantTestContext, orgID string) func() {
	t.Helper()
	system, err := pgxpool.New(ctx, tc.systemURL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(ctx)
	engine := execution.NewWorkerEngine(tc.pool)
	scheduler := scheduling.NewReconciler(system, time.Second, log.New(io.Discard, "", 0))
	scheduler.SetTenantSweep(func(ctx context.Context, tenantID string) error {
		if tenantID != orgID {
			return nil
		}
		if _, err := engine.FireDueDelayTimers(ctx, tenantID); err != nil {
			return err
		}
		_, err := engine.ReconcileExpiredLeases(ctx, tenantID)
		return err
	})
	done := make(chan error, 1)
	go func() { done <- scheduler.Run(ctx) }()
	return func() {
		stop()
		defer system.Close()
		if err := <-done; !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("scheduler stopped: %v", err)
		}
	}
}
