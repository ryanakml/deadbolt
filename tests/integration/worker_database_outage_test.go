package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/controlplane"
	"github.com/Ryanakml/Deadbolt/internal/execution"
	"github.com/Ryanakml/Deadbolt/internal/gateway"
	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/storage/migrator"
	"github.com/Ryanakml/Deadbolt/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestWorkerStopsAndRecoversDuringDatabaseOutage(t *testing.T) {
	tc, setupServer, orgID, envID, key := setupRunLifecycleTest(t)
	defer tc.cleanup()
	defer setupServer.Close()

	// Fail TCP connections only for this control plane. The independent
	// observer pool remains connected to the same real PostgreSQL database.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listenerDone := make(chan struct{})
	go func() {
		defer close(listenerDone)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()
	defer func() { listener.Close(); <-listenerDone }()
	var disconnected atomic.Bool
	cfg := tc.runtimePool.Config()
	normalDial := cfg.ConnConfig.DialFunc
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if disconnected.Load() {
			// This endpoint drops connections before the PostgreSQL handshake.
			return normalDial(ctx, "tcp", listener.Addr().String())
		}
		return normalDial(ctx, network, addr)
	}
	ctx := context.Background()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	checker := gateway.NewHealthChecker(gateway.VersionInfo{}, pool, nil, migrator.LatestSchemaVersion)
	var schedulerTick atomic.Int64
	schedulerTick.Store(time.Now().UnixNano())
	checker.SetSchedulerTicker(&schedulerTick, 2*time.Minute)
	mux := controlplane.BuildMux(tc.authCfg, pool, checker, nil)
	var deniedHeartbeats atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if disconnected.Load() && r.URL.Path == "/worker/v1/heartbeat" {
			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, r)
			if recorder.Code == http.StatusServiceUnavailable {
				deniedHeartbeats.Add(1)
			}
			for name, values := range recorder.Header() {
				w.Header()[name] = values
			}
			w.WriteHeader(recorder.Code)
			_, _ = w.Write(recorder.Body.Bytes())
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer server.Close()

	bundleDir := t.TempDir()
	bundle := writeM2RealBundle(t, bundleDir, "linux", runtime.GOARCH)
	tasks, workflows := m2RealABCManifest()
	var manifest map[string]any
	if err := json.Unmarshal(createLifecycleManifest(bundle, tasks, workflows), &manifest); err != nil {
		t.Fatal(err)
	}
	manifest["targetOS"], manifest["targetArchitecture"] = "linux", runtime.GOARCH
	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	registerAndActivateTestWorkflow(t, tc, setupServer, key, orgID, envID, m2RealWorkflow, manifestJSON)

	markerDir := t.TempDir()
	input := map[string]any{"customerEmail": "outage@example.com", "markerDir": markerDir}
	token := m2IssueEnrollmentToken(t, setupServer.URL, key, orgID, envID, "db-outage")
	runnerPath, err := filepath.Abs("../../runner/node/dist/index.js")
	if err != nil {
		t.Fatal(err)
	}
	var starts atomic.Int32
	var agentLogs synchronizedBuffer
	cancel, done := m3StartAgent(t, server.URL, bundleDir, runnerPath, token, "db-outage", &starts, &agentLogs)
	defer func() { cancel(); <-done }()
	run := m3CreateRun(t, server.URL, m2RealWorkflow, key.PlaintextKey, orgID, input, "db-outage-primary")

	attempt := m2WaitFor(t, 60*time.Second, "running Node process before DB outage", func() (string, bool) {
		attempts := m2NodeAttempts(t, tc, orgID, run.ID, "node-b")
		if len(attempts) == 1 && strings.Contains(attempts[0], "=RUNNING=") && m2CountPrefix(m2ReadCalls(markerDir), "B-start ") == 1 {
			return strings.Split(attempts[0], "=")[0], true
		}
		return fmt.Sprintf("attempts=%v agent=%s", attempts, agentLogs.String()), false
	})
	disconnected.Store(true)
	pool.Reset()

	readyStatus := func(want int, database string) {
		t.Helper()
		resp, err := server.Client().Get(server.URL + "/readyz")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var ready gateway.ReadyResponse
		if err := json.NewDecoder(resp.Body).Decode(&ready); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != want || ready.Database != database {
			t.Fatalf("readiness during DB fault: status=%d response=%+v", resp.StatusCode, ready)
		}
	}
	readyStatus(http.StatusServiceUnavailable, "unreachable")

	admissionBody, err := json.Marshal(map[string]any{"environment": "staging", "input": input})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/workflows/"+m2RealWorkflow+"/runs", bytes.NewReader(admissionBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key.PlaintextKey)
	req.Header.Set("X-Organization-ID", orgID)
	req.Header.Set("Idempotency-Key", "db-outage-rejected")
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected admission to fail during DB outage, got %d", resp.StatusCode)
	}

	m2WaitFor(t, 5*time.Second, "heartbeat refused while database unreachable", func() (string, bool) {
		n := deniedHeartbeats.Load()
		return fmt.Sprintf("denied heartbeats=%d", n), n > 0
	})
	leaseExpiry := func() time.Time {
		t.Helper()
		var expiry time.Time
		if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
			return tx.QueryRow(ctx, "SELECT expires_at FROM task_leases WHERE attempt_id=$1::uuid", attempt).Scan(&expiry)
		}); err != nil {
			t.Fatal(err)
		}
		return expiry
	}
	before := leaseExpiry()
	m2WaitFor(t, worker.DefaultLeaseTTL+5*time.Second, "live Agent stopping the Node process without database access", func() (string, bool) {
		calls := m2ReadCalls(markerDir)
		return fmt.Sprintf("calls=%v agent=%s", calls, agentLogs.String()), m2CountPrefix(calls, "B-aborted "+attempt) == 1
	})
	if starts.Load() != 2 || m2CountPrefix(m2ReadCalls(markerDir), "B-done ") != 0 || !leaseExpiry().Equal(before) {
		t.Fatalf("database outage allowed execution or lease renewal: starts=%d calls=%v", starts.Load(), m2ReadCalls(markerDir))
	}
	select {
	case <-done:
		t.Fatal("Agent exited during the database outage")
	default:
	}

	// Keep PostgreSQL unreachable to the Agent through the durable expiry.
	// The runner stops at its earlier conservative boundary.
	m2WaitFor(t, 5*time.Second, "durable lease expiry during the outage", func() (string, bool) {
		var expired bool
		if err := tc.database.QueryRowContext(ctx, "SELECT clock_timestamp() >= $1::timestamptz", before).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("lease expiry=%s", before), expired
	})

	disconnected.Store(false)
	schedulerTick.Store(time.Now().UnixNano())
	readyStatus(http.StatusOK, "healthy")
	engine := execution.NewWorkerEngine(storage.NewPool(pool))
	m2WaitFor(t, 15*time.Second, "expired work reconciled after PostgreSQL reconnects", func() (string, bool) {
		if _, err := engine.ReconcileExpiredLeases(ctx, orgID); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.FireDueRetryTimers(ctx, orgID); err != nil {
			t.Fatal(err)
		}
		attempts := m2NodeAttempts(t, tc, orgID, run.ID, "node-b")
		if len(attempts) == 2 && strings.Contains(attempts[0], "=LOST=") && strings.Contains(attempts[1], "=RUNNING=") {
			return strings.Split(attempts[1], "=")[0], true
		}
		return fmt.Sprintf("attempts=%v agent=%s", attempts, agentLogs.String()), false
	})
	recovered := m2NodeAttempts(t, tc, orgID, run.ID, "node-b")
	replacement := strings.Split(recovered[1], "=")[0]
	if err := os.WriteFile(filepath.Join(markerDir, "b.release."+replacement), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	m2WaitFor(t, 15*time.Second, "run completion after the database returns", func() (string, bool) {
		snapshot := m2GetSnapshot(t, server.URL, run.ID, key.PlaintextKey, orgID)
		return string(snapshot.Status), snapshot.Status == "SUCCEEDED"
	})
	if calls := m2ReadCalls(markerDir); m2CountPrefix(calls, "B-done ") != 1 {
		t.Fatalf("expected only the recovered attempt to finish, calls=%v", calls)
	}
	t.Logf("database outage run=%s lost=%s replacement=%s deniedHeartbeats=%d", run.ID, attempt, replacement, deniedHeartbeats.Load())
}
