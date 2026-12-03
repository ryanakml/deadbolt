package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestOperatorQueueMetrics(t *testing.T) {
	tc, server, orgID, envID, _ := setupWorkerIntegrationTest(t)
	defer tc.cleanup()
	defer server.Close()

	session, _ := enrollExecutionWorker(t, tc, server, orgID, envID, "operator-queue-metrics")
	const digest = "bundle-observability-metrics"
	deployment := seedRetryDeployment(t, tc, orgID, envID, digest, safeManifest(1, 1000, 30000))
	_, step := seedExecutionRun(t, tc, orgID, envID, deployment, "node-a")
	ctx := context.Background()
	system, err := pgxpool.New(ctx, tc.systemURL)
	if err != nil {
		t.Fatal(err)
	}
	defer system.Close()
	ages := func() (float64, float64) {
		t.Helper()
		var idle, workerless, hold, lease float64
		if err := system.QueryRow(ctx, "SELECT * FROM app.get_execution_metrics()").Scan(&idle, &workerless, &hold, &lease); err != nil {
			t.Fatal(err)
		}
		return idle, workerless
	}
	priorIdle, priorMissing := ages()
	// The integration database can contain fixtures from earlier tests. Make
	// this fixture older than the previous aggregate to identify its effect.
	older := max(priorIdle, priorMissing) + 600
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE run_steps SET eligible_at=clock_timestamp()-make_interval(secs=>$2) WHERE id=$1::uuid", step, older)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if idle, missing := ages(); idle >= older || missing < older {
		t.Fatalf("expected fixture in workerless queue, got idle=%f missing=%f", idle, missing)
	}

	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE worker_sessions SET last_poll_at=clock_timestamp(), advertised_slots=1 WHERE id=$1::uuid`, session.SessionID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO worker_deployments (session_id, organization_id, bundle_digest) VALUES ($1::uuid,$2::uuid,$3)`, session.SessionID, orgID, digest)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if idle, missing := ages(); idle < older || missing >= older {
		t.Fatalf("expected fixture in idle-worker queue, got idle=%f missing=%f", idle, missing)
	}

	res, err := http.Get(server.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range []string{"deadbolt_execution_metrics_available 1", "deadbolt_ready_without_worker_age_seconds "} {
		if res.StatusCode != http.StatusOK || !strings.Contains(string(body), metric) {
			t.Fatalf("metrics response did not expose %q", metric)
		}
	}
	if strings.Contains(string(body), orgID) || strings.Contains(string(body), step) {
		t.Fatal("metrics exposed a tenant or execution identifier")
	}
}

// TestOperatorTelemetryStack uses the Docker telemetry profile and PostgreSQL;
// the default integration suite can run independently of this optional stack.
func TestOperatorTelemetryStack(t *testing.T) {
	endpoint := os.Getenv("DEADBOLT_TEST_OTLP_URL")
	if endpoint == "" {
		t.Skip("set DEADBOLT_TEST_OTLP_URL to the isolated telemetry collector")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	shutdown, err := telemetry.Configure(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = shutdown(ctx) }()

	tc, api, orgID, envID, _ := setupWorkerIntegrationTest(t)
	defer tc.cleanup()
	defer api.Close()
	listenAddr := os.Getenv("DEADBOLT_TEST_METRICS_LISTEN")
	if listenAddr == "" {
		listenAddr = "127.0.0.1:18082"
	}
	metricsListener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		t.Fatal(err)
	}
	notifications := make(chan struct{}, 1)
	smokeMux := http.NewServeMux()
	smokeMux.Handle("GET /metrics", api.Config.Handler)
	smokeMux.HandleFunc("POST /notifications", func(w http.ResponseWriter, r *http.Request) {
		var notification struct {
			Status string `json:"status"`
			Alerts []struct {
				Status string            `json:"status"`
				Labels map[string]string `json:"labels"`
			} `json:"alerts"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&notification); err != nil {
			http.Error(w, "Invalid notification", http.StatusBadRequest)
			return
		}
		for _, alert := range notification.Alerts {
			if alert.Status == "firing" && alert.Labels["alertname"] == "DeadboltCompatibleWorkerMissing" && notification.Status == "firing" {
				select {
				case notifications <- struct{}{}:
				default:
				}
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	metrics := &http.Server{Handler: smokeMux, ReadHeaderTimeout: 3 * time.Second}
	defer metrics.Close()
	go func() { _ = metrics.Serve(metricsListener) }()

	session, _ := enrollExecutionWorker(t, tc, api, orgID, envID, "operator-telemetry")
	const digest = "bundle-operator-telemetry"
	deployment := seedRetryDeployment(t, tc, orgID, envID, digest, safeManifest(1, 1000, 30000))
	runID, _ := seedExecutionRun(t, tc, orgID, envID, deployment, "node-a")
	assignment := claimExecution(t, api, session, digest, "operator-telemetry-claim")
	startNode(t, api, session, assignment.AttemptID, assignment.OwnershipEpoch)
	completeWithError(t, api, session, assignment, "PROVIDER_FAILURE", false, "NOT_APPLIED", "")
	trace := strings.Split(assignment.TraceContext.Traceparent, "-")
	if len(trace) != 4 || trace[1] == strings.Repeat("0", 32) {
		t.Fatal("claim omitted W3C trace context")
	}
	if assignment.RunID != runID {
		t.Fatal("worker did not claim the seeded run")
	}

	workerlessDeployment := seedRetryDeployment(t, tc, orgID, envID, "bundle-telemetry-workerless", safeManifest(1, 1000, 30000))
	_, workerlessStep := seedExecutionRun(t, tc, orgID, envID, workerlessDeployment, "node-a")
	if err := tc.pool.WithTenantTx(ctx, orgID, func(ctx context.Context, tx storage.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE run_steps SET eligible_at=clock_timestamp()-interval '6 minutes' WHERE id=$1::uuid", workerlessStep)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	grafanaURL := os.Getenv("DEADBOLT_TEST_GRAFANA_URL")
	if grafanaURL == "" {
		grafanaURL = "http://127.0.0.1:3001"
	}
	password := os.Getenv("DEADBOLT_GRAFANA_PASSWORD")
	if password == "" {
		password = "admin"
	}
	client := &http.Client{Timeout: 3 * time.Second}
	check := func(source, queryURL, want string) {
		t.Helper()
		last := ""
		for ctx.Err() == nil {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, queryURL, nil)
			if err != nil {
				t.Fatal(err)
			}
			if source != "alertmanager" {
				req.SetBasicAuth("admin", password)
			}
			if res, err := client.Do(req); err == nil {
				body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
				res.Body.Close()
				if res.StatusCode == 200 && strings.Contains(string(body), want) {
					return
				}
				last = fmt.Sprintf("HTTP %d, %s", res.StatusCode, body)
			} else {
				last = err.Error()
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
		t.Fatalf("%s query did not return %q: %s", source, want, last)
	}
	grafanaProxy := grafanaURL + "/api/datasources/proxy/uid/deadbolt-"
	check("tempo", grafanaProxy+"tempo/api/traces/"+trace[1], "attempt.claimed")
	logQuery := url.QueryEscape(fmt.Sprintf(`{service_name="deadbolt-control-plane"} | trace_id="%s"`, trace[1]))
	check("loki", grafanaProxy+"loki/loki/api/v1/query_range?query="+logQuery, "attempt.claimed")
	query := url.QueryEscape("deadbolt_execution_metrics_available")
	check("prometheus", grafanaProxy+"prometheus/api/v1/query?query="+query, `"1"]`)
	check("alertmanager", "http://127.0.0.1:9093/api/v2/alerts", "DeadboltCompatibleWorkerMissing")
	select {
	case <-notifications:
	case <-ctx.Done():
		t.Fatal("Alertmanager did not deliver the firing alert to the operator webhook")
	}
}

func TestTelemetryOutageDoesNotBlockRun(t *testing.T) {
	tc, api, orgID, envID, _ := setupWorkerIntegrationTest(t)
	defer tc.cleanup()
	defer api.Close()

	// Reserve a loopback socket without accepting connections. Exporters can
	// connect but cannot obtain a response before their bounded deadline.
	unresponsive, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unresponsive.Close() })

	shutdown, err := telemetry.Configure(context.Background(), "http://"+unresponsive.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdown(ctx)
	})

	session, _ := enrollExecutionWorker(t, tc, api, orgID, envID, "telemetry-outage")
	const digest = "bundle-telemetry-outage"
	deployment := seedRetryDeployment(t, tc, orgID, envID, digest, safeManifest(1, 1000, 30000))
	runID, _ := seedExecutionRun(t, tc, orgID, envID, deployment, "node-a")
	for range 2048 {
		telemetry.Operation(context.Background(), "test.queue_pressure", runID, "", "", time.Now())
	}

	assignment := claimExecution(t, api, session, digest, "telemetry-outage-claim")
	startNode(t, api, session, assignment.AttemptID, assignment.OwnershipEpoch)
	completeWithError(t, api, session, assignment, "PROVIDER_FAILURE", false, "NOT_APPLIED", "")
	if err := tc.pool.WithTenantReadOnlyRepeatableReadTx(context.Background(), orgID, func(ctx context.Context, tx storage.Tx) error {
		var status string
		if err := tx.QueryRow(ctx, "SELECT status FROM runs WHERE id=$1::uuid", runID).Scan(&status); err != nil {
			return err
		}
		if status != "FAILED" {
			return fmt.Errorf("expected committed failure, got %s", status)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
