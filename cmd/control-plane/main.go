package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Ryanakml/Deadbolt/internal/artifacts"
	"github.com/Ryanakml/Deadbolt/internal/auth"
	"github.com/Ryanakml/Deadbolt/internal/controlplane"
	"github.com/Ryanakml/Deadbolt/internal/execution"
	"github.com/Ryanakml/Deadbolt/internal/gateway"
	"github.com/Ryanakml/Deadbolt/internal/outbox"
	"github.com/Ryanakml/Deadbolt/internal/scheduling"
	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/storage/migrator"
	"github.com/Ryanakml/Deadbolt/internal/telemetry"
	"github.com/Ryanakml/Deadbolt/internal/tenant"
	"github.com/Ryanakml/Deadbolt/internal/webhooks"
)

var (
	// Version is the semantic release version
	Version = "0.1.0"
	// CommitSHA is the exact git commit SHA, injected via -ldflags
	CommitSHA = "dev"
	// BuildTime is the ISO 8601 build timestamp, injected via -ldflags
	BuildTime = ""
	// ImageDigest is the immutable container image digest (@sha256:...), injected via -ldflags or env
	ImageDigest = ""
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "FATAL: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	logger := log.New(os.Stdout, "[DEADBOLT_CONTROL_PLANE] ", log.LstdFlags|log.Lmsgprefix)

	verifyWebhookKey := flag.Bool("verify-webhook-encryption-key", false, "Verify persisted webhook secrets with the configured wrapping key and exit")
	rewrapWebhookKey := flag.Bool("rewrap-webhook-encryption-key", false, "Re-encrypt persisted webhook secrets with the configured wrapping key during offline maintenance and exit")
	legacyWebhookKey := flag.Bool("from-legacy-webhook-key", false, "Use the former implicit key as the rewrap source")
	migrateFlag := flag.Bool("migrate", false, "Run database schema migrations and exit")
	prepareRecoveryFlag := flag.Bool("prepare-disaster-recovery", false, "Prepare disaster recovery holds with operator database authority and exit (Blueprint §27.3)")
	verifyRecoveryFlag := flag.Bool("verify-recovery-integrity", false, "Verify recovery integrity with operator database authority and exit")
	rpoGapRecoveryFlag := flag.Bool("recovery-rpo-gap", false, "Record RPO-gap request evidence with operator database authority and exit")
	resumeRecoveryFlag := flag.Bool("resume-recovery", false, "Transition recovery controls (READ_ONLY/RESUMING/ACTIVE) with operator database authority and exit")
	recoveryPointFlag := flag.String("recovery-point", os.Getenv("DEADBOLT_RECOVERY_POINT"), "Recovery point timestamp (RFC3339) for --prepare-disaster-recovery")
	incidentAtFlag := flag.String("incident-at", os.Getenv("DEADBOLT_INCIDENT_AT"), "Incident timestamp (RFC3339); defaults to now")
	incidentIDFlag := flag.String("incident-id", os.Getenv("DEADBOLT_INCIDENT_ID"), "Incident ID for --recovery-rpo-gap")
	rpoGapIDsFlag := flag.String("rpo-gap-ids", os.Getenv("DEADBOLT_RPO_GAP_IDS"), "Comma-separated absent-after-recovery-point request IDs")
	operatorNotesFlag := flag.String("operator-notes", os.Getenv("DEADBOLT_OPERATOR_NOTES"), "Operator notes recorded on the incident")
	resumeModeFlag := flag.String("resume-mode", os.Getenv("DEADBOLT_RESUME_MODE"), "Target mode for --resume-recovery: READ_ONLY, RESUMING, or ACTIVE")
	flag.Parse()

	if (*verifyWebhookKey && *rewrapWebhookKey) || (*legacyWebhookKey && !*rewrapWebhookKey) {
		return errors.New("select one webhook key operation; --from-legacy-webhook-key requires --rewrap-webhook-encryption-key")
	}
	if *verifyWebhookKey || *rewrapWebhookKey {
		return runWebhookKeyOperation(logger, *rewrapWebhookKey, *legacyWebhookKey)
	}

	if *migrateFlag || os.Getenv("DEADBOLT_RUN_MIGRATIONS") == "true" {
		return runMigrations(logger)
	}

	if *prepareRecoveryFlag {
		recoveryPoint, err := parseRecoveryPoint(*recoveryPointFlag)
		if err != nil {
			return err
		}
		incidentAt, err := parseIncidentAt(*incidentAtFlag)
		if err != nil {
			return err
		}
		return runRecoveryPrepare(logger, recoveryPoint, incidentAt, splitCSV(*rpoGapIDsFlag), *operatorNotesFlag)
	}

	if *verifyRecoveryFlag {
		return runRecoveryVerify(logger)
	}

	if *rpoGapRecoveryFlag {
		return runRecoveryRPOGap(logger, *incidentIDFlag, splitCSV(*rpoGapIDsFlag), *operatorNotesFlag)
	}

	if *resumeRecoveryFlag {
		return runRecoveryResume(logger, *resumeModeFlag)
	}

	runtimeMode := strings.ToLower(strings.TrimSpace(os.Getenv("RUNTIME_MODE")))
	if runtimeMode == "" {
		runtimeMode = auth.ModeHosted
	}

	listenAddr := strings.TrimSpace(os.Getenv("LISTEN_ADDR"))
	if listenAddr == "" {
		port := strings.TrimSpace(os.Getenv("PORT"))
		if port != "" {
			if runtimeMode == auth.ModeLocal {
				listenAddr = "127.0.0.1:" + port
			} else {
				listenAddr = ":" + port
			}
		} else {
			if runtimeMode == auth.ModeLocal {
				listenAddr = "127.0.0.1:8080"
			} else {
				listenAddr = ":8080"
			}
		}
	}

	// Determine listen host for loopback validation
	listenHost := listenAddr
	if h, _, err := net.SplitHostPort(listenAddr); err == nil {
		listenHost = h
	}

	cookieSecure := runtimeMode == auth.ModeHosted
	if val := os.Getenv("COOKIE_SECURE"); val != "" {
		if parsed, err := strconv.ParseBool(val); err == nil {
			cookieSecure = parsed
		}
	}

	devAuthEnabled := false
	if val := os.Getenv("DEV_AUTH_ENABLED"); val != "" {
		if parsed, err := strconv.ParseBool(val); err == nil {
			devAuthEnabled = parsed
		}
	}

	containerLocal := false
	if val := os.Getenv("DEADBOLT_CONTAINER_LOCAL"); val != "" {
		if parsed, err := strconv.ParseBool(val); err == nil {
			containerLocal = parsed
		}
	}

	var allowedOrigins []string
	if rawOrigins := os.Getenv("DEADBOLT_ALLOWED_ORIGINS"); rawOrigins != "" {
		for _, o := range strings.Split(rawOrigins, ",") {
			if trimmed := strings.TrimSpace(o); trimmed != "" {
				allowedOrigins = append(allowedOrigins, trimmed)
			}
		}
	}

	cfg := auth.Config{
		RuntimeMode:            runtimeMode,
		DevAuthEnabled:         devAuthEnabled,
		ContainerLocal:         containerLocal,
		DevKey:                 os.Getenv("DEADBOLT_DEV_KEY"),
		DevKeyPath:             os.Getenv("DEADBOLT_DEV_KEY_PATH"),
		CookieSecure:           cookieSecure,
		AllowedOrigins:         allowedOrigins,
		SessionIdleTimeout:     auth.DefaultSessionIdleTimeout,
		SessionAbsoluteTimeout: auth.DefaultSessionAbsoluteTimeout,
		OIDC: auth.OIDCConfig{
			Issuer:       os.Getenv("DEADBOLT_OIDC_ISSUER"),
			ClientID:     os.Getenv("DEADBOLT_OIDC_CLIENT_ID"),
			ClientSecret: os.Getenv("DEADBOLT_OIDC_CLIENT_SECRET"),
			RedirectURL:  os.Getenv("DEADBOLT_OIDC_REDIRECT_URL"),
			CLIClientID:  os.Getenv("DEADBOLT_OIDC_CLI_CLIENT_ID"),
		},
	}

	// Validate configuration boundaries according to Blueprint §22.2, §24.1 & §24.4
	if err := cfg.Validate(listenHost); err != nil {
		return fmt.Errorf("configuration validation failed: %w\n"+
			"Remediation:\n"+
			"  - Hosted mode (RUNTIME_MODE=hosted) strictly requires:\n"+
			"      COOKIE_SECURE=true\n"+
			"      DEV_AUTH_ENABLED=false (dev auth and development keys are barred in hosted mode)\n"+
			"      DEADBOLT_OIDC_ISSUER, DEADBOLT_OIDC_CLIENT_ID, and DEADBOLT_ALLOWED_ORIGINS configured\n"+
			"  - Local mode (RUNTIME_MODE=local) requires:\n"+
			"      LISTEN_ADDR bound strictly to loopback (127.0.0.1 or localhost), or DEADBOLT_CONTAINER_LOCAL=true in containers\n"+
			"      Valid DevKeyPath if configured", err)
	}

	dbURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dbURL == "" && runtimeMode == auth.ModeHosted {
		return errors.New("DATABASE_URL is required in hosted mode\n" +
			"Remediation: Configure DATABASE_URL=postgres://<user>:<password>@<host>:<port>/<dbname>?sslmode=...")
	}

	if runtimeMode == auth.ModeHosted {
		if _, err := webhooks.ConfiguredMasterKey(); err != nil {
			return fmt.Errorf("hosted mode requires DEADBOLT_WEBHOOK_ENCRYPTION_KEY: %w", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var pool *pgxpool.Pool
	if dbURL != "" {
		poolConfig, err := pgxpool.ParseConfig(dbURL)
		if err != nil {
			return fmt.Errorf("invalid DATABASE_URL: %w", err)
		}
		poolConfig.MaxConns = 25
		poolConfig.MinConns = 2
		poolConfig.MaxConnIdleTime = 5 * time.Minute

		p, err := pgxpool.NewWithConfig(ctx, poolConfig)
		if err != nil {
			return fmt.Errorf("failed to initialize database pool: %w", err)
		}
		pool = p
		defer pool.Close()
		logger.Printf("Database connection pool initialized.")
	}

	runtimeImageDigest := ImageDigest
	if envDigest := os.Getenv("DEADBOLT_IMAGE_DIGEST"); envDigest != "" {
		runtimeImageDigest = envDigest
	}

	versionInfo := gateway.VersionInfo{
		Version:     Version,
		CommitSHA:   CommitSHA,
		BuildTime:   BuildTime,
		ImageDigest: runtimeImageDigest,
		RuntimeMode: cfg.RuntimeMode,
	}

	// Wire NATS connectivity checker
	natsURL := os.Getenv("DEADBOLT_NATS_URL")
	if natsURL == "" {
		natsURL = os.Getenv("NATS_URL")
	}
	if natsURL == "" {
		if runtimeMode == auth.ModeLocal {
			natsURL = "127.0.0.1:4222"
		} else {
			natsURL = "nats:4222"
		}
	}
	natsChecker := gateway.NewTCPNATSChecker(natsURL)

	// Latest expected migration in M1 is 6 (00006_api_keys_lookup.sql)
	healthChecker := gateway.NewHealthChecker(versionInfo, pool, natsChecker, migrator.LatestSchemaVersion)

	// Wire active scheduler freshness ticker through authoritative reconciler sweeps (Blueprint §24.3 & §25.2)
	systemDBURL := strings.TrimSpace(os.Getenv("SYSTEM_DATABASE_URL"))
	if systemDBURL == "" {
		systemDBURL = strings.TrimSpace(os.Getenv("DEADBOLT_SYSTEM_DATABASE_URL"))
	}

	var systemPool *pgxpool.Pool
	if systemDBURL != "" {
		sysPoolConfig, err := pgxpool.ParseConfig(systemDBURL)
		if err != nil {
			logger.Printf("[SCHEDULER] Warning: invalid SYSTEM_DATABASE_URL: %v", err)
		} else {
			sysPoolConfig.MaxConns = 5
			sysPoolConfig.MinConns = 1
			sp, err := pgxpool.NewWithConfig(ctx, sysPoolConfig)
			if err != nil {
				logger.Printf("[SCHEDULER] Warning: failed to connect to system database pool: %v", err)
			} else {
				systemPool = sp
				defer systemPool.Close()
				logger.Printf("System database pool (deadbolt_system) initialized.")
			}
		}
	}

	reconcilerPool := systemPool
	if reconcilerPool == nil {
		reconcilerPool = pool
	}

	eventHub := execution.NewEventHub()
	var workerEngine *execution.WorkerEngine
	if pool != nil {
		workerEngine = execution.NewWorkerEngine(storage.NewPool(pool), eventHub)
	}

	// Ensure the artifact bucket exists when object storage is configured.
	// Best effort at boot: endpoints fail closed per request when the store
	// is unreachable, and the reconciler sweep retries collection later.
	if store, ok := artifacts.StoreFromEnv(); ok {
		bootCtx, bootCancel := context.WithTimeout(ctx, 30*time.Second)
		if err := store.EnsureBucket(bootCtx); err != nil {
			logger.Printf("[ARTIFACTS] Warning: artifact bucket not ready: %v", err)
		}
		bootCancel()
	} else {
		logger.Printf("[ARTIFACTS] Object storage unconfigured: artifact endpoints return 503 until DEADBOLT_ARTIFACTS_S3_* is set")
	}

	var reconciler *scheduling.Reconciler
	if reconcilerPool != nil {
		// Authoritative reconciler sweeps every 1 second per Blueprint §13.3
		reconciler = scheduling.NewReconciler(reconcilerPool, 1*time.Second, logger)
		// The system role may enumerate tenants, but deliberately has no direct
		// table DML privileges. Retention and lease recovery must execute through
		// the runtime pool so each write remains constrained by WithTenantTx(orgID) and RLS.
		if pool != nil {
			retentionService := execution.NewService(storage.NewPool(pool), nil)
			var projectObjects *artifacts.Service
			projectTenants := tenant.NewService(storage.NewPool(pool))
			if store, ok := artifacts.StoreFromEnv(); ok {
				projectObjects = artifacts.NewService(storage.NewPool(pool), store)
				if journal, ok := store.(tenant.ProjectDeletionJournal); ok {
					projectTenants.SetProjectDeletionJournal(journal)
				}
			}
			// The scheduler resolves environments itself, so it needs a tenant
			// service of its own rather than the nil one the retention path uses.
			scheduleEngine := scheduling.NewEngine(
				storage.NewPool(pool),
				execution.NewService(storage.NewPool(pool), tenant.NewService(storage.NewPool(pool))),
				tenant.NewService(storage.NewPool(pool)),
			)
			scheduleEngine.SetLogger(logger)
			reconciler.SetTenantSweep(func(ctx context.Context, orgID string) error {
				if workerEngine != nil {
					if _, err := workerEngine.FireDueDelayTimers(ctx, orgID); err != nil {
						return err
					}
					if _, err := workerEngine.ReconcileExpiredLeases(ctx, orgID); err != nil {
						return err
					}
					// Blueprint §16.3: expiry of a pending human decision is
					// settled on the same bounded pass as lease recovery. The
					// decision endpoint compares database time itself, so this
					// sweep is progression only, never the authority that
					// makes an expired approval invalid.
					if _, err := workerEngine.SweepExpiredApprovals(ctx, orgID); err != nil {
						return err
					}
				}
				// Blueprint §17: recurring occurrences are evaluated on the same
				// bounded pass. A schedule that is not due is a no-op, and the
				// unique (schedule, revision, due_at) identity means a
				// duplicated pass can never create a second run for a slot.
				//
				// Deliberately not returned as an error. The reconciler aborts
				// the whole tenant sweep on the first hook failure, so
				// propagating here would let one broken schedule stop delay
				// timers, lease recovery, and approval expiry for every tenant
				// behind it. A schedule that cannot be evaluated stays due and
				// is retried on the next pass.
				if _, err := scheduleEngine.EvaluateDue(ctx, orgID); err != nil {
					logger.Printf("[SCHEDULER] Schedule evaluation for %s failed: %v", orgID, err)
				}
				return nil
			})
			reconciler.SetSlowTenantSweep(func(ctx context.Context, orgID string) error {
				if workerEngine != nil {
					if _, err := workerEngine.ReconcileReadyWork(ctx, orgID); err != nil {
						return err
					}
				}
				if _, err := retentionService.PruneExpiredTaskLogs(ctx, orgID, 1000); err != nil {
					return err
				}
				if err := retentionService.PruneExpiredLifecycleRecords(ctx, orgID); err != nil {
					return err
				}
				if projectObjects != nil {
					if workerEngine != nil {
						if err := controlplane.SweepProjectDeletions(ctx, storage.NewPool(pool), projectTenants, workerEngine, projectObjects, orgID); err != nil {
							logger.Printf("[SCHEDULER] Project deletion for %s failed: %v", orgID, err)
						}
					}
					if _, err := projectObjects.CollectGarbage(ctx, orgID, 50, time.Now()); err != nil {
						return err
					}
				}
				return nil
			})
		} else {
			logger.Printf("[SCHEDULER] Task-log retention and lease recovery disabled: runtime database pool unavailable")
		}
		healthChecker.SetSchedulerTicker(reconciler.Ticker(), gateway.DefaultSchedulerTimeout)
		go func() {
			if err := reconciler.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Printf("[SCHEDULER] Reconciler loop terminated: %v", err)
			}
		}()
	}

	// Wire Outbox Dispatcher and NATS JetStream wake-up handling (Blueprint §11 & §19.1)
	outboxMetrics := outbox.NewMetrics(pool)
	if reconciler != nil {
		outboxMetrics.SetSchedulerHeartbeat(reconciler.Ticker())
		outboxMetrics.SetSchedulerSlowSweepStatus(reconciler.SlowSweepInFlight)
	}
	// Outbox sweeps cross tenant boundaries and therefore use the dedicated
	// system connection. The runtime role is intentionally tenant-scoped and
	// must not be able to invoke a cross-tenant dispatcher function.
	dispatchPool := systemPool
	if dispatchPool == nil {
		logger.Printf("[OUTBOX] System database pool unavailable; dispatcher disabled, PostgreSQL reconciliation remains active")
	}
	if dispatchPool != nil {
		publisher := outbox.NewJetStreamPublisherSlot()
		dispatcher := outbox.NewDispatcher(dispatchPool, publisher, outbox.DefaultConfig(), outboxMetrics, logger)
		go func() {
			if err := dispatcher.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Printf("[OUTBOX] Dispatcher loop terminated: %v", err)
			}
		}()
		defer dispatcher.Stop()

		manager := outbox.NewBrokerManager(natsURL, publisher, outbox.WakeupHandlerFunc(func(ctx context.Context, hint outbox.WakeupHintDTO) error {
			logger.Printf("[WAKEUP] Triggered DB scan for run %s (event %s)", hint.RunID, hint.EventID)
			if reconciler != nil {
				reconciler.Wake()
			}
			return nil
		}), logger, 2*time.Second)
		go func() {
			if err := manager.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Printf("[OUTBOX] Broker manager terminated: %v", err)
			}
		}()

		// Start Webhook Dispatcher (Blueprint §21, Issue #39)
		webhookDispatcher := webhooks.NewDispatcher(dispatchPool, webhooks.DefaultMasterKey(), webhooks.DefaultDispatcherConfig(), logger)
		go func() {
			if err := webhookDispatcher.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Printf("[WEBHOOKS] Dispatcher loop terminated: %v", err)
			}
		}()
		defer webhookDispatcher.Stop()
	}

	if endpoint := telemetry.Endpoint(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")); endpoint != "" {
		shutdownTelemetry, err := telemetry.Configure(ctx, endpoint)
		if err != nil {
			logger.Print("Telemetry exporter configuration failed")
		} else {
			defer func() {
				shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_ = shutdownTelemetry(shutdownCtx)
			}()
		}
	}

	mux := BuildMuxWithComponents(cfg, pool, healthChecker, outboxMetrics, logger, eventHub, workerEngine)

	server := &http.Server{
		Addr: listenAddr,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mux.ServeHTTP(w, r.WithContext(telemetry.Extract(r.Context(), r.Header)))
		}),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	serverErr := make(chan error, 1)
	go func() {
		logger.Printf("Starting Deadbolt Control Plane [%s] on %s (commit: %s, digest: %s)", runtimeMode, listenAddr, CommitSHA, runtimeImageDigest)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-serverErr:
		return fmt.Errorf("http server failed: %w", err)
	case sig := <-quit:
		logger.Printf("Received termination signal %s; starting graceful shutdown...", sig)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Printf("Server shutdown error: %v", err)
	}

	logger.Printf("Control plane shutdown cleanly completed.")
	return nil
}

// BuildMux wires all production routes onto a new http.ServeMux using the canonical constructor.
func BuildMux(cfg auth.Config, pool *pgxpool.Pool, healthChecker *gateway.HealthChecker, logger *log.Logger) *http.ServeMux {
	return controlplane.BuildMux(cfg, pool, healthChecker, logger)
}

// BuildMuxWithMetrics wires all production routes and attaches an optional outbox metrics collector.
func BuildMuxWithMetrics(cfg auth.Config, pool *pgxpool.Pool, healthChecker *gateway.HealthChecker, metrics *outbox.Metrics, logger *log.Logger) *http.ServeMux {
	return controlplane.BuildMuxWithMetrics(cfg, pool, healthChecker, metrics, logger)
}

// BuildMuxWithComponents wires all production routes with optional shared execution hub and worker engine.
func BuildMuxWithComponents(cfg auth.Config, pool *pgxpool.Pool, healthChecker *gateway.HealthChecker, metrics *outbox.Metrics, logger *log.Logger, hub *execution.EventHub, engine *execution.WorkerEngine) *http.ServeMux {
	return controlplane.BuildMuxWithComponents(cfg, pool, healthChecker, metrics, logger, hub, engine)
}

// runMigrations executes database schema migrations using DDL-capable migrator credentials
// and session-level advisory locking (Blueprint §26.3).
func runMigrations(logger *log.Logger) error {
	migratorDBURL := os.Getenv("MIGRATOR_DATABASE_URL")
	if migratorDBURL == "" {
		migratorDBURL = os.Getenv("DEADBOLT_MIGRATOR_DATABASE_URL")
	}
	if migratorDBURL == "" && strings.ToLower(strings.TrimSpace(os.Getenv("RUNTIME_MODE"))) == auth.ModeLocal {
		migratorDBURL = os.Getenv("DATABASE_URL")
	}
	if migratorDBURL == "" {
		return errors.New("MIGRATOR_DATABASE_URL is required for migration execution (DDL privileges)")
	}

	migrationsDir := os.Getenv("DEADBOLT_MIGRATIONS_DIR")
	if migrationsDir == "" {
		if _, err := os.Stat("/migrations"); err == nil {
			migrationsDir = "/migrations"
		} else {
			migrationsDir = "migrations"
		}
	}

	logger.Printf("Opening database connection with migrator credentials...")
	db, err := sql.Open("pgx", migratorDBURL)
	if err != nil {
		return fmt.Errorf("failed to open database for migrations: %w", err)
	}
	defer db.Close()

	runner := migrator.NewRunner(db, migrationsDir)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	logger.Printf("Executing forward schema migrations with advisory lock (%d) from %s...", migrator.MigrationAdvisoryLockID, migrationsDir)
	if err := runner.Up(ctx); err != nil {
		return fmt.Errorf("migration execution failed: %w", err)
	}

	logger.Printf("Database schema migrations successfully applied.")
	return nil
}
