package integration_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/storage"
	"github.com/Ryanakml/Deadbolt/internal/storage/testdb"
	"github.com/Ryanakml/Deadbolt/internal/tenant"
	"github.com/Ryanakml/Deadbolt/internal/webhooks"
)

func TestWebhookEncryptionKeyUpgradePreservesDelivery(t *testing.T) {
	ctx := context.Background()
	databaseName := "deadbolt_webhook_upgrade_" + strings.ReplaceAll(newUUID(t), "-", "")
	tc := setupOutboxTestContextNamed(t, databaseName)
	defer func() {
		tc.cleanup()
		admin, err := sql.Open("pgx", testdb.GetAdminDatabaseURL())
		if err != nil {
			t.Error(err)
			return
		}
		defer admin.Close()
		if _, err := admin.Exec("DROP DATABASE " + databaseName + " WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	}()

	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	keyHex := hex.EncodeToString(key)
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(t.TempDir(), "control-plane")
	commandOutput(t, repo, "go", "build", "-o", binary, "./cmd/control-plane")
	migratorURL := testdb.GetRoleDatabaseURL("deadbolt_migrator", databaseName)
	runKey := func(value, dbURL, want string, pass bool, args ...string) {
		t.Helper()
		cmd := exec.Command(binary, args...)
		cmd.Env = append(os.Environ(),
			"MIGRATOR_DATABASE_URL="+dbURL,
			"DEADBOLT_WEBHOOK_ENCRYPTION_KEY="+value,
			"DEADBOLT_PREVIOUS_WEBHOOK_ENCRYPTION_KEY=",
		)
		out, err := cmd.CombinedOutput()
		if (err == nil) != pass || !strings.Contains(string(out), want) || strings.Contains(string(out), value) {
			t.Fatalf("unexpected webhook key command result for %v: %v\n%s", args, err, out)
		}
	}
	run := func(dbURL, want string, pass bool, args ...string) {
		t.Helper()
		runKey(keyHex, dbURL, want, pass, args...)
	}
	const verify = "--verify-webhook-encryption-key"
	const rewrap = "--rewrap-webhook-encryption-key"
	run(migratorURL, "endpoints=0 rewrapped=0", true, verify)
	runKey(hex.EncodeToString(webhooks.LegacyMasterKey()), migratorURL, "the legacy development key cannot be used", false, verify)
	run(testdb.GetRoleDatabaseURL("deadbolt_runtime", databaseName), "could not read the complete webhook endpoint inventory", false, verify)

	t.Setenv("DEADBOLT_WEBHOOKS_ALLOW_INSECURE_HTTP_TESTING", "true")
	type receivedDelivery struct {
		body      []byte
		signature string
	}
	received := make(chan receivedDelivery, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		received <- receivedDelivery{body, r.Header.Get("X-Deadbolt-Signature")}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer receiver.Close()

	org, err := tc.tenantSvc.CreateOrganization(ctx, newUUID(t), "Webhook Upgrade")
	if err != nil {
		t.Fatal(err)
	}
	project, err := tc.tenantSvc.CreateProject(ctx, org.ID, "Webhook Upgrade")
	if err != nil {
		t.Fatal(err)
	}
	env, err := tc.tenantSvc.CreateEnvironment(ctx, org.ID, project.ID, tenant.EnvStaging, 2)
	if err != nil {
		t.Fatal(err)
	}

	legacy := webhooks.NewService(tc.storagePool, webhooks.LegacyMasterKey(), webhooks.DefaultSSRFConfig())
	audit := &tenant.AuditContext{ActorType: tenant.IdentityTypeMachine}
	endpoint, oldSecret, err := legacy.CreateEndpoint(ctx, org.ID, env.ID, receiver.URL, []string{"run.succeeded"}, audit)
	if err != nil {
		t.Fatal(err)
	}
	updated, signingSecret, err := legacy.UpdateEndpoint(ctx, org.ID, endpoint.ID, endpoint.Revision, nil, nil, nil, true, audit)
	if err != nil {
		t.Fatal(err)
	}
	eventID := newUUID(t)
	if err := tc.storagePool.WithTenantTx(ctx, org.ID, func(ctx context.Context, tx storage.Tx) error {
		return legacy.EnqueueDeliveryTx(ctx, tx, org.ID, env.ID, "run.succeeded", newUUID(t), eventID, time.Now(), map[string]any{"upgrade": true})
	}); err != nil {
		t.Fatal(err)
	}

	run(migratorURL, "persisted webhook secrets are incompatible", false, verify)
	var storedCurrent, storedPrevious string
	if err := tc.db.QueryRowContext(ctx, `
		SELECT encrypted_secret, previous_encrypted_secret FROM webhook_endpoints WHERE id = $1::uuid`, endpoint.ID).
		Scan(&storedCurrent, &storedPrevious); err != nil {
		t.Fatal(err)
	}
	if _, err := tc.db.ExecContext(ctx, `
		UPDATE webhook_endpoints SET previous_encrypted_secret = 'invalid-fixture-ciphertext' WHERE id = $1::uuid`, endpoint.ID); err != nil {
		t.Fatal(err)
	}
	run(migratorURL, "could not be read with either supplied key", false, rewrap, "--from-legacy-webhook-key")
	var afterFailedRewrap string
	if err := tc.db.QueryRowContext(ctx, "SELECT encrypted_secret FROM webhook_endpoints WHERE id = $1::uuid", endpoint.ID).
		Scan(&afterFailedRewrap); err != nil || afterFailedRewrap != storedCurrent {
		t.Fatal("failed rewrap changed the persisted current ciphertext")
	}
	if _, err := tc.db.ExecContext(ctx, `
		UPDATE webhook_endpoints SET previous_encrypted_secret = $1 WHERE id = $2::uuid`, storedPrevious, endpoint.ID); err != nil {
		t.Fatal(err)
	}
	run(migratorURL, "endpoints=1 rewrapped=1", true, rewrap, "--from-legacy-webhook-key")
	run(migratorURL, "endpoints=1 rewrapped=0", true, verify)
	run(migratorURL, "endpoints=1 rewrapped=0", true, rewrap, "--from-legacy-webhook-key")

	var current, previous, currentID, previousID string
	var revision int64
	if err := tc.db.QueryRowContext(ctx, `
		SELECT encrypted_secret, previous_encrypted_secret, signing_key_id, previous_signing_key_id, revision
		FROM webhook_endpoints WHERE id = $1::uuid`, endpoint.ID).
		Scan(&current, &previous, &currentID, &previousID, &revision); err != nil {
		t.Fatal(err)
	}
	if got, err := webhooks.DecryptSecret(current, key); err != nil || got != signingSecret {
		t.Fatal("rewrap changed the current signing secret")
	}
	if got, err := webhooks.DecryptSecret(previous, key); err != nil || got != oldSecret {
		t.Fatal("rewrap changed the previous signing secret")
	}
	if revision != updated.Revision || currentID != updated.SigningKeyID || previousID != endpoint.SigningKeyID {
		t.Fatal("rewrap changed the endpoint revision or signing key IDs")
	}

	dispatcher := webhooks.NewDispatcher(tc.pool, key, webhooks.DefaultDispatcherConfig(), nil)
	if dispatched, err := dispatcher.DispatchOnce(ctx); err != nil || dispatched != 1 {
		t.Fatalf("dispatch of existing delivery failed: count=%d err=%v", dispatched, err)
	}
	select {
	case delivery := <-received:
		if err := webhooks.VerifyHeader(signingSecret, delivery.body, delivery.signature, time.Minute); err != nil {
			t.Fatal("the existing receiver signing secret failed to verify the queued delivery")
		}
	default:
		t.Fatal("queued delivery did not reach the receiver")
	}
}
