package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Ryanakml/Deadbolt/internal/webhooks"
	"github.com/jackc/pgx/v5"
)

func runWebhookKeyOperation(logger *log.Logger, rewrap, legacy bool) error {
	key, err := webhooks.ConfiguredMasterKey()
	if err != nil {
		return fmt.Errorf("DEADBOLT_WEBHOOK_ENCRYPTION_KEY: %w", err)
	}
	var previousKey []byte
	if rewrap {
		previousValue := os.Getenv("DEADBOLT_PREVIOUS_WEBHOOK_ENCRYPTION_KEY")
		if legacy {
			if previousValue != "" {
				return errors.New("choose either --from-legacy-webhook-key or DEADBOLT_PREVIOUS_WEBHOOK_ENCRYPTION_KEY")
			}
			previousKey = webhooks.LegacyMasterKey()
		} else {
			previousKey, err = webhooks.ParseMasterKey(previousValue)
			if err != nil {
				return fmt.Errorf("DEADBOLT_PREVIOUS_WEBHOOK_ENCRYPTION_KEY: %w", err)
			}
		}
		if bytes.Equal(key, previousKey) {
			return errors.New("rewrap requires a new key distinct from the previous key")
		}
	}

	dbURL := os.Getenv("MIGRATOR_DATABASE_URL")
	if dbURL == "" {
		return errors.New("MIGRATOR_DATABASE_URL is required for webhook key operations")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	db, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		return errors.New("could not connect to the operator database for webhook key verification")
	}
	defer db.Close(ctx)

	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	if rewrap {
		options.AccessMode = pgx.ReadWrite
	}
	tx, err := db.BeginTx(ctx, options)
	if err != nil {
		return errors.New("could not start webhook key operation")
	}
	defer tx.Rollback(ctx)

	// Require a complete inventory. With a tenant-scoped role PostgreSQL
	// errors here instead of silently treating policy-hidden endpoints as absent.
	if _, err := tx.Exec(ctx, "SET LOCAL row_security = off"); err != nil {
		return errors.New("could not configure the webhook inventory transaction")
	}
	if rewrap {
		// The operator stops all serving slots first. The table lock also
		// fences writes from other DB connections for the whole rewrap.
		if _, err := tx.Exec(ctx, "LOCK TABLE public.webhook_endpoints IN SHARE ROW EXCLUSIVE MODE"); err != nil {
			return errors.New("could not lock webhook endpoints for offline rewrap")
		}
	}

	checked, changed, err := verifyWebhookCiphertexts(ctx, tx, key, previousKey)
	if err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("could not commit webhook key operation")
	}
	logger.Printf("Webhook encryption key verified: endpoints=%d rewrapped=%d", checked, changed)
	return nil
}

func verifyWebhookCiphertexts(ctx context.Context, tx pgx.Tx, key, previousKey []byte) (int, int, error) {
	type endpoint struct {
		ID       string
		Current  string
		Previous *string
	}
	var after *string
	var checked, changed int
	for {
		batch, err := tx.Query(ctx, `
			SELECT id::text, encrypted_secret, previous_encrypted_secret
			FROM public.webhook_endpoints
			WHERE ($1::uuid IS NULL OR id > $1::uuid)
			ORDER BY id LIMIT 200`, after)
		if err != nil {
			return 0, 0, errors.New("could not read the complete webhook endpoint inventory; check schema and operator privileges")
		}
		endpoints, err := pgx.CollectRows(batch, pgx.RowToStructByPos[endpoint])
		if err != nil {
			return 0, 0, errors.New("could not read the complete webhook endpoint inventory; check schema and operator privileges")
		}

		if len(endpoints) == 0 {
			return checked, changed, nil
		}
		for i := range endpoints {
			e := &endpoints[i]
			checked++
			currentChanged, err := verifyOrRewrapWebhookSecret(&e.Current, key, previousKey)
			if err != nil {
				return 0, 0, err
			}
			previousChanged, err := verifyOrRewrapWebhookSecret(e.Previous, key, previousKey)
			if err != nil {
				return 0, 0, err
			}
			if currentChanged || previousChanged {
				if _, err := tx.Exec(ctx, `
					UPDATE public.webhook_endpoints SET encrypted_secret = $1, previous_encrypted_secret = $2
					WHERE id = $3::uuid`, e.Current, e.Previous, e.ID); err != nil {
					return 0, 0, errors.New("could not persist webhook ciphertext during offline rewrap")
				}
				changed++
			}
		}
		after = &endpoints[len(endpoints)-1].ID
	}
}

func verifyOrRewrapWebhookSecret(ciphertext *string, key, previousKey []byte) (bool, error) {
	if ciphertext == nil {
		return false, nil
	}
	if _, err := webhooks.DecryptSecret(*ciphertext, key); err == nil {
		return false, nil
	}
	if previousKey == nil {
		return false, errors.New("persisted webhook secrets are incompatible with DEADBOLT_WEBHOOK_ENCRYPTION_KEY; use the offline webhook key rewrap procedure before promotion")
	}
	secret, err := webhooks.DecryptSecret(*ciphertext, previousKey)
	if err != nil {
		return false, errors.New("persisted webhook secrets could not be read with either supplied key; webhook rewrap aborted")
	}
	wrapped, err := webhooks.EncryptSecret(secret, key)
	if err != nil {
		return false, errors.New("could not re-encrypt webhook secret; webhook rewrap aborted")
	}
	*ciphertext = wrapped
	return true, nil
}
