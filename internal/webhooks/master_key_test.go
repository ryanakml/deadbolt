package webhooks

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func TestConfiguredMasterKeyRequiresExplicitValidKey(t *testing.T) {
	const variable = "DEADBOLT_WEBHOOK_ENCRYPTION_KEY"
	for _, value := range []string{"", "short", strings.Repeat("!", 64)} {
		t.Setenv(variable, value)
		if key, err := ConfiguredMasterKey(); key != nil || !errors.Is(err, ErrInvalidMasterKey) {
			t.Fatal("explicit key lookup accepted missing or invalid settings")
		}
		if len(DefaultMasterKey()) != 32 {
			t.Fatal("local development fallback is unusable")
		}
	}
	valid := make([]byte, 32)
	if _, err := rand.Read(valid); err != nil {
		t.Fatal(err)
	}
	t.Setenv(variable, hex.EncodeToString(valid))
	if key, err := ConfiguredMasterKey(); err != nil || !bytes.Equal(key, valid) {
		t.Fatal("explicit key lookup did not decode the configured key")
	}
}
