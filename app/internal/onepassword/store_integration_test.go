package onepassword

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// The canonical pytest suite runs this against its provisioned, isolated
// warehouse schema. go test alone never guesses or uses a production URL.
func TestPostgresStoreIntegration(t *testing.T) {
	url := os.Getenv("PDW_ONEPASSWORD_TEST_DATABASE_URL")
	schema := os.Getenv("PDW_ONEPASSWORD_TEST_SCHEMA")
	if url == "" || schema == "" {
		t.Skip("exercised by tests/test_onepassword.py in uv run pytest")
	}
	if !strings.HasPrefix(schema, "pdw_test_") {
		t.Fatal("integration test requires an isolated test schema")
	}
	store, err := NewPostgresStore(url, "test-encryption-key-v1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	store.schema = schema
	store.relation = warehouse.QuoteIdent(schema) + `."onepassword_connections"`

	ctx := context.Background()
	if err := store.Update(ctx, "personal", func(c *record) error {
		c.ServiceAccountToken = "ops_integration_secret_token"
		c.Enabled = true
		c.Clients = []string{"codex"}
		c.AllowedVaults = []string{"Personal"}
		c.Status = "connected"
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var payload string
	if err := store.db.QueryRowContext(ctx, `SELECT payload FROM `+store.relation+` WHERE name='personal'`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(payload, "ops_integration_secret_token") {
		t.Fatal("plaintext 1Password service account token found in database")
	}

	// Secret rotation: open with new key + previous key, then reseal.
	rotated, err := NewPostgresStore(url, "test-encryption-key-v2", "test-encryption-key-v1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rotated.Close() }()
	rotated.schema = schema
	rotated.relation = store.relation

	resealed, err := rotated.ResealUnderCurrentSecret(ctx)
	if err != nil {
		t.Fatalf("ResealUnderCurrentSecret: %v", err)
	}
	if resealed != 1 {
		t.Fatalf("expected 1 resealed row, got %d", resealed)
	}

	// Drop previous key and verify row still opens cleanly.
	v2Only, err := NewPostgresStore(url, "test-encryption-key-v2")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v2Only.Close() }()
	v2Only.schema = schema
	v2Only.relation = store.relation

	list, err := v2Only.List(ctx)
	if err != nil {
		t.Fatalf("List after reseal: %v", err)
	}
	if len(list) != 1 || list[0].ServiceAccountToken != "ops_integration_secret_token" || list[0].Name != "personal" {
		t.Fatalf("unexpected records after reseal: %+v", list)
	}
}
