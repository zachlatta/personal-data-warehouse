package onepassword

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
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
	db, err := pgpool.Open(url, pgpool.PoolMCPProxy)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	store, err := NewPostgresStore(db, "test-encryption-key-v1")
	if err != nil {
		t.Fatal(err)
	}
	store.Schema = schema
	store.Relation = warehouse.QuoteIdent(schema) + `."onepassword_connections"`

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
	if err := store.DB.QueryRowContext(ctx, `SELECT payload FROM `+store.Relation+` WHERE name='personal'`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(payload, "ops_integration_secret_token") {
		t.Fatal("plaintext 1Password service account token found in database")
	}

	// The sealing key and the row format are a contract with the rows already
	// stored: this one was written by the release before sealedstore.
	if _, err := store.DB.ExecContext(ctx, `INSERT INTO `+store.Relation+` (name,payload) VALUES ('sealed-by-an-old-release',$1)`, "e82Jd/UMKWbD9nyXYUtes468x4uZ69Eco59e7CZnUsSkZdAf8LedG9SaC1XR6cKlRRF1+8keH8Q6jBikhB047XZfPPpQitKwaS/LOnrgyw4TAbB5WolMZV3Znkv1kZlC8utuj8zkRsyEwiHlRavL"); err != nil {
		t.Fatal(err)
	}
	if old, err := store.List(ctx); err != nil || len(old) != 2 || old[0].Name != "sealed-by-an-old-release" && old[1].Name != "sealed-by-an-old-release" || old[0].Version+old[1].Version != 8 {
		t.Fatalf("a row from an old release: %+v %v", old, err)
	}
	if _, err := store.DB.ExecContext(ctx, `DELETE FROM `+store.Relation+` WHERE name='sealed-by-an-old-release'`); err != nil {
		t.Fatal(err)
	}

	// Secret rotation: open with new key + previous key, then reseal.
	rotated, err := NewPostgresStore(db, "test-encryption-key-v2", "test-encryption-key-v1")
	if err != nil {
		t.Fatal(err)
	}
	rotated.Schema = schema
	rotated.Relation = store.Relation

	resealed, err := rotated.ResealUnderCurrentSecret(ctx)
	if err != nil {
		t.Fatalf("ResealUnderCurrentSecret: %v", err)
	}
	if resealed != 1 {
		t.Fatalf("expected 1 resealed row, got %d", resealed)
	}

	// Drop previous key and verify row still opens cleanly.
	v2Only, err := NewPostgresStore(db, "test-encryption-key-v2")
	if err != nil {
		t.Fatal(err)
	}
	v2Only.Schema = schema
	v2Only.Relation = store.Relation

	list, err := v2Only.List(ctx)
	if err != nil {
		t.Fatalf("List after reseal: %v", err)
	}
	if len(list) != 1 || list[0].ServiceAccountToken != "ops_integration_secret_token" || list[0].Name != "personal" {
		t.Fatalf("unexpected records after reseal: %+v", list)
	}
}
