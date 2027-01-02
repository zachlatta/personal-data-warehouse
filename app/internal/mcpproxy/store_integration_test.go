package mcpproxy

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// The canonical pytest suite runs this against its provisioned, isolated
// warehouse schema. go test alone never guesses or uses a production URL.
func TestPostgresStoreIntegration(t *testing.T) {
	url := os.Getenv("PDW_PROXY_TEST_DATABASE_URL")
	schema := os.Getenv("PDW_PROXY_TEST_SCHEMA")
	if url == "" || schema == "" {
		t.Skip("exercised by tests/test_mcp_proxy.py in uv run pytest")
	}
	if !strings.HasPrefix(schema, "pdw_test_") {
		t.Fatal("integration test requires an isolated test schema")
	}
	store, err := NewPostgresStore(url, "test-encryption-key")
	if err != nil {
		t.Fatal(err)
	}
	defer store.DB.Close()
	store.Schema = schema
	store.Relation = warehouse.QuoteIdent(schema) + `."mcp_connections"`
	ctx := context.Background()
	if err := store.Update(ctx, "skills", func(c *record) error { c.Token.AccessToken = "stored-secret"; return nil }); err != nil {
		t.Fatal(err)
	}
	var payload string
	if err := store.DB.QueryRowContext(ctx, `SELECT payload FROM `+store.Relation+` WHERE name='skills'`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(payload, "stored-secret") {
		t.Fatal("plaintext credential in database")
	}

	// The sealing key and the row format are a contract with the rows already
	// stored: this one was written by the release before sealedstore.
	if _, err := store.DB.ExecContext(ctx, `INSERT INTO `+store.Relation+` (name,payload) VALUES ('sealed-by-an-old-release',$1)`, "IFIzcFTup8PEmIZFA6iyao04KbZtJOTDA1UZPDsfM8p6ztI1+WXIEJS9SLchVAC0QN2GIFoF3/CBQdynZuf6nRBPnrADJbk2RoxMentuLiG8OLunWm/Ryn9LjAG1XCLsl+eQ18vsG150Edr7xOjp"); err != nil {
		t.Fatal(err)
	}
	if old, err := store.List(ctx); err != nil || len(old) != 2 || old[0].Name != "sealed-by-an-old-release" && old[1].Name != "sealed-by-an-old-release" || old[0].Version+old[1].Version != 8 {
		t.Fatalf("a row from an old release: %+v %v", old, err)
	}
	if _, err := store.DB.ExecContext(ctx, `DELETE FROM `+store.Relation+` WHERE name='sealed-by-an-old-release'`); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewPostgresStore(url, "test-encryption-key")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.DB.Close()
	reopened.Schema = store.Schema
	reopened.Relation = store.Relation
	rows, err := reopened.List(ctx)
	if err != nil || len(rows) != 1 || rows[0].Token.AccessToken != "stored-secret" {
		t.Fatalf("restart: %+v %v", rows, err)
	}
	if err := store.Update(ctx, "skills", func(c *record) error { c.Token.AccessToken = "uncommitted"; return errors.New("rollback") }); err == nil {
		t.Fatal("rollback accepted")
	}
	rows, err = reopened.List(ctx)
	if err != nil || rows[0].Token.AccessToken != "stored-secret" {
		t.Fatal("failed mutation persisted")
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		// Two pools, as in two processes: one alone runs its updates in turn.
		writer := []*PostgresStore{store, reopened}[i%2]
		go func() {
			defer wg.Done()
			if err := writer.Update(ctx, "skills", func(c *record) error { c.Clients = append(c.Clients, "client"); return nil }); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	rows, err = store.List(ctx)
	if err != nil || len(rows[0].Clients) != 10 {
		t.Fatal("concurrent updates were lost")
	}

	// The status, when it changed and the redacted cause are readable beside
	// the sealed payload, for marts_ops.mcp_connection_health.
	if err := store.Update(ctx, "skills", func(c *record) error {
		c.Enabled = true
		setStatus(c, statusAuthorizationFailed)
		c.LastError = "token endpoint answered 400 invalid_grant"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var plainStatus, plainError string
	var changedAt time.Time
	if err := store.DB.QueryRowContext(ctx, `SELECT status, status_changed_at, last_error FROM `+store.Relation+` WHERE name='skills'`).Scan(&plainStatus, &changedAt, &plainError); err != nil {
		t.Fatal(err)
	}
	if plainStatus != "authorization_failed" || plainError != "token endpoint answered 400 invalid_grant" || time.Since(changedAt) > time.Minute {
		t.Fatalf("plain status = %q %v %q", plainStatus, changedAt, plainError)
	}
	// Disabled again, so the discovery sweep below leaves it alone.
	if err := store.Update(ctx, "skills", func(c *record) error { c.Enabled = false; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := store.DB.QueryRowContext(ctx, `SELECT status FROM `+store.Relation+` WHERE name='skills'`).Scan(&plainStatus); err != nil || plainStatus != "disabled" {
		t.Fatalf("plain status of a disabled connection = %q (%v)", plainStatus, err)
	}
	// A row written before the plain status columns existed has none, so the
	// health view showed a removed connection as an unknown one. The backfill
	// gives it the status its sealed payload holds, once.
	if err := store.Update(ctx, "retired", func(c *record) error { *c = record{Name: "retired", Deleted: true, Version: c.Version}; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB.ExecContext(ctx, `UPDATE `+store.Relation+` SET status='' WHERE name='retired'`); err != nil {
		t.Fatal(err)
	}
	if n, err := store.BackfillPlainStatus(ctx); err != nil || n != 1 {
		t.Fatalf("backfill = %d, %v; want 1", n, err)
	}
	if err := store.DB.QueryRowContext(ctx, `SELECT status FROM `+store.Relation+` WHERE name='retired'`).Scan(&plainStatus); err != nil || plainStatus != "deleted" {
		t.Fatalf("plain status of a removed connection = %q (%v)", plainStatus, err)
	}
	if n, err := store.BackfillPlainStatus(ctx); err != nil || n != 0 {
		t.Fatalf("second backfill = %d, %v; want 0", n, err)
	}
	if _, err := store.DB.ExecContext(ctx, `DELETE FROM `+store.Relation+` WHERE name='retired'`); err != nil {
		t.Fatal(err)
	}
	if rows, err = store.List(ctx); err != nil {
		t.Fatal(err)
	}
	versionBefore := rows[0].Version

	// A master secret rotation: the new secret current, the old one previous.
	rotated, err := NewPostgresStore(url, "rotated-encryption-key", "test-encryption-key")
	if err != nil {
		t.Fatal(err)
	}
	defer rotated.DB.Close()
	rotated.Schema, rotated.Relation = store.Schema, store.Relation
	if rows, err := rotated.List(ctx); err != nil || len(rows) != 1 {
		t.Fatalf("previous-secret rows unreadable during rotation: %+v %v", rows, err)
	}
	if n, err := rotated.ResealUnderCurrentSecret(ctx); err != nil || n != 1 {
		t.Fatalf("reseal = %d, %v; want 1", n, err)
	}
	if n, err := rotated.ResealUnderCurrentSecret(ctx); err != nil || n != 0 {
		t.Fatalf("second reseal = %d, %v; want 0", n, err)
	}
	after, err := NewPostgresStore(url, "rotated-encryption-key")
	if err != nil {
		t.Fatal(err)
	}
	defer after.DB.Close()
	after.Schema, after.Relation = store.Schema, store.Relation
	rows, err = after.List(ctx)
	if err != nil || len(rows) != 1 || rows[0].Token.AccessToken != "stored-secret" || len(rows[0].Clients) != 10 {
		t.Fatalf("after the previous secret is dropped: %+v %v", rows, err)
	}
	if rows[0].Version != versionBefore {
		t.Fatalf("re-encryption bumped the connection version %d -> %d", versionBefore, rows[0].Version)
	}
	testDiscoveryPreservesAdminVersion(t, after)
}
