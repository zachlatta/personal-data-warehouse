package server

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

type fakeSourceObservationStore struct {
	calls int
	last  sourceObservation
}

func (f *fakeSourceObservationStore) upsert(_ context.Context, obs sourceObservation) error {
	f.calls++
	f.last = obs
	return nil
}

func sourceObservationTestService(store *fakeSourceObservationStore) *sourceObservationIngestService {
	return &sourceObservationIngestService{
		store:    store,
		signer:   objectsTestSigner(),
		maxBytes: 4096,
		timeout:  time.Second,
		logger:   slog.Default(),
	}
}

func postSourceObservation(t *testing.T, svc *sourceObservationIngestService, target string, body []byte) int {
	t.Helper()
	rec := httptest.NewRecorder()
	svc.handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body)))
	return rec.Code
}

func TestSourceObservationIngestStoresASignedObservation(t *testing.T) {
	t.Parallel()
	store := &fakeSourceObservationStore{}
	svc := sourceObservationTestService(store)
	body, _ := json.Marshal(sourceObservation{
		Pipeline:         " apple_messages ",
		Scope:            " zach@example.com ",
		UpstreamNewestAt: "2025-01-15T12:34:56.7808Z",
		UpstreamNewestID: "p:0/ABC",
		Detail:           "chat.db newest message",
		ObservedAt:       "2026-11-11T12:00:00Z",
	})
	code := postSourceObservation(t, svc, signedIngestTarget(sourceObservationEndpoint, body, url.Values{}), body)
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if store.calls != 1 || store.last.Pipeline != "apple_messages" || store.last.Scope != "zach@example.com" {
		t.Fatalf("stored = %+v (calls %d)", store.last, store.calls)
	}
	if store.last.UpstreamNewestID != "p:0/ABC" {
		t.Fatalf("newest id = %q", store.last.UpstreamNewestID)
	}
}

func TestSourceObservationIngestRejectsBadInput(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"no scope":      `{"pipeline":"apple_messages","scope":""}`,
		"no pipeline":   `{"pipeline":" ","scope":"a"}`,
		"bad timestamp": `{"pipeline":"apple_messages","scope":"a","upstream_newest_at":"yesterday"}`,
	} {
		store := &fakeSourceObservationStore{}
		svc := sourceObservationTestService(store)
		raw := []byte(body)
		code := postSourceObservation(t, svc, signedIngestTarget(sourceObservationEndpoint, raw, url.Values{}), raw)
		if code != http.StatusBadRequest || store.calls != 0 {
			t.Fatalf("%s: status = %d, calls = %d", name, code, store.calls)
		}
	}
}

func TestSourceObservationIngestRejectsAnUnsignedPost(t *testing.T) {
	t.Parallel()
	store := &fakeSourceObservationStore{}
	svc := sourceObservationTestService(store)
	body := []byte(`{"pipeline":"apple_messages","scope":"a"}`)
	if code := postSourceObservation(t, svc, sourceObservationEndpoint, body); code != http.StatusForbidden || store.calls != 0 {
		t.Fatalf("status = %d, calls = %d", code, store.calls)
	}
}

func TestSourceObservationIngestStoresWhatCouldNotBeRead(t *testing.T) {
	t.Parallel()
	store := &fakeSourceObservationStore{}
	svc := sourceObservationTestService(store)
	long := strings.Repeat("x", 499) + "\u00e9 and more"
	body, _ := json.Marshal(sourceObservation{
		Pipeline: "browser_history", Scope: "owner@example.com/test-host", ReadError: long,
		ObservedAt: "2026-11-11T12:00:00Z",
	})
	if code := postSourceObservation(t, svc, signedIngestTarget(sourceObservationEndpoint, body, url.Values{}), body); code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if store.last.ReadError != strings.Repeat("x", 499) {
		t.Fatalf("read error = %q: want it cut before the split character", store.last.ReadError)
	}
}

// testdata/source_upstream_observations.ddl is the Python TableSpec, kept equal
// to it by tests/test_source_sla.py; the app's DDL must be that, line for line,
// because whichever side provisions first defines the table for both.
func TestSourceObservationDDLMatchesThePythonTableSpec(t *testing.T) {
	t.Parallel()
	golden, err := os.ReadFile("testdata/source_upstream_observations.ddl")
	if err != nil {
		t.Fatal(err)
	}
	want := strings.Split(strings.TrimSpace(string(golden)), "\n")
	ddl := sourceObservationDDL("ops", `"ops"."source_upstream_observations"`)
	create := ddl[1]
	body := create[strings.Index(create, "(")+1 : strings.LastIndex(create, ")")]
	var got []string
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSuffix(strings.TrimSpace(line), ",")
		if line != "" {
			got = append(got, line)
		}
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("app DDL drifted from the Python TableSpec:\n got: %q\nwant: %q", got, want)
	}
}

// Driven by tests/test_upload_heartbeat_store.py against a Python-provisioned
// pdw_test_* schema; go test alone never guesses a database.
func TestSourceObservationStoreIntegration(t *testing.T) {
	databaseURL := os.Getenv("PDW_HEARTBEAT_TEST_DATABASE_URL")
	schema := os.Getenv("PDW_HEARTBEAT_TEST_SCHEMA")
	if databaseURL == "" || schema == "" {
		t.Skip("exercised by tests/test_upload_heartbeat_store.py in uv run pytest")
	}
	if !strings.HasPrefix(schema, "pdw_test_") {
		t.Fatal("integration test requires an isolated test schema")
	}
	store, err := newSourceObservationStore(databaseURL, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.schema = schema
	store.relation = warehouse.QuoteIdent(schema) + `."source_upstream_observations"`
	ctx := context.Background()
	// The app deploys before the Python ensure path: it meets the old table.
	if _, err := store.db.ExecContext(ctx, `ALTER TABLE `+store.relation+` DROP COLUMN read_error`); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct{ at, readError, want string }{
		{"2026-11-11T12:00:00Z", "chrome: refused", "chrome: refused"},
		{"2026-11-11T11:00:00Z", "", "chrome: refused"}, // a replayed older look
		{"2026-11-11T12:15:00Z", "", ""},                // access granted
	} {
		if err := store.upsert(ctx, sourceObservation{
			Pipeline: "browser_history", Scope: "owner@example.com/test-host", ReadError: step.readError, ObservedAt: step.at,
		}); err != nil {
			t.Fatal(err)
		}
		var got string
		if err := store.db.QueryRowContext(ctx, `SELECT read_error FROM `+store.relation).Scan(&got); err != nil || got != step.want {
			t.Fatalf("after %s: read_error = %q (%v), want %q", step.at, got, err, step.want)
		}
	}
}
