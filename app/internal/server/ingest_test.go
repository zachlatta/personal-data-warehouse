package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/objectstore"
	"github.com/zachlatta/personal-data-warehouse/app/internal/screenguard"
)

// capturingStore records the last PutFile/PutJSON input and returns a canned
// StoredObject. It lets the handler tests assert exactly what the handler hands
// the object store (object key, kind, app properties, body) without exercising
// Drive itself, which is covered in the objectstore package.
type capturingStore struct {
	lastFile      *objectstore.PutFileInput
	lastJSON      *objectstore.PutJSONInput
	lastResumable *objectstore.ResumableFileUploadInput
	resumableHit  *objectstore.StoredObject
}

func (c *capturingStore) Backend() string { return "google_drive" }
func (c *capturingStore) HasBlob(context.Context, string) (bool, error) {
	return false, objectstore.ErrNotImplemented
}
func (c *capturingStore) HasMetadata(context.Context, string) (bool, error) {
	return false, objectstore.ErrNotImplemented
}
func (c *capturingStore) HasObject(context.Context, string, string, string) (bool, error) {
	return false, objectstore.ErrNotImplemented
}
func (c *capturingStore) Presence(context.Context, string) (objectstore.ObjectPresence, error) {
	return objectstore.ObjectPresence{}, objectstore.ErrNotImplemented
}
func (c *capturingStore) PutFile(_ context.Context, in objectstore.PutFileInput) (objectstore.StoredObject, error) {
	c.lastFile = &in
	return objectstore.StoredObject{StorageBackend: "google_drive", StorageKey: in.ObjectKey, StorageFileID: "fid-file"}, nil
}
func (c *capturingStore) PutJSON(_ context.Context, in objectstore.PutJSONInput) (objectstore.StoredObject, error) {
	c.lastJSON = &in
	return objectstore.StoredObject{StorageBackend: "google_drive", StorageKey: in.ObjectKey, StorageFileID: "fid-json"}, nil
}
func (c *capturingStore) BeginResumableFileUpload(_ context.Context, in objectstore.ResumableFileUploadInput) (objectstore.ResumableFileUpload, error) {
	c.lastResumable = &in
	return objectstore.ResumableFileUpload{
		UploadURL: "https://www.googleapis.com/upload/drive/v3/files?upload_id=session-secret",
		Existing:  c.resumableHit,
	}, nil
}
func (c *capturingStore) GetObject(context.Context, objectstore.StoredObject) ([]byte, error) {
	return nil, objectstore.ErrNotImplemented
}
func (c *capturingStore) ObjectExists(context.Context, objectstore.StoredObject) (bool, error) {
	return false, objectstore.ErrNotImplemented
}
func (c *capturingStore) DeleteObject(context.Context, objectstore.StoredObject) error {
	return objectstore.ErrNotImplemented
}
func (c *capturingStore) GetMetadata(context.Context, objectstore.StoredObject) (objectstore.ObjectMetadata, error) {
	return objectstore.ObjectMetadata{}, objectstore.ErrNotImplemented
}
func (c *capturingStore) GetShareURL(context.Context, objectstore.StoredObject) (string, error) {
	return "", objectstore.ErrNotImplemented
}
func (c *capturingStore) ListObjects(context.Context, objectstore.ListQuery) ([]objectstore.ObjectListing, error) {
	return nil, objectstore.ErrNotImplemented
}
func (c *capturingStore) FindObject(context.Context, objectstore.ListQuery) (*objectstore.ObjectListing, error) {
	return nil, objectstore.ErrNotImplemented
}
func (c *capturingStore) MoveObject(context.Context, objectstore.StoredObject, string, map[string]string) (objectstore.StoredObject, error) {
	return objectstore.StoredObject{}, objectstore.ErrNotImplemented
}

// ingestTestService builds an ingestService wired to capturingStores for every
// source, bypassing config/Drive construction.
func ingestTestService() (*ingestService, map[string]*capturingStore) {
	stores := map[string]*capturingStore{}
	ifaceStores := map[string]objectstore.ObjectStore{}
	for slug := range ingestSourceDefs {
		cs := &capturingStore{}
		stores[slug] = cs
		ifaceStores[slug] = cs
	}
	artifacts := map[string]ingestArtifact{}
	for _, a := range ingestArtifacts() {
		artifacts[a.endpoint] = a
	}
	resumable := map[string]resumableFileArtifact{}
	for _, a := range resumableFileArtifacts() {
		resumable[a.endpoint] = a
	}
	svc := &ingestService{
		artifacts: artifacts,
		resumable: resumable,
		stores:    ifaceStores,
		signer:    objectsTestSigner(),
		maxBytes:  1024,
		now:       func() time.Time { return objectsTestNow },
		logger:    slog.Default(),
	}
	return svc, stores
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// signedIngestTarget builds a signed upload URL for the given endpoint, body,
// and extra domain query params.
func signedIngestTarget(endpoint string, body []byte, extra url.Values) string {
	sha := sha256Hex(body)
	exp := objectsTestNow.Add(time.Hour)
	q := url.Values{}
	for k, v := range extra {
		q[k] = v
	}
	q.Set("content_sha256", sha)
	q.Set("exp", strconv.FormatInt(exp.Unix(), 10))
	q.Set("sig", objectsTestSigner().SignObjectUpload(endpoint, sha, exp))
	return endpoint + "?" + q.Encode()
}

func postIngest(t *testing.T, svc *ingestService, target string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	return postIngestWithHeaders(t, svc, target, body, nil)
}

func postIngestWithHeaders(t *testing.T, svc *ingestService, target string, body []byte, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, target, bytesReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	svc.handler().ServeHTTP(rec, req)
	return rec
}

func bytesReader(b []byte) io.Reader {
	return &sliceReader{b: b}
}

type sliceReader struct {
	b   []byte
	pos int
}

func (s *sliceReader) Read(p []byte) (int, error) {
	if s.pos >= len(s.b) {
		return 0, io.EOF
	}
	n := copy(p, s.b[s.pos:])
	s.pos += n
	return n, nil
}

func TestIngestAgentSessionsBatchStoresExpectedObject(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := conversationTestBatch(`{"text":"hello"}`)
	exportedAt := "2026-06-19T12:34:56+00:00"
	target := signedIngestTarget("/ingest/agent-sessions/batch", body, url.Values{"exported_at": {exportedAt}})

	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["agent_sessions"].lastFile
	if put == nil {
		t.Fatal("expected PutFile to be called")
	}
	wantKey := "agent-sessions/inbox/batches/2026/06/20260619T123456Z-" + sha256Hex(body) + ".jsonl.gz"
	if put.ObjectKey != wantKey {
		t.Fatalf("object key = %q, want %q", put.ObjectKey, wantKey)
	}
	if put.Kind != "agent_sessions_export_batch" {
		t.Fatalf("kind = %q", put.Kind)
	}
	if put.ContentType != "application/gzip" {
		t.Fatalf("content type = %q", put.ContentType)
	}
	if string(put.Content) != string(body) {
		t.Fatalf("content = %q", put.Content)
	}
	if put.ContentSHA256 != sha256Hex(body) {
		t.Fatalf("content sha = %q", put.ContentSHA256)
	}
	if put.AppProperties["batch_sha256"] != sha256Hex(body) || put.AppProperties["exported_at"] != exportedAt {
		t.Fatalf("app properties = %v", put.AppProperties)
	}
	// Response echoes the stored reference.
	var resp ingestResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.StorageKey != wantKey || resp.StorageFileID != "fid-file" {
		t.Fatalf("response = %+v", resp)
	}
}

func TestIngestAppleContactsBatchStoresExpectedObject(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := []byte("gzipped-contact-batch")
	exportedAt := "2026-07-23T12:34:56+00:00"
	target := signedIngestTarget("/ingest/apple-contacts/batch", body, url.Values{"exported_at": {exportedAt}})

	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["apple_contacts"].lastFile
	if put == nil {
		t.Fatal("expected PutFile to be called")
	}
	wantKey := "apple-contacts/inbox/batches/2026/07/20260723T123456Z-" + sha256Hex(body) + ".jsonl.gz"
	if put.ObjectKey != wantKey {
		t.Fatalf("object key = %q, want %q", put.ObjectKey, wantKey)
	}
	if put.Kind != "apple_contact_export_batch" {
		t.Fatalf("kind = %q", put.Kind)
	}
}

func TestIngestBrowserHistoryBatchStoresExpectedObject(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := []byte("gzipped-visit-batch")
	exportedAt := "2026-10-14T12:34:56+00:00"
	target := signedIngestTarget("/ingest/browser-history/batch", body, url.Values{"exported_at": {exportedAt}})

	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["browser_history"].lastFile
	if put == nil {
		t.Fatal("expected PutFile to be called")
	}
	wantKey := "browser-history/inbox/batches/2026/10/20261014T123456Z-" + sha256Hex(body) + ".jsonl.gz"
	if put.ObjectKey != wantKey {
		t.Fatalf("object key = %q, want %q", put.ObjectKey, wantKey)
	}
	if put.Kind != "browser_history_export_batch" {
		t.Fatalf("kind = %q", put.Kind)
	}
}

func TestIngestXBatchStoresExpectedObject(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := []byte("gzipped-x-batch")
	exportedAt := "2026-11-27T12:34:56+00:00"
	target := signedIngestTarget("/ingest/x/batch", body, url.Values{"exported_at": {exportedAt}})

	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["x"].lastFile
	if put == nil {
		t.Fatal("expected PutFile to be called")
	}
	wantKey := "x/inbox/batches/2026/11/20261127T123456Z-" + sha256Hex(body) + ".jsonl.gz"
	if put.ObjectKey != wantKey {
		t.Fatalf("object key = %q, want %q", put.ObjectKey, wantKey)
	}
	if put.Kind != "x_export_batch" {
		t.Fatalf("kind = %q", put.Kind)
	}
}

func TestIngestAndroidNotificationsBatchStoresExpectedObject(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := []byte("gzipped-notification-batch")
	exportedAt := "2026-10-24T17:40:00+00:00"
	target := signedIngestTarget("/ingest/android-notifications/batch", body, url.Values{"exported_at": {exportedAt}})

	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["android_notifications"].lastFile
	if put == nil {
		t.Fatal("expected PutFile to be called")
	}
	wantKey := "android-notifications/inbox/batches/2026/10/20261024T174000Z-" + sha256Hex(body) + ".jsonl.gz"
	if put.ObjectKey != wantKey {
		t.Fatalf("object key = %q, want %q", put.ObjectKey, wantKey)
	}
	if put.Kind != "android_notification_export_batch" {
		t.Fatalf("kind = %q", put.Kind)
	}
}

func TestIngestAndroidMessagesBatchStoresExpectedObject(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := []byte("gzipped-message-batch")
	exportedAt := "2026-10-24T20:40:00+00:00"
	target := signedIngestTarget("/ingest/android-messages/batch", body, url.Values{"exported_at": {exportedAt}})

	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["android_messages"].lastFile
	if put == nil {
		t.Fatal("expected PutFile to be called")
	}
	wantKey := "android-messages/inbox/batches/2026/10/20261024T204000Z-" + sha256Hex(body) + ".jsonl.gz"
	if put.ObjectKey != wantKey {
		t.Fatalf("object key = %q, want %q", put.ObjectKey, wantKey)
	}
	if put.Kind != "android_message_export_batch" {
		t.Fatalf("kind = %q", put.Kind)
	}
}

func TestIngestAndroidScreenTimeBatchStoresExpectedObject(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := []byte("gzipped-screen-time-batch")
	exportedAt := "2026-10-24T22:40:00+00:00"
	target := signedIngestTarget("/ingest/android-screen-time/batch", body, url.Values{"exported_at": {exportedAt}})

	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["android_screen_time"].lastFile
	if put == nil {
		t.Fatal("expected PutFile to be called")
	}
	wantKey := "android-screen-time/inbox/batches/2026/10/20261024T224000Z-" + sha256Hex(body) + ".jsonl.gz"
	if put.ObjectKey != wantKey {
		t.Fatalf("object key = %q, want %q", put.ObjectKey, wantKey)
	}
	if put.Kind != "android_screen_time_export_batch" {
		t.Fatalf("kind = %q", put.Kind)
	}
}

func TestIngestOpenWhoopBatchStoresExpectedObject(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := []byte("gzipped-openwhoop-batch")
	exportedAt := "2026-11-29T23:10:00+00:00"
	target := signedIngestTarget("/ingest/openwhoop/batch", body, url.Values{"exported_at": {exportedAt}})

	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["openwhoop"].lastFile
	if put == nil {
		t.Fatal("expected PutFile to be called")
	}
	wantKey := "openwhoop/inbox/batches/2026/11/20261129T231000Z-" + sha256Hex(body) + ".jsonl.gz"
	if put.ObjectKey != wantKey {
		t.Fatalf("object key = %q, want %q", put.ObjectKey, wantKey)
	}
	if put.Kind != "openwhoop_export_batch" {
		t.Fatalf("kind = %q", put.Kind)
	}
}

func TestIngestRejectsBadSignature(t *testing.T) {
	t.Parallel()
	svc, _ := ingestTestService()
	body := []byte("x")
	target := signedIngestTarget("/ingest/agent-sessions/batch", body, url.Values{"exported_at": {"2026-06-19T00:00:00+00:00"}})
	target += "tampered"
	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestIngestRejectsBodyShaMismatch(t *testing.T) {
	t.Parallel()
	svc, _ := ingestTestService()
	body := []byte("original")
	target := signedIngestTarget("/ingest/agent-sessions/batch", body, url.Values{"exported_at": {"2026-06-19T00:00:00+00:00"}})
	rec := postIngest(t, svc, target, []byte("tampered-body")) // different bytes than signed sha
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
}

func TestIngestRejectsNonPost(t *testing.T) {
	t.Parallel()
	svc, _ := ingestTestService()
	rec := httptest.NewRecorder()
	svc.handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ingest/agent-sessions/batch", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestIngestUnknownEndpoint(t *testing.T) {
	t.Parallel()
	svc, _ := ingestTestService()
	body := []byte("x")
	target := signedIngestTarget("/ingest/nope/batch", body, nil)
	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestIngestRejectsOversizeBody(t *testing.T) {
	t.Parallel()
	svc, _ := ingestTestService()
	svc.maxBytes = 8
	body := []byte("this body is definitely longer than eight bytes")
	target := signedIngestTarget("/ingest/agent-sessions/batch", body, url.Values{"exported_at": {"2026-06-19T00:00:00+00:00"}})
	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestIngestAppleMessagesAttachmentKey(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	body := []byte("attachment-bytes")
	extra := url.Values{
		"attachment_guid": {"ABC/DEF guid"},
		"message_guid":    {"msg-1"},
		"content_type":    {"image/jpeg"},
		"created_at":      {"2025-03-04T10:00:00+00:00"},
		"filename":        {"photo.JPG"},
	}
	target := signedIngestTarget("/ingest/apple-messages/attachment", body, extra)
	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["apple_messages"].lastFile
	wantKey := "apple-messages/inbox/attachments/2025/03/2025-03-04-ABC-DEF-guid-" + sha256Hex(body) + ".JPG"
	if put.ObjectKey != wantKey {
		t.Fatalf("object key = %q, want %q", put.ObjectKey, wantKey)
	}
	if put.Kind != "apple_message_attachment" || put.ContentType != "image/jpeg" {
		t.Fatalf("kind/content type = %q/%q", put.Kind, put.ContentType)
	}
	if put.AppProperties["attachment_guid"] != "ABC/DEF guid" || put.AppProperties["message_guid"] != "msg-1" {
		t.Fatalf("app properties = %v", put.AppProperties)
	}
}

// fakeDriveDoer simulates just enough of the Drive REST API to drive a real
// GoogleDriveStore: folder lookups miss (forcing creation), object dedup
// queries are empty, and uploads are captured for assertion.
type fakeDriveDoer struct {
	uploadBody  string
	uploadCount int
}

func (f *fakeDriveDoer) Do(req *http.Request) (*http.Response, error) {
	body := ""
	if req.Body != nil {
		b, _ := io.ReadAll(req.Body)
		body = string(b)
	}
	q := req.URL.Query()
	switch {
	case req.Method == http.MethodGet && q.Get("alt") != "media": // list
		return driveJSON(`{"files":[]}`), nil
	case req.Method == http.MethodPost && contains(req.URL.Path, "/upload/"):
		f.uploadBody = body
		f.uploadCount++
		return driveJSON(`{"id":"uploaded-fid","webViewLink":"https://drive/uploaded"}`), nil
	case req.Method == http.MethodPost: // folder create
		return driveJSON(`{"id":"folder-id"}`), nil
	}
	return driveJSON(`{}`), nil
}

func driveJSON(body string) *http.Response {
	return &http.Response{StatusCode: 200, Body: io.NopCloser(stringsReader(body)), Header: make(http.Header)}
}

func stringsReader(s string) io.Reader { return bytesReader([]byte(s)) }

func contains(s, sub string) bool { return len(s) >= len(sub) && indexOf(s, sub) >= 0 }

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// TestIngestAgentSessionsBatchEndToEndDriveTags drives the handler into a real
// GoogleDriveStore and asserts the resulting Drive upload carries every pdw_*
// tag the Dagster agent_sessions reader queries by. If these drift, the reader
// silently stops seeing app-written batches.
func TestIngestAgentSessionsBatchEndToEndDriveTags(t *testing.T) {
	t.Parallel()
	fake := &fakeDriveDoer{}
	store, err := objectstore.BuildObjectStore(objectstore.GoogleDriveSpec(
		"root-folder", "agent_sessions", "agent_sessions_blob", "agent_sessions_export_batch", nil,
		objectstore.GoogleDriveConnection{HTTPClient: fake},
	))
	if err != nil {
		t.Fatalf("build store: %v", err)
	}
	svc, _ := ingestTestService()
	svc.stores["agent_sessions"] = store

	body := conversationTestBatch(`{"text":"hello"}`)
	exportedAt := "2026-06-19T12:34:56+00:00"
	target := signedIngestTarget("/ingest/agent-sessions/batch", body, url.Values{"exported_at": {exportedAt}})
	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	if fake.uploadCount != 1 {
		t.Fatalf("expected 1 upload, got %d", fake.uploadCount)
	}
	for _, want := range []string{
		`"pdw_source":"agent_sessions"`,
		`"pdw_kind":"agent_sessions_export_batch"`,
		`"pdw_stage":"inbox"`,
		`"pdw_root_folder_id":"root-folder"`,
		`"content_sha256":"` + sha256Hex(body) + `"`,
		`"batch_sha256":"` + sha256Hex(body) + `"`,
		`"exported_at":"2026-06-19T12:34:56+00:00"`,
		`"name":"20260619T123456Z-` + sha256Hex(body) + `.jsonl.gz"`,
		string(body),
	} {
		if !contains(fake.uploadBody, want) {
			t.Errorf("upload body missing %q", want)
		}
	}
}

func TestIngestVoiceMemosAudioAndMetadataKeys(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	audio := []byte("audio-bytes")
	audioSHA := sha256Hex(audio)
	// Audio: a resumable Drive session, never a raw body through the proxy.
	// recorded_at is wall-clock (no UTC shift), extension verbatim.
	startBody, _ := json.Marshal(map[string]any{
		"recorded_at":    "2025-07-15T09:00:00",
		"extension":      ".m4a",
		"content_type":   "audio/m4a",
		"content_sha256": audioSHA,
		"size_bytes":     len(audio),
	})
	target := signedIngestTarget("/ingest/voice-memos/audio/resumable", startBody, nil)
	rec := postIngest(t, svc, target, startBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("audio start status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["apple_voice_memos"].lastResumable
	wantAudioKey := "apple-voice-memos/inbox/2025/07/2025-07-15-" + audioSHA + ".m4a"
	if put.ObjectKey != wantAudioKey {
		t.Fatalf("audio key = %q, want %q", put.ObjectKey, wantAudioKey)
	}
	if put.Kind != "voice_memo_audio" || put.ContentType != "audio/m4a" ||
		put.ContentSHA256 != audioSHA || put.SizeBytes != int64(len(audio)) {
		t.Fatalf("audio put = %+v", put)
	}
	var started resumableFileResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &started); err != nil {
		t.Fatalf("decode start response: %v", err)
	}
	if started.Complete || started.UploadURL == "" || started.StorageKey != wantAudioKey ||
		started.ChunkSizeBytes < 256*1024 {
		t.Fatalf("start response = %+v", started)
	}

	// A photo's timestamp field is not a voice memo's: the request is refused
	// rather than keyed on an empty recorded_at.
	wrongField, _ := json.Marshal(map[string]any{
		"captured_at":    "2025-07-15T09:00:00",
		"extension":      ".m4a",
		"content_type":   "audio/m4a",
		"content_sha256": audioSHA,
		"size_bytes":     len(audio),
	})
	wrongTarget := signedIngestTarget("/ingest/voice-memos/audio/resumable", wrongField, nil)
	if bad := postIngest(t, svc, wrongTarget, wrongField); bad.Code != http.StatusBadRequest {
		t.Fatalf("wrong timestamp field status = %d, want 400", bad.Code)
	}

	// The raw-body route is gone: Traefik's 60s entrypoint read timeout cut
	// every recording that took longer than a minute to send.
	legacyTarget := signedIngestTarget("/ingest/voice-memos/audio", audio, url.Values{
		"recorded_at": {"2025-07-15T09:00:00"},
		"extension":   {".m4a"},
	})
	if old := postIngest(t, svc, legacyTarget, audio); old.Code != http.StatusNotFound {
		t.Fatalf("legacy audio route status = %d, want 404", old.Code)
	}

	// Metadata sidecar shares the audio's basename via audio_content_sha256.
	meta := []byte(`{"schema_version":1}`)
	target = signedIngestTarget("/ingest/voice-memos/metadata", meta, url.Values{
		"recorded_at":          {"2025-07-15T09:00:00"},
		"audio_content_sha256": {audioSHA},
	})
	if rec := postIngest(t, svc, target, meta); rec.Code != http.StatusOK {
		t.Fatalf("metadata status = %d, body %q", rec.Code, rec.Body.String())
	}
	pj := stores["apple_voice_memos"].lastJSON
	wantMetaKey := "apple-voice-memos/inbox/2025/07/2025-07-15-" + audioSHA + ".json"
	if pj.ObjectKey != wantMetaKey {
		t.Fatalf("metadata key = %q, want %q", pj.ObjectKey, wantMetaKey)
	}
	if pj.Kind != "voice_memo_metadata" || pj.SourceContentSHA256 != voiceMemoMetadataDedupSHA(audioSHA, time.Date(2025, 7, 15, 9, 0, 0, 0, time.UTC)) || pj.SkipExistingCheck {
		t.Fatalf("metadata put = %+v", pj)
	}
	if string(pj.Payload) != string(meta) {
		t.Fatalf("metadata payload = %q", pj.Payload)
	}
}

// The sidecar is deduped by (audio sha, recorded_at), not the audio sha alone:
// a re-run whose JSON differs only in uploaded_at must not duplicate it, but
// a sidecar correcting recorded_at (2026-10-16: the filename stamp had been
// read as UTC, 4-5 h early) must land, or the correction is silently dropped
// as a duplicate of the wrong one.
func TestVoiceMemoMetadataDedupsByAudioAndRecordedAt(t *testing.T) {
	t.Parallel()
	at := time.Date(2025, 6, 11, 0, 30, 40, 500000000, time.UTC)
	same := voiceMemoMetadataDedupSHA("abc", at)
	if same != voiceMemoMetadataDedupSHA("abc", at.In(time.FixedZone("EDT", -4*3600))) {
		t.Fatal("the same instant in another zone must dedup")
	}
	if same == voiceMemoMetadataDedupSHA("abc", at.Add(4*time.Hour)) {
		t.Fatal("a corrected recorded_at must not dedup onto the old sidecar")
	}
	if same == voiceMemoMetadataDedupSHA("abd", at) || len(same) != 64 {
		t.Fatalf("dedup sha = %q", same)
	}
}

// A stored sidecar wakes the resident landing worker, so a memo is ingested
// and transcribed in seconds instead of at the next 60 s sensor tick.
func TestVoiceMemoMetadataNotifiesTheLandingWorker(t *testing.T) {
	t.Parallel()
	svc, _ := ingestTestService()
	var notified []string
	svc.notify = func(_ context.Context, channel, payload string) error {
		notified = append(notified, channel+"|"+payload)
		return nil
	}
	meta := []byte(`{"schema_version":1}`)
	target := signedIngestTarget("/ingest/voice-memos/metadata", meta, url.Values{
		"recorded_at":          {"2025-06-11T00:30:40+00:00"},
		"audio_content_sha256": {"abc"},
	})
	if rec := postIngest(t, svc, target, meta); rec.Code != http.StatusOK {
		t.Fatalf("metadata status = %d, body %q", rec.Code, rec.Body.String())
	}
	if len(notified) != 1 || !strings.HasPrefix(notified[0], voiceMemoLandingChannel+"|") {
		t.Fatalf("notifications = %v", notified)
	}

	other := []byte(`{"schema_version":1}`)
	otherTarget := signedIngestTarget("/ingest/photos/metadata", other, url.Values{
		"captured_at":           {"2026-06-01T14:30:00"},
		"file_content_sha256":   {"f"},
		"metadata_dedup_sha256": {"d"},
	})
	if rec := postIngest(t, svc, otherTarget, other); rec.Code != http.StatusOK {
		t.Fatalf("photo metadata status = %d", rec.Code)
	}
	if len(notified) != 1 {
		t.Fatalf("only voice memos wake the voice worker: %v", notified)
	}
}

// The notification only removes a wait; the sidecar is already stored and the
// sensor will find it, so a failed NOTIFY must not fail the upload (which the
// client would retry, re-sending the audio).
func TestAFailedLandingNotificationDoesNotFailTheUpload(t *testing.T) {
	t.Parallel()
	svc, _ := ingestTestService()
	svc.notify = func(context.Context, string, string) error { return errors.New("database down") }
	meta := []byte(`{"schema_version":1}`)
	target := signedIngestTarget("/ingest/voice-memos/metadata", meta, url.Values{
		"recorded_at":          {"2025-06-11T00:30:40+00:00"},
		"audio_content_sha256": {"abc"},
	})
	if rec := postIngest(t, svc, target, meta); rec.Code != http.StatusOK {
		t.Fatalf("metadata status = %d, body %q", rec.Code, rec.Body.String())
	}
}

// Google Recorder on the Pixel: the phone's own uploader sends each finished
// recording as a resumable audio session plus a JSON sidecar, filed under
// google-recorder/inbox in the recorder source's store, and the sidecar wakes
// the voice landing worker exactly as a Mac memo's does.
func TestIngestGoogleRecorderAudioAndMetadataKeys(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	var notified []string
	svc.notify = func(_ context.Context, channel, payload string) error {
		notified = append(notified, channel)
		return nil
	}
	audio := []byte("pixel-audio")
	audioSHA := sha256Hex(audio)
	startBody, _ := json.Marshal(map[string]any{
		"recorded_at":    "2025-01-15T18:23:45.500Z",
		"extension":      ".m4a",
		"content_type":   "audio/mp4",
		"content_sha256": audioSHA,
		"size_bytes":     len(audio),
	})
	target := signedIngestTarget("/ingest/google-recorder/audio/resumable", startBody, nil)
	rec := postIngest(t, svc, target, startBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("audio start status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["google_recorder"].lastResumable
	wantAudioKey := "google-recorder/inbox/2025/01/2025-01-15-" + audioSHA + ".m4a"
	if put.ObjectKey != wantAudioKey || put.Kind != "google_recorder_audio" || put.ContentType != "audio/mp4" {
		t.Fatalf("audio put = %+v", put)
	}
	if stores["apple_voice_memos"].lastResumable != nil {
		t.Fatal("a Pixel recording must not land in the Apple Voice Memos store")
	}

	meta := []byte(`{"schema_version":1,"source":"google_recorder"}`)
	dedup := strings.Repeat("d", 64)
	target = signedIngestTarget("/ingest/google-recorder/metadata", meta, url.Values{
		"recorded_at":           {"2025-01-15T18:23:45.500Z"},
		"audio_content_sha256":  {audioSHA},
		"metadata_dedup_sha256": {dedup},
	})
	if rec := postIngest(t, svc, target, meta); rec.Code != http.StatusOK {
		t.Fatalf("metadata status = %d, body %q", rec.Code, rec.Body.String())
	}
	pj := stores["google_recorder"].lastJSON
	wantMetaKey := "google-recorder/inbox/2025/01/2025-01-15-" + audioSHA + ".json"
	if pj.ObjectKey != wantMetaKey || pj.Kind != "google_recorder_metadata" {
		t.Fatalf("metadata put = %+v", pj)
	}
	// Deduped by the client's hash of the sidecar without its upload time, so
	// a rename in Recorder (same audio, new title) lands as a new sidecar while
	// a re-send of an unchanged one does not.
	if pj.SourceContentSHA256 != dedup {
		t.Fatalf("metadata dedup = %q, want %q", pj.SourceContentSHA256, dedup)
	}
	if len(notified) != 1 || notified[0] != voiceMemoLandingChannel {
		t.Fatalf("notifications = %v", notified)
	}

	for name, params := range map[string]url.Values{
		"no dedup sha": {"recorded_at": {"2025-01-15T18:23:45Z"}, "audio_content_sha256": {audioSHA}},
		"bad dedup sha": {"recorded_at": {"2025-01-15T18:23:45Z"}, "audio_content_sha256": {audioSHA},
			"metadata_dedup_sha256": {"../x"}},
		"no audio sha": {"recorded_at": {"2025-01-15T18:23:45Z"}, "metadata_dedup_sha256": {dedup}},
	} {
		bad := signedIngestTarget("/ingest/google-recorder/metadata", meta, params)
		if rec := postIngest(t, svc, bad, meta); rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", name, rec.Code)
		}
	}
}

func TestIngestPhotosResumableFileAndMetadataKeys(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	photo := []byte("heic-bytes")
	photoSHA := sha256Hex(photo)
	startBody, _ := json.Marshal(map[string]any{
		"captured_at":    "2026-06-01T14:30:00",
		"extension":      ".heic",
		"content_type":   "image/heic",
		"content_sha256": photoSHA,
		"size_bytes":     len(photo),
	})
	target := signedIngestTarget("/ingest/photos/file/resumable", startBody, nil)
	rec := postIngest(t, svc, target, startBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("file start status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["photos"].lastResumable
	wantFileKey := "photos/inbox/2026/06/2026-06-01-" + photoSHA + ".heic"
	if put.ObjectKey != wantFileKey {
		t.Fatalf("file key = %q, want %q", put.ObjectKey, wantFileKey)
	}
	if put.Kind != "photo_file" || put.ContentType != "image/heic" ||
		put.ContentSHA256 != photoSHA || put.SizeBytes != int64(len(photo)) {
		t.Fatalf("file put = %+v", put)
	}
	var started resumableFileResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &started); err != nil {
		t.Fatalf("decode start response: %v", err)
	}
	if started.Complete || started.UploadURL == "" || started.StorageKey != wantFileKey ||
		started.ChunkSizeBytes < 256*1024 {
		t.Fatalf("start response = %+v", started)
	}

	// Metadata envelope: deduped by the PROVENANCE sha, not the file sha, so
	// the same bytes arriving from a second photo source keep both envelopes.
	meta := []byte(`{"schema_version":1,"source":"apple_photos"}`)
	dedupSHA := sha256Hex([]byte("apple_photos|z@x.test|UUID-1|original|" + photoSHA))
	target = signedIngestTarget("/ingest/photos/metadata", meta, url.Values{
		"captured_at":           {"2026-06-01T14:30:00"},
		"file_content_sha256":   {photoSHA},
		"metadata_dedup_sha256": {dedupSHA},
	})
	if rec := postIngest(t, svc, target, meta); rec.Code != http.StatusOK {
		t.Fatalf("metadata status = %d, body %q", rec.Code, rec.Body.String())
	}
	pj := stores["photos"].lastJSON
	wantMetaKey := "photos/inbox/2026/06/2026-06-01-" + dedupSHA + ".json"
	if pj.ObjectKey != wantMetaKey {
		t.Fatalf("metadata key = %q, want %q", pj.ObjectKey, wantMetaKey)
	}
	if pj.Kind != "photo_metadata" || pj.SourceContentSHA256 != dedupSHA || pj.SkipExistingCheck {
		t.Fatalf("metadata put = %+v", pj)
	}
	if pj.AppProperties["file_content_sha256"] != photoSHA {
		t.Fatalf("metadata app properties = %+v, want file_content_sha256 %q", pj.AppProperties, photoSHA)
	}
	if string(pj.Payload) != string(meta) {
		t.Fatalf("metadata payload = %q", pj.Payload)
	}
}

// A screenshot joins the photo pipeline through the screen guard: its original
// bytes are stored where a photo's are, or not at all.
func TestIngestScreenshotIsStoredOnlyOnceTheGuardClearsIt(t *testing.T) {
	t.Parallel()
	const endpoint = "/ingest/photos/screenshot"
	body := []byte("png-bytes")
	params := url.Values{"captured_at": {"2026-05-20T18:41:43"}, "extension": {".png"}, "content_type": {"image/png"}}
	post := func(guard screenImageGuard, params url.Values, headers map[string]string) (*httptest.ResponseRecorder, *capturingStore) {
		svc, stores := ingestTestService()
		svc.guard = guard
		return postIngestWithHeaders(t, svc, signedIngestTarget(endpoint, body, params), body, headers), stores["photos"]
	}
	rec, store := post(&fakeScreenGuard{}, params, nil)
	if rec.Code != http.StatusOK || store.lastFile == nil {
		t.Fatalf("status = %d, %s", rec.Code, rec.Body.String())
	}
	if put := store.lastFile; put.ObjectKey != "photos/inbox/2026/05/2026-05-20-"+sha256Hex(body)+".png" ||
		put.Kind != "photo_file" || put.ContentType != "image/png" || !bytes.Equal(put.Content, body) {
		t.Fatalf("put = %+v", put)
	}
	// New client advertising withheld support receives HTTP 200 with reasons.
	rec, store = post(&fakeScreenGuard{kinds: []screenguard.Kind{screenguard.LoginCode}}, params, withheldSupportHeaders)
	if want := `{"reasons":["login code"],"withheld":true}`; rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != want || store.lastFile != nil {
		t.Fatalf("a secret (new client): status = %d, %s, put = %+v", rec.Code, rec.Body.String(), store.lastFile)
	}
	// Old client without withheld support receives non-retryable HTTP 422, nothing stored, no reasons/secrets.
	for name, headers := range map[string]map[string]string{
		"missing header":     nil,
		"unsupported header": {ingestclient.WithheldSupportHeader: "0"},
	} {
		rec, store = post(&fakeScreenGuard{kinds: []screenguard.Kind{screenguard.LoginCode}}, params, headers)
		if rec.Code != http.StatusUnprocessableEntity || store.lastFile != nil {
			t.Fatalf("%s: status = %d, body = %q, put = %+v", name, rec.Code, rec.Body.String(), store.lastFile)
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: decode body: %v", name, err)
		}
		if _, hasErr := resp["error"].(string); !hasErr {
			t.Fatalf("%s: missing error field: %v", name, resp)
		}
		if _, hasWithheld := resp["withheld"]; hasWithheld {
			t.Fatalf("%s: 422 must not include withheld: %v", name, resp)
		}
		if _, hasReasons := resp["reasons"]; hasReasons || strings.Contains(rec.Body.String(), "login code") {
			t.Fatalf("%s: 422 must not include reasons: %s", name, rec.Body.String())
		}
	}
	for name, guard := range map[string]screenImageGuard{"no guard": nil, "a failing guard": &fakeScreenGuard{err: errors.New("exec failed")}} {
		if rec, store = post(guard, params, withheldSupportHeaders); rec.Code != http.StatusServiceUnavailable || store.lastFile != nil {
			t.Fatalf("%s: status = %d, put = %+v", name, rec.Code, store.lastFile)
		}
	}
	for _, bad := range []url.Values{
		{"captured_at": {"yesterday"}, "extension": {".png"}, "content_type": {"image/png"}},
		{"captured_at": {"2026-05-20T18:41:43"}, "extension": {"/../x"}, "content_type": {"image/png"}},
		{"captured_at": {"2026-05-20T18:41:43"}, "extension": {".mov"}, "content_type": {"video/quicktime"}},
	} {
		if rec, store = post(&fakeScreenGuard{}, bad, withheldSupportHeaders); rec.Code != http.StatusBadRequest || store.lastFile != nil {
			t.Fatalf("%v: status = %d, put = %+v", bad, rec.Code, store.lastFile)
		}
	}
}

func TestIngestPhotosResumableReturnsExistingAndRemovesLegacyRoute(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	stores["photos"].resumableHit = &objectstore.StoredObject{
		StorageBackend: "google_drive",
		StorageKey:     "photos/inbox/existing.heic",
		StorageFileID:  "existing-id",
		StorageURL:     "https://drive/existing",
	}
	body, _ := json.Marshal(map[string]any{
		"captured_at":    "2026-06-01T14:30:00",
		"extension":      ".heic",
		"content_type":   "image/heic",
		"content_sha256": strings.Repeat("a", 64),
		"size_bytes":     123,
	})
	target := signedIngestTarget("/ingest/photos/file/resumable", body, nil)
	rec := postIngest(t, svc, target, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	var response resumableFileResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !response.Complete || response.StorageFileID != "existing-id" || response.UploadURL != "" {
		t.Fatalf("response = %+v", response)
	}

	legacy := []byte("legacy-photo-body")
	legacyTarget := signedIngestTarget("/ingest/photos/file", legacy, url.Values{
		"captured_at": {"2026-06-01T14:30:00"},
	})
	if old := postIngest(t, svc, legacyTarget, legacy); old.Code != http.StatusNotFound {
		t.Fatalf("legacy route status = %d, want 404", old.Code)
	}
}

func TestIngestManualFinanceFileAndMetadataKeys(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	doc := []byte("%PDF-1.7 statement bytes")
	docSHA := sha256Hex(doc)
	// File blob: account-keyed folder segment (sanitized), content-addressed name.
	target := signedIngestTarget("/ingest/manual-finance/file", doc, url.Values{
		"modified_at":    {"2026-06-30T10:00:00"},
		"account_folder": {"Acme-Checking-0001"},
		"extension":      {".pdf"},
		"content_type":   {"application/pdf"},
	})
	if rec := postIngest(t, svc, target, doc); rec.Code != http.StatusOK {
		t.Fatalf("file status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["manual_finance"].lastFile
	wantFileKey := "manual-finance/inbox/acme-checking-0001/2026-06-30-" + docSHA + ".pdf"
	if put.ObjectKey != wantFileKey {
		t.Fatalf("file key = %q, want %q", put.ObjectKey, wantFileKey)
	}
	if put.Kind != "manual_finance_document" || put.SkipExistingCheck || put.ContentType != "application/pdf" {
		t.Fatalf("file put = %+v", put)
	}

	// Metadata envelope: provenance-sha dedup (photos pattern); a missing or
	// unsafe account_folder falls back to "unsorted".
	meta := []byte(`{"schema_version":1,"source":"manual_finance"}`)
	dedupSHA := sha256Hex([]byte("manual|z@x.test|" + docSHA + "|" + docSHA))
	target = signedIngestTarget("/ingest/manual-finance/metadata", meta, url.Values{
		"modified_at":           {"2026-06-30T10:00:00"},
		"file_content_sha256":   {docSHA},
		"metadata_dedup_sha256": {dedupSHA},
	})
	if rec := postIngest(t, svc, target, meta); rec.Code != http.StatusOK {
		t.Fatalf("metadata status = %d, body %q", rec.Code, rec.Body.String())
	}
	pj := stores["manual_finance"].lastJSON
	wantMetaKey := "manual-finance/inbox/unsorted/2026-06-30-" + dedupSHA + ".json"
	if pj.ObjectKey != wantMetaKey {
		t.Fatalf("metadata key = %q, want %q", pj.ObjectKey, wantMetaKey)
	}
	if pj.Kind != "manual_finance_metadata" || pj.SourceContentSHA256 != dedupSHA || pj.SkipExistingCheck {
		t.Fatalf("metadata put = %+v", pj)
	}
	if pj.AppProperties["file_content_sha256"] != docSHA {
		t.Fatalf("metadata app properties = %+v, want file_content_sha256 %q", pj.AppProperties, docSHA)
	}
}

func TestSanitizeAccountFolder(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"Acme-Checking-0001":  "acme-checking-0001",
		"":                    "unsorted",
		"../../etc":           "etc",
		"weird name / slash!": "weird-name-slash",
	}
	for input, want := range cases {
		if got := sanitizeAccountFolder(input); got != want {
			t.Fatalf("sanitizeAccountFolder(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestIngestAppleNotesBodyAttachmentRevisionKeys(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	common := url.Values{"note_id": {"note/123"}, "revision_id": {"rev-9"}, "modified_at": {"2026-01-02T03:04:05+00:00"}}
	base := "apple-notes/inbox/2026/01/note-123/rev-9"

	html := []byte("<html>body</html>")
	target := signedIngestTarget("/ingest/apple-notes/body", html, common)
	if rec := postIngest(t, svc, target, html); rec.Code != http.StatusOK {
		t.Fatalf("body status = %d, %q", rec.Code, rec.Body.String())
	}
	body := stores["apple_notes"].lastFile
	if body.ObjectKey != base+".html" || body.Kind != "apple_note_body_html" || body.ContentType != "text/html" || body.SkipExistingCheck {
		t.Fatalf("body put = %+v", body)
	}
	if body.AppProperties["note_id"] != "note/123" || body.AppProperties["revision_id"] != "rev-9" {
		t.Fatalf("body props = %v", body.AppProperties)
	}

	att := []byte("attachment-bytes")
	attExtra := url.Values{"attachment_id": {"att/7"}, "filename": {"doc.pdf"}, "content_type": {"application/pdf"}}
	for k, v := range common {
		attExtra[k] = v
	}
	target = signedIngestTarget("/ingest/apple-notes/attachment", att, attExtra)
	if rec := postIngest(t, svc, target, att); rec.Code != http.StatusOK {
		t.Fatalf("attachment status = %d, %q", rec.Code, rec.Body.String())
	}
	a := stores["apple_notes"].lastFile
	wantAttKey := base + "/attachments/att-7-" + sha256Hex(att) + ".pdf"
	if a.ObjectKey != wantAttKey || a.Kind != "apple_note_attachment" || a.SkipExistingCheck {
		t.Fatalf("attachment put = %+v (want key %q)", a, wantAttKey)
	}
	if a.AppProperties["attachment_id"] != "att/7" {
		t.Fatalf("attachment props = %v", a.AppProperties)
	}

	rev := []byte(`{"schema_version":1,"source":"apple_notes"}`)
	revExtra := url.Values{"note_content_sha256": {"fp-1"}}
	for k, v := range common {
		revExtra[k] = v
	}
	target = signedIngestTarget("/ingest/apple-notes/revision", rev, revExtra)
	if rec := postIngest(t, svc, target, rev); rec.Code != http.StatusOK {
		t.Fatalf("revision status = %d, %q", rec.Code, rec.Body.String())
	}
	r := stores["apple_notes"].lastJSON
	if r.ObjectKey != base+".json" || r.Kind != "apple_note_revision_metadata" || !r.SkipExistingCheck {
		t.Fatalf("revision put = %+v", r)
	}
	if r.AppProperties["note_content_sha256"] != "fp-1" {
		t.Fatalf("revision props = %v", r.AppProperties)
	}
}

func TestIngestMuseFileIsContentAddressedInTheAgentSessionsStore(t *testing.T) {
	t.Parallel()
	svc, stores := ingestTestService()
	blob := []byte("ID3 generated podcast bytes")
	blobSHA := sha256Hex(blob)
	target := signedIngestTarget("/ingest/muse/file", blob, url.Values{
		"extension":    {".mp3"},
		"content_type": {"audio/mpeg"},
	})
	if rec := postIngest(t, svc, target, blob); rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	put := stores["agent_sessions"].lastFile
	if want := "muse/files/" + blobSHA[:2] + "/" + blobSHA + ".mp3"; put.ObjectKey != want {
		t.Fatalf("key = %q, want %q", put.ObjectKey, want)
	}
	if put.Kind != "muse_file_blob" || put.ContentType != "audio/mpeg" || put.SkipExistingCheck {
		t.Fatalf("put = %+v", put)
	}

	// An extension that is not a plain suffix never reaches the object key.
	target = signedIngestTarget("/ingest/muse/file", blob, url.Values{"extension": {"/../x"}})
	if rec := postIngest(t, svc, target, blob); rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
	}
	if got := stores["agent_sessions"].lastFile.ObjectKey; got != "muse/files/"+blobSHA[:2]+"/"+blobSHA {
		t.Fatalf("unsafe extension key = %q", got)
	}
}

// A stored agent-sessions batch wakes the resident landing worker, so a turn
// reaches the warehouse and the timeline seconds after the device posts it
// instead of at the next 60 s sensor tick plus a Dagster run start.
func TestAgentSessionsBatchNotifiesTheLandingWorker(t *testing.T) {
	t.Parallel()
	svc, _ := ingestTestService()
	var notified []string
	svc.notify = func(_ context.Context, channel, payload string) error {
		notified = append(notified, channel+"|"+payload)
		return nil
	}
	body := conversationTestBatch(`{"text":"hello"}`)
	target := signedIngestTarget("/ingest/agent-sessions/batch", body, url.Values{
		"exported_at": {"2026-11-08T16:00:00+00:00"},
	})
	if rec := postIngest(t, svc, target, body); rec.Code != http.StatusOK {
		t.Fatalf("batch status = %d, body %q", rec.Code, rec.Body.String())
	}
	if len(notified) != 1 || !strings.HasPrefix(notified[0], agentSessionsLandingChannel+"|agent-sessions/inbox/batches/") {
		t.Fatalf("notifications = %v", notified)
	}

	other := []byte("messages-bytes")
	otherTarget := signedIngestTarget("/ingest/apple-messages/batch", other, url.Values{
		"exported_at": {"2026-11-08T16:00:00+00:00"},
	})
	if rec := postIngest(t, svc, otherTarget, other); rec.Code != http.StatusOK {
		t.Fatalf("messages status = %d", rec.Code)
	}
	if len(notified) != 1 {
		t.Fatalf("only agent-sessions batches wake the agent-sessions worker: %v", notified)
	}
}
