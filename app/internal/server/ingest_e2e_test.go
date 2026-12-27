package server

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/manualfinance"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/photos"
)

// fakeDrive is an httptest backend that simulates the slice of the Drive REST
// API the write path uses: list queries (always empty -> no dedup hit, folders
// always created) and multipart uploads, which it records for assertion.
type fakeDrive struct {
	mu        sync.Mutex
	uploads   []capturedUpload
	resumable map[string]*capturedUpload
	nextID    int
}

type capturedUpload struct {
	Name      string
	Parents   []string
	MimeType  string
	AppProps  map[string]string
	MediaType string
	Media     []byte
}

func (d *fakeDrive) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/files"):
		writeFakeJSON(w, `{"files":[]}`)
	case r.Method == http.MethodPost && r.URL.Query().Get("uploadType") == "resumable":
		d.startResumable(w, r)
	case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/resumable/"):
		d.putResumable(w, r)
	case r.Method == http.MethodPost && r.URL.Query().Get("uploadType") == "multipart":
		d.recordUpload(r)
		d.mu.Lock()
		d.nextID++
		id := d.nextID
		d.mu.Unlock()
		writeFakeJSON(w, fmt.Sprintf(`{"id":"file-%d","webViewLink":"https://drive/file-%d"}`, id, id))
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/files"):
		writeFakeJSON(w, `{"id":"folder-x","webViewLink":"https://drive/folder-x"}`)
	default:
		http.Error(w, "unexpected", http.StatusBadRequest)
	}
}

func (d *fakeDrive) startResumable(w http.ResponseWriter, r *http.Request) {
	var metadata struct {
		Name          string            `json:"name"`
		Parents       []string          `json:"parents"`
		MimeType      string            `json:"mimeType"`
		AppProperties map[string]string `json:"appProperties"`
	}
	if err := json.NewDecoder(r.Body).Decode(&metadata); err != nil {
		http.Error(w, "bad metadata", http.StatusBadRequest)
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.nextID++
	sessionID := fmt.Sprintf("session-%d", d.nextID)
	if d.resumable == nil {
		d.resumable = map[string]*capturedUpload{}
	}
	d.resumable[sessionID] = &capturedUpload{
		Name:      metadata.Name,
		Parents:   metadata.Parents,
		MimeType:  metadata.MimeType,
		AppProps:  metadata.AppProperties,
		MediaType: r.Header.Get("X-Upload-Content-Type"),
	}
	w.Header().Set("Location", "http://"+r.Host+"/resumable/"+sessionID)
	writeFakeJSON(w, `{}`)
}

func (d *fakeDrive) putResumable(w http.ResponseWriter, r *http.Request) {
	sessionID := strings.TrimPrefix(r.URL.Path, "/resumable/")
	d.mu.Lock()
	upload := d.resumable[sessionID]
	d.mu.Unlock()
	if upload == nil {
		http.NotFound(w, r)
		return
	}
	contentRange := r.Header.Get("Content-Range")
	if strings.HasPrefix(contentRange, "bytes */") {
		if len(upload.Media) > 0 {
			w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", len(upload.Media)-1))
		}
		w.WriteHeader(308)
		return
	}
	body, _ := io.ReadAll(r.Body)
	d.mu.Lock()
	upload.Media = append(upload.Media, body...)
	parts := strings.Split(contentRange, "/")
	if len(parts) != 2 {
		d.mu.Unlock()
		http.Error(w, "bad content range", http.StatusBadRequest)
		return
	}
	total, err := strconv.Atoi(parts[1])
	if err != nil {
		d.mu.Unlock()
		http.Error(w, "bad content range", http.StatusBadRequest)
		return
	}
	if len(upload.Media) < total {
		w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", len(upload.Media)-1))
		d.mu.Unlock()
		w.WriteHeader(308)
		return
	}
	d.uploads = append(d.uploads, *upload)
	delete(d.resumable, sessionID)
	fileID := fmt.Sprintf("file-%d", d.nextID)
	content := append([]byte(nil), upload.Media...)
	d.mu.Unlock()
	checksum := sha256.Sum256(content)
	writeFakeJSON(
		w,
		fmt.Sprintf(
			`{"id":%q,"webViewLink":%q,"sha256Checksum":%q,"size":%q}`,
			fileID,
			"https://drive/"+fileID,
			fmt.Sprintf("%x", checksum),
			fmt.Sprintf("%d", len(content)),
		),
	)
}

func (d *fakeDrive) recordUpload(r *http.Request) {
	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return
	}
	mr := multipart.NewReader(r.Body, params["boundary"])
	up := capturedUpload{}
	idx := 0
	for {
		part, err := mr.NextPart()
		if err != nil {
			break
		}
		data, _ := io.ReadAll(part)
		if idx == 0 {
			var meta struct {
				Name          string            `json:"name"`
				Parents       []string          `json:"parents"`
				MimeType      string            `json:"mimeType"`
				AppProperties map[string]string `json:"appProperties"`
			}
			_ = json.Unmarshal(data, &meta)
			up.Name, up.Parents, up.MimeType, up.AppProps = meta.Name, meta.Parents, meta.MimeType, meta.AppProperties
		} else {
			up.MediaType = part.Header.Get("Content-Type")
			up.Media = data
		}
		idx++
	}
	d.mu.Lock()
	d.uploads = append(d.uploads, up)
	d.mu.Unlock()
}

func (d *fakeDrive) lastUpload() capturedUpload {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.uploads) == 0 {
		return capturedUpload{}
	}
	return d.uploads[len(d.uploads)-1]
}

func writeFakeJSON(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, body)
}

// e2eService builds a real ingestService whose per-source GoogleDriveStores talk
// to the given fake Drive, exactly as production would (auth disabled, base URLs
// overridden).
func e2eService(t *testing.T, driveURL string) *ingestService {
	t.Helper()
	folders := map[string]string{}
	for slug := range ingestSourceDefs {
		folders[slug] = "root-folder"
	}
	cfg := config.Config{
		ObjectStoreBackend:                  "google_drive",
		ObjectStoreGoogleDriveDisableAuth:   true,
		ObjectStoreGoogleDriveAPIBaseURL:    driveURL,
		ObjectStoreGoogleDriveUploadBaseURL: driveURL,
		IngestFolderIDs:                     folders,
		IngestMaxObjectBytes:                64 * 1024 * 1024,
	}
	svc, err := newIngestService(cfg, objectsTestSigner(), func() time.Time { return objectsTestNow }, slog.Default())
	if err != nil || svc == nil {
		t.Fatalf("newIngestService svc=%v err=%v", svc, err)
	}
	svc.guard = &fakeScreenGuard{}
	return svc
}

// e2eCase is one endpoint exercised end-to-end, with the Drive object it should
// produce.
type e2eCase struct {
	name      string
	endpoint  string
	body      []byte
	extra     url.Values
	wantName  string
	wantMime  string
	wantProps map[string]string
}

func e2eCases() []e2eCase {
	sha := func(b []byte) string { return sha256Hex(b) }
	batchBody := conversationTestBatch(`{"text":"hello"}`)
	var locationBuffer bytes.Buffer
	locationGzip := gzip.NewWriter(&locationBuffer)
	locationGzip.Write([]byte(`{"source":"android_location","record_type":"location","record":{"sample_id":"fake"}}`))
	locationGzip.Close()
	locationBody := locationBuffer.Bytes()
	att := []byte("attachment-bytes")
	audio := []byte("audio-bytes")
	meta := []byte(`{"schema_version":1}`)
	html := []byte("<html>x</html>")
	noteAtt := []byte("note-attachment")
	revision := []byte(`{"schema_version":1,"source":"apple_notes"}`)
	audioSHA := sha(audio)
	recorderDedupSHA := strings.Repeat("e", 64)
	photoMeta := []byte(`{"schema_version":1,"source":"apple_photos"}`)
	photoSHA := sha([]byte("heic-bytes"))
	photoDedupSHA := sha([]byte("apple_photos|z@x.test|UUID-1|original|" + photoSHA))
	statement := []byte("%PDF-statement-bytes")
	statementSHA := sha(statement)
	financeMeta := []byte(`{"schema_version":1,"source":"manual"}`)
	financeDedupSHA := sha([]byte("manual|z@x.test|" + statementSHA + "|" + statementSHA))
	museBlob := []byte("muse-podcast-bytes")
	museSHA := sha(museBlob)
	screenshot := []byte("png-bytes")
	return []e2eCase{
		{
			name: "muse/file", endpoint: "/ingest/muse/file", body: museBlob,
			extra:    url.Values{"extension": {".mp3"}, "content_type": {"audio/mpeg"}},
			wantName: museSHA + ".mp3", wantMime: "audio/mpeg",
			wantProps: map[string]string{"pdw_kind": "muse_file_blob", "pdw_source": "agent_sessions"},
		},
		{
			name: "agent-sessions/batch", endpoint: "/ingest/agent-sessions/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "agent_sessions_export_batch", "pdw_stage": "inbox", "pdw_source": "agent_sessions", "batch_sha256": sha(batchBody)},
		},
		{
			name: "apple-contacts/batch", endpoint: "/ingest/apple-contacts/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "apple_contact_export_batch", "pdw_stage": "inbox", "pdw_source": "apple_contacts", "batch_sha256": sha(batchBody)},
		},
		{
			name: "browser-history/batch", endpoint: "/ingest/browser-history/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "browser_history_export_batch", "pdw_stage": "inbox", "pdw_source": "browser_history", "batch_sha256": sha(batchBody)},
		},
		{
			name: "x/batch", endpoint: "/ingest/x/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "x_export_batch", "pdw_stage": "inbox", "pdw_source": "x", "batch_sha256": sha(batchBody)},
		},
		{
			name: "android-notifications/batch", endpoint: "/ingest/android-notifications/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "android_notification_export_batch", "pdw_stage": "inbox", "pdw_source": "android_notifications", "batch_sha256": sha(batchBody)},
		},
		{
			name: "android-messages/batch", endpoint: "/ingest/android-messages/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "android_message_export_batch", "pdw_stage": "inbox", "pdw_source": "android_messages", "batch_sha256": sha(batchBody)},
		},
		{
			name: "android-screen-time/batch", endpoint: "/ingest/android-screen-time/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "android_screen_time_export_batch", "pdw_stage": "inbox", "pdw_source": "android_screen_time", "batch_sha256": sha(batchBody)},
		},
		{
			name: "openwhoop/batch", endpoint: "/ingest/openwhoop/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "openwhoop_export_batch", "pdw_stage": "inbox", "pdw_source": "openwhoop", "batch_sha256": sha(batchBody)},
		},
		{
			name: "android-location/batch", endpoint: "/ingest/android-location/batch", body: locationBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(locationBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "android_location_export_batch", "pdw_source": "android_location", "batch_sha256": sha(locationBody)},
		},
		{
			name: "scans/batch", endpoint: "/ingest/scans/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "scan_export_batch", "pdw_stage": "inbox", "pdw_source": "scans", "batch_sha256": sha(batchBody)},
		},
		{
			name: "apple-messages/batch", endpoint: "/ingest/apple-messages/batch", body: batchBody,
			extra:    url.Values{"exported_at": {"2026-06-19T12:34:56+00:00"}},
			wantName: "20260619T123456Z-" + sha(batchBody) + ".jsonl.gz", wantMime: "application/gzip",
			wantProps: map[string]string{"pdw_kind": "apple_message_export_batch", "pdw_source": "apple_messages"},
		},
		{
			name: "apple-messages/attachment", endpoint: "/ingest/apple-messages/attachment", body: att,
			extra:    url.Values{"attachment_guid": {"A1"}, "message_guid": {"M1"}, "content_type": {"image/jpeg"}, "created_at": {"2025-03-04T00:00:00+00:00"}, "filename": {"p.jpg"}},
			wantName: "2025-03-04-A1-" + sha(att) + ".jpg", wantMime: "image/jpeg",
			wantProps: map[string]string{"pdw_kind": "apple_message_attachment", "attachment_guid": "A1", "message_guid": "M1"},
		},
		{
			name: "voice-memos/metadata", endpoint: "/ingest/voice-memos/metadata", body: meta,
			extra:    url.Values{"recorded_at": {"2025-07-15T09:00:00"}, "audio_content_sha256": {audioSHA}},
			wantName: "2025-07-15-" + audioSHA + ".json", wantMime: "application/json",
			// The dedup property carries (audio sha, recorded_at), so a
			// corrected recorded_at lands instead of deduping onto the old one.
			wantProps: map[string]string{"pdw_kind": "voice_memo_metadata", "audio_content_sha256": voiceMemoMetadataDedupSHA(audioSHA, time.Date(2025, 7, 15, 9, 0, 0, 0, time.UTC))},
		},
		{
			name: "google-recorder/metadata", endpoint: "/ingest/google-recorder/metadata", body: meta,
			extra: url.Values{
				"recorded_at":           {"2025-01-15T18:23:45.500Z"},
				"audio_content_sha256":  {audioSHA},
				"metadata_dedup_sha256": {recorderDedupSHA},
			},
			wantName: "2025-01-15-" + audioSHA + ".json", wantMime: "application/json",
			// The store files a sidecar's dedup sha under its one historical
			// property name, whatever the source.
			wantProps: map[string]string{"pdw_kind": "google_recorder_metadata", "pdw_source": "google_recorder", "audio_content_sha256": recorderDedupSHA},
		},
		{
			name: "android-call-recordings/metadata", endpoint: "/ingest/android-call-recordings/metadata", body: meta,
			extra: url.Values{
				"recorded_at":           {"2025-01-15T18:23:45.500Z"},
				"audio_content_sha256":  {audioSHA},
				"metadata_dedup_sha256": {recorderDedupSHA},
			},
			wantName: "2025-01-15-" + audioSHA + ".json", wantMime: "application/json",
			// The store files a sidecar's dedup sha under its one historical
			// property name, whatever the source.
			wantProps: map[string]string{"pdw_kind": "android_call_recordings_metadata", "pdw_source": "android_call_recordings", "audio_content_sha256": recorderDedupSHA},
		},
		{
			name: "android-voicemails/metadata", endpoint: "/ingest/android-voicemails/metadata", body: meta,
			extra: url.Values{
				"recorded_at":           {"2024-01-02T03:04:05Z"},
				"audio_content_sha256":  {audioSHA},
				"metadata_dedup_sha256": {recorderDedupSHA},
			},
			wantName: "2024-01-02-" + audioSHA + ".json", wantMime: "application/json",
			wantProps: map[string]string{"pdw_kind": "android_voicemails_metadata", "pdw_source": "android_voicemails", "audio_content_sha256": recorderDedupSHA},
		},
		{
			name: "photos/screenshot", endpoint: "/ingest/photos/screenshot", body: screenshot,
			extra:    url.Values{"captured_at": {"2026-06-01T14:30:00"}, "extension": {".png"}, "content_type": {"image/png"}},
			wantName: "2026-06-01-" + sha(screenshot) + ".png", wantMime: "image/png",
			wantProps: map[string]string{"pdw_kind": "photo_file", "pdw_source": "photos"},
		},
		{
			name: "photos/metadata", endpoint: "/ingest/photos/metadata", body: photoMeta,
			extra: url.Values{
				"captured_at":           {"2026-06-01T14:30:00"},
				"file_content_sha256":   {photoSHA},
				"metadata_dedup_sha256": {photoDedupSHA},
			},
			wantName: "2026-06-01-" + photoDedupSHA + ".json", wantMime: "application/json",
			wantProps: map[string]string{"pdw_kind": "photo_metadata", "file_content_sha256": photoSHA},
		},
		{
			name: "manual-finance/file", endpoint: "/ingest/manual-finance/file", body: statement,
			extra: url.Values{
				"modified_at":    {"2026-06-30T10:00:00"},
				"account_folder": {"Acme-Checking-0001"},
				"extension":      {".pdf"},
				"content_type":   {"application/pdf"},
			},
			wantName: "2026-06-30-" + statementSHA + ".pdf", wantMime: "application/pdf",
			wantProps: map[string]string{"pdw_kind": "manual_finance_document", "pdw_stage": "inbox", "pdw_source": "manual_finance"},
		},
		{
			name: "manual-finance/metadata", endpoint: "/ingest/manual-finance/metadata", body: financeMeta,
			extra: url.Values{
				"modified_at":           {"2026-06-30T10:00:00"},
				"account_folder":        {"Acme-Checking-0001"},
				"file_content_sha256":   {statementSHA},
				"metadata_dedup_sha256": {financeDedupSHA},
			},
			wantName: "2026-06-30-" + financeDedupSHA + ".json", wantMime: "application/json",
			wantProps: map[string]string{"pdw_kind": "manual_finance_metadata", "file_content_sha256": statementSHA},
		},
		{
			name: "apple-notes/body", endpoint: "/ingest/apple-notes/body", body: html,
			extra:    url.Values{"note_id": {"N1"}, "revision_id": {"R1"}, "modified_at": {"2026-01-02T03:04:05+00:00"}},
			wantName: "R1.html", wantMime: "text/html",
			wantProps: map[string]string{"pdw_kind": "apple_note_body_html", "note_id": "N1", "revision_id": "R1"},
		},
		{
			name: "apple-notes/attachment", endpoint: "/ingest/apple-notes/attachment", body: noteAtt,
			extra:    url.Values{"note_id": {"N1"}, "revision_id": {"R1"}, "modified_at": {"2026-01-02T03:04:05+00:00"}, "attachment_id": {"AT1"}, "filename": {"d.pdf"}, "content_type": {"application/pdf"}},
			wantName: "AT1-" + sha(noteAtt) + ".pdf", wantMime: "application/pdf",
			wantProps: map[string]string{"pdw_kind": "apple_note_attachment", "attachment_id": "AT1"},
		},
		{
			name: "apple-notes/revision", endpoint: "/ingest/apple-notes/revision", body: revision,
			extra:    url.Values{"note_id": {"N1"}, "revision_id": {"R1"}, "modified_at": {"2026-01-02T03:04:05+00:00"}, "note_content_sha256": {"FP1"}},
			wantName: "R1.json", wantMime: "application/json",
			wantProps: map[string]string{"pdw_kind": "apple_note_revision_metadata", "note_content_sha256": "FP1"},
		},
	}
}

func TestIngestEndToEndPhotoResumableUpload(t *testing.T) {
	t.Parallel()
	drive := &fakeDrive{}
	driveServer := httptest.NewServer(drive)
	defer driveServer.Close()
	service := e2eService(t, driveServer.URL)
	photo := []byte("heic-bytes")
	photoSHA := sha256Hex(photo)
	startBody, _ := json.Marshal(map[string]any{
		"captured_at":    "2026-06-01T14:30:00",
		"extension":      ".heic",
		"content_type":   "image/heic",
		"content_sha256": photoSHA,
		"size_bytes":     len(photo),
	})
	startTarget := signedIngestTarget("/ingest/photos/file/resumable", startBody, nil)
	startRecorder := postIngest(t, service, startTarget, startBody)
	if startRecorder.Code != http.StatusOK {
		t.Fatalf("start status = %d, body %q", startRecorder.Code, startRecorder.Body.String())
	}
	var started resumableFileResponse
	if err := json.Unmarshal(startRecorder.Body.Bytes(), &started); err != nil {
		t.Fatalf("decode start: %v", err)
	}
	request, _ := http.NewRequest(http.MethodPut, started.UploadURL, strings.NewReader(string(photo)))
	request.Header.Set("Content-Length", fmt.Sprintf("%d", len(photo)))
	request.Header.Set("Content-Type", "image/heic")
	request.Header.Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(photo)-1, len(photo)))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("upload chunk: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("upload status = %d", response.StatusCode)
	}
	if len(drive.uploads) != 1 {
		t.Fatalf("Drive uploads = %d, want 1", len(drive.uploads))
	}
	uploaded := drive.lastUpload()
	if uploaded.Name != "2026-06-01-"+photoSHA+".heic" ||
		string(uploaded.Media) != string(photo) ||
		uploaded.AppProps["pdw_kind"] != "photo_file" ||
		uploaded.AppProps["pdw_source"] != "photos" {
		t.Fatalf("uploaded = %+v", uploaded)
	}
}

// TestIngestEndToEndEveryEndpoint drives every ingestion endpoint through the
// real GoogleDriveStore against a fake Drive and asserts the resulting upload's
// filename, mime type, body, and pdw_*/domain tags. This is the full write path:
// signed HTTP -> handler -> store -> Drive multipart.
func TestIngestEndToEndEveryEndpoint(t *testing.T) {
	t.Parallel()
	drive := &fakeDrive{}
	driveSrv := httptest.NewServer(drive)
	defer driveSrv.Close()
	svc := e2eService(t, driveSrv.URL)

	cases := e2eCases()
	if len(cases) != len(ingestArtifacts()) {
		t.Fatalf("e2e covers %d endpoints but %d are registered", len(cases), len(ingestArtifacts()))
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := len(drive.uploads)
			target := signedIngestTarget(tc.endpoint, tc.body, tc.extra)
			rec := postIngest(t, svc, target, tc.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, body %q", rec.Code, rec.Body.String())
			}
			if len(drive.uploads) != before+1 {
				t.Fatalf("expected exactly one Drive upload, got %d new", len(drive.uploads)-before)
			}
			up := drive.lastUpload()
			if up.Name != tc.wantName {
				t.Errorf("drive name = %q, want %q", up.Name, tc.wantName)
			}
			expectedBody := tc.body
			if tc.endpoint == "/ingest/android-location/batch" {
				expectedBody, _ = stampLocationReceipt(tc.body, objectsTestNow, svc.maxBytes)
			}
			if string(up.Media) != string(expectedBody) {
				t.Errorf("drive media = %q, want %q", up.Media, tc.body)
			}
			if tc.wantMime != "" && up.MimeType != tc.wantMime {
				t.Errorf("drive mimeType = %q, want %q", up.MimeType, tc.wantMime)
			}
			if up.AppProps["content_sha256"] != sha256Hex(expectedBody) {
				t.Errorf("content_sha256 = %q, want %q", up.AppProps["content_sha256"], sha256Hex(tc.body))
			}
			if up.AppProps["pdw_root_folder_id"] != "root-folder" {
				t.Errorf("pdw_root_folder_id = %q", up.AppProps["pdw_root_folder_id"])
			}
			for k, v := range tc.wantProps {
				if up.AppProps[k] != v {
					t.Errorf("appProperty %q = %q, want %q", k, up.AppProps[k], v)
				}
			}
		})
	}
}

// TestIngestEndToEndGoClient is the cross-package e2e: the real Go ingest
// client (app/internal/ingestclient, the one every `pdw ingest <source>`
// uploader uses) posts through every endpoint to the live handler over HTTP,
// which writes to the fake Drive. It proves what the retired Python driver
// proved: the client's signing, query shape and dedup shas produce exactly the
// Drive objects the handler-level cases above expect, byte for byte, for every
// source. Opt-in via PDW_E2E=1, as the Python-driven version was.
func TestIngestEndToEndGoClient(t *testing.T) {
	if os.Getenv("PDW_E2E") != "1" {
		t.Skip("set PDW_E2E=1 to run the Go client<->server e2e")
	}
	drive := &fakeDrive{}
	driveSrv := httptest.NewServer(drive)
	defer driveSrv.Close()
	svc := e2eService(t, driveSrv.URL)
	ingestSrv := httptest.NewServer(svc.handler())
	defer ingestSrv.Close()

	client, err := ingestclient.New(
		ingestSrv.URL,
		objectsTestSecret,
		ingestclient.WithNow(func() time.Time { return objectsTestNow }),
		ingestclient.WithSleep(func(time.Duration) {}),
	)
	if err != nil {
		t.Fatal(err)
	}

	photo := []byte("heic-bytes")
	photoSHA := sha256Hex(photo)
	photoDedupSHA := photos.ProvenanceDedupSHA256("apple_photos", "z@x.test", "UUID-1", "original", photoSHA)
	statement := []byte("%PDF-statement-bytes")
	statementSHA := sha256Hex(statement)
	statementDedupSHA := manualfinance.ProvenanceDedupSHA256("manual", "z@x.test", statementSHA, statementSHA)
	audio := []byte("audio-bytes")
	audioSHA := sha256Hex(audio)
	recorderDedupSHA := strings.Repeat("e", 64)
	photoPath := filepath.Join(t.TempDir(), "photo.heic")
	if err := os.WriteFile(photoPath, photo, 0o600); err != nil {
		t.Fatal(err)
	}
	audioPath := filepath.Join(t.TempDir(), "memo.m4a")
	if err := os.WriteFile(audioPath, audio, 0o600); err != nil {
		t.Fatal(err)
	}
	scanPDF := []byte("%PDF-scan-bytes")
	scanSHA := sha256Hex(scanPDF)
	scanPath := filepath.Join(t.TempDir(), "scan.pdf")
	if err := os.WriteFile(scanPath, scanPDF, 0o600); err != nil {
		t.Fatal(err)
	}

	type step struct {
		name string
		run  func() (ingestclient.StoredObject, error)
	}
	steps := []step{
		{"agent-sessions/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadAgentSessionsBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"apple-contacts/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadAppleContactsBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"android-notifications/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadAndroidNotificationsBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"android-messages/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadAndroidMessagesBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"android-screen-time/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadAndroidScreenTimeBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"openwhoop/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadOpenWhoopBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"scans/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadScansBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"scans/document", func() (ingestclient.StoredObject, error) {
			return client.UploadScanDocument(scanPath, "2026-11-01T09:30:00-04:00", ".pdf", "application/pdf", scanSHA)
		}},
		{"browser-history/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadBrowserHistoryBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"x/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadXBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"apple-messages/batch", func() (ingestclient.StoredObject, error) {
			return client.UploadAppleMessagesBatch([]byte("gzipped-batch"), "2026-06-19T12:34:56+00:00")
		}},
		{"apple-messages/attachment", func() (ingestclient.StoredObject, error) {
			return client.UploadAppleMessagesAttachment([]byte("attachment-bytes"), ingestclient.AppleMessagesAttachment{
				AttachmentGUID: "A1", MessageGUID: "M1", ContentType: "image/jpeg",
				CreatedAt: "2025-03-04T00:00:00+00:00", Filename: "p.jpg",
			})
		}},
		{"photos/file", func() (ingestclient.StoredObject, error) {
			return client.UploadPhotoFile(photoPath, "2026-06-01T14:30:00", ".heic", "image/heic", photoSHA)
		}},
		{"photos/screenshot", func() (ingestclient.StoredObject, error) {
			stored, _, err := client.UploadScreenshot([]byte("png-bytes"), "2026-06-01T14:30:00", ".png", "image/png")
			return stored, err
		}},
		{"photos/metadata", func() (ingestclient.StoredObject, error) {
			return client.UploadPhotoMetadata(map[string]any{"schema_version": 1, "source": "apple_photos"},
				"2026-06-01T14:30:00", photoSHA, photoDedupSHA)
		}},
		{"voice-memos/audio", func() (ingestclient.StoredObject, error) {
			return client.UploadVoiceMemoAudio(audioPath, "2025-07-15T09:00:00", ".m4a", "audio/m4a", audioSHA)
		}},
		{"voice-memos/metadata", func() (ingestclient.StoredObject, error) {
			return client.UploadVoiceMemoMetadata(map[string]any{"schema_version": 1}, "2025-07-15T09:00:00", audioSHA)
		}},
		{"google-recorder/audio", func() (ingestclient.StoredObject, error) {
			return client.UploadGoogleRecorderAudio(audioPath, "2025-01-15T18:23:45.500Z", ".m4a", "audio/mp4", audioSHA)
		}},
		{"google-recorder/metadata", func() (ingestclient.StoredObject, error) {
			return client.UploadGoogleRecorderMetadata(map[string]any{"schema_version": 1}, "2025-01-15T18:23:45.500Z", audioSHA, recorderDedupSHA)
		}},
		{"android-call-recordings/audio", func() (ingestclient.StoredObject, error) {
			return client.UploadAndroidCallRecordingsAudio(audioPath, "2025-01-15T18:23:45.500Z", ".oga", "audio/ogg", audioSHA)
		}},
		{"android-call-recordings/metadata", func() (ingestclient.StoredObject, error) {
			return client.UploadAndroidCallRecordingsMetadata(map[string]any{"schema_version": 1}, "2025-01-15T18:23:45.500Z", audioSHA, recorderDedupSHA)
		}},
		{"android-voicemails/audio", func() (ingestclient.StoredObject, error) {
			return client.UploadAndroidVoicemailsAudio(audioPath, "2024-01-02T03:04:05Z", ".amr", "audio/amr", audioSHA)
		}},
		{"android-voicemails/metadata", func() (ingestclient.StoredObject, error) {
			return client.UploadAndroidVoicemailsMetadata(map[string]any{"schema_version": 1}, "2024-01-02T03:04:05Z", audioSHA, recorderDedupSHA)
		}},
		{"apple-notes/body", func() (ingestclient.StoredObject, error) {
			return client.UploadAppleNotesBody([]byte("<html>x</html>"), "N1", "R1", "2026-01-02T03:04:05+00:00")
		}},
		{"apple-notes/attachment", func() (ingestclient.StoredObject, error) {
			return client.UploadAppleNotesAttachment([]byte("note-attachment"), ingestclient.AppleNotesAttachment{
				NoteID: "N1", RevisionID: "R1", ModifiedAt: "2026-01-02T03:04:05+00:00",
				AttachmentID: "AT1", Filename: "d.pdf", ContentType: "application/pdf",
			})
		}},
		{"apple-notes/revision", func() (ingestclient.StoredObject, error) {
			return client.UploadAppleNotesRevision(map[string]any{"schema_version": 1, "source": "apple_notes"},
				"N1", "R1", "2026-01-02T03:04:05+00:00", "FP1")
		}},
		{"muse/file", func() (ingestclient.StoredObject, error) {
			return client.UploadMuseFile([]byte("muse-podcast-bytes"), ".mp3", "audio/mpeg")
		}},
		{"manual-finance/file", func() (ingestclient.StoredObject, error) {
			return client.UploadManualFinanceDocument(statement, "2026-06-30T10:00:00", "Acme-Checking-0001", ".pdf", "application/pdf")
		}},
		{"manual-finance/metadata", func() (ingestclient.StoredObject, error) {
			return client.UploadManualFinanceMetadata(map[string]any{"schema_version": 1, "source": "manual"},
				"2026-06-30T10:00:00", "Acme-Checking-0001", statementSHA, statementDedupSHA)
		}},
	}
	// Resumable file endpoints are not body artifacts: the client streams the
	// bytes to the Drive session, so each is checked on its own below.
	resumable := map[string]struct {
		name, kind string
		media      []byte
	}{
		"photos/file":                   {"2026-06-01-" + photoSHA + ".heic", "photo_file", photo},
		"voice-memos/audio":             {"2025-07-15-" + audioSHA + ".m4a", "voice_memo_audio", audio},
		"google-recorder/audio":         {"2025-01-15-" + audioSHA + ".m4a", "google_recorder_audio", audio},
		"android-call-recordings/audio": {"2025-01-15-" + audioSHA + ".oga", "android_call_recordings_audio", audio},
		"android-voicemails/audio":      {"2024-01-02-" + audioSHA + ".amr", "android_voicemails_audio", audio},
		// Dated by the scanning computer's own day, not UTC's.
		"scans/document": {"2026-11-01-" + scanSHA + ".pdf", "scan_document", scanPDF},
	}
	if len(steps) != len(ingestArtifacts())+len(resumable) {
		t.Fatalf("e2e client drives %d endpoints but %d artifacts (+%d resumable files) are registered", len(steps), len(ingestArtifacts()), len(resumable))
	}

	// The handler-level cases are the byte-for-byte contract; the client must
	// land on exactly those objects when it drives the same endpoints.
	want := map[string]e2eCase{}
	for _, tc := range e2eCases() {
		want[tc.name] = tc
	}
	for _, st := range steps {
		before := len(drive.uploads)
		stored, err := st.run()
		if err != nil {
			t.Fatalf("%s: %v", st.name, err)
		}
		if stored.StorageFileID == "" || stored.StorageKey == "" {
			t.Fatalf("%s: incomplete stored object %+v", st.name, stored)
		}
		if len(drive.uploads) != before+1 {
			t.Fatalf("%s: expected exactly one Drive upload, got %d new", st.name, len(drive.uploads)-before)
		}
		up := drive.lastUpload()
		if r, ok := resumable[st.name]; ok {
			if up.Name != r.name || string(up.Media) != string(r.media) || up.AppProps["pdw_kind"] != r.kind ||
				up.AppProps["content_sha256"] != sha256Hex(r.media) {
				t.Fatalf("%s uploaded = %+v", st.name, up)
			}
			continue
		}
		tc, ok := want[st.name]
		if !ok {
			t.Fatalf("%s has no handler-level case to compare against", st.name)
		}
		if up.Name != tc.wantName {
			t.Errorf("%s: drive name = %q, want %q", st.name, up.Name, tc.wantName)
		}
		if tc.wantMime != "" && up.MimeType != tc.wantMime {
			t.Errorf("%s: drive mimeType = %q, want %q", st.name, up.MimeType, tc.wantMime)
		}
		if up.AppProps["content_sha256"] != sha256Hex(up.Media) {
			t.Errorf("%s: content_sha256 = %q does not match the stored bytes", st.name, up.AppProps["content_sha256"])
		}
		for k, v := range tc.wantProps {
			if up.AppProps[k] != v {
				t.Errorf("%s: appProperty %q = %q, want %q", st.name, k, up.AppProps[k], v)
			}
		}
	}
	if got := len(drive.uploads); got != len(ingestArtifacts())+len(resumable) {
		t.Fatalf("expected %d uploads from the Go client, got %d", len(ingestArtifacts())+len(resumable), got)
	}
}
