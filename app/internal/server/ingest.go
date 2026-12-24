package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/objectstore"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/redaction"
)

// ingestPathPrefix is the mount point for the semantic per-source upload
// endpoints. Clients POST domain payloads here; the app owns the object-store
// layout (folder ids, object keys, kinds, and pdw_* tags) so no storage
// internals leak to client devices.
const ingestPathPrefix = "/ingest/"

// resumableChunkSizeBytes is the chunk a client sends per PUT to a Drive
// resumable session (a multiple of Drive's required 256 KiB).
const resumableChunkSizeBytes = 16 * 1024 * 1024

// resumableFileArtifact is a file endpoint whose bytes never cross the app or
// the proxy in front of it. The client posts a small signed JSON request; the
// app applies the same dedup/key/tag contract PutFile would and answers with
// a scoped Drive resumable session the client streams the file into in
// bounded chunks. This exists because the raw-body route has a hard ceiling
// set by whatever sits in front of the app: Traefik v3's entrypoint
// readTimeout (60s) cut every voice memo that took longer than a minute to
// send, and Cloudflare caps a public body at 100 MiB.
type resumableFileArtifact struct {
	endpoint   string
	sourceSlug string
	kind       string
	// timeField is the one JSON field naming the wall-clock time the object
	// key is dated by ("captured_at" for photos, "recorded_at" for memos).
	timeField string
	keyPrefix string
}

func resumableFileArtifacts() []resumableFileArtifact {
	return []resumableFileArtifact{
		{endpoint: "/ingest/photos/file/resumable", sourceSlug: "photos", kind: "photo_file", timeField: "captured_at", keyPrefix: "photos/inbox"},
		{endpoint: "/ingest/voice-memos/audio/resumable", sourceSlug: "apple_voice_memos", kind: "voice_memo_audio", timeField: "recorded_at", keyPrefix: "apple-voice-memos/inbox"},
		{endpoint: "/ingest/google-recorder/audio/resumable", sourceSlug: "google_recorder", kind: "google_recorder_audio", timeField: "recorded_at", keyPrefix: "google-recorder/inbox"},
		{endpoint: "/ingest/android-call-recordings/audio/resumable", sourceSlug: "android_call_recordings", kind: "android_call_recordings_audio", timeField: "recorded_at", keyPrefix: "android-call-recordings/inbox"},
		{endpoint: "/ingest/android-voicemails/audio/resumable", sourceSlug: "android_voicemails", kind: "android_voicemails_audio", timeField: "recorded_at", keyPrefix: "android-voicemails/inbox"},
		// A text's files go straight to the library: the message batch that
		// names them carries the pointer, so nothing promotes them.
		{endpoint: "/ingest/android-messages/attachment/resumable", sourceSlug: "android_messages", kind: "android_message_attachment", timeField: "message_at", keyPrefix: "android-messages/library/attachments"},
		// A scan's PDF also goes straight to the library: the scan record
		// sent after it carries the pointer.
		{endpoint: "/ingest/scans/document/resumable", sourceSlug: "scans", kind: "scan_document", timeField: "scanned_at", keyPrefix: "scans/library/documents"},
	}
}

// ingestSourceDef describes the object-store identity for one ingestion source.
// Source and LegacySources must match the values the Dagster *_drive_ingest
// readers query by (pdw_source), or ingested objects become invisible to them.
type ingestSourceDef struct {
	source        string
	blobKind      string
	metadataKind  string
	legacySources []string
}

// ingestSourceDefs mirrors the google_drive_spec(...) the Python clients used to
// build. The blob/metadata kinds only seed the store's default kind; every
// handler passes an explicit kind, so the per-artifact kind is authoritative.
var ingestSourceDefs = map[string]ingestSourceDef{
	"agent_sessions":    {source: "agent_sessions", blobKind: "agent_sessions_blob", metadataKind: "agent_sessions_export_batch"},
	"apple_contacts":    {source: "apple_contacts", blobKind: "apple_contact_blob", metadataKind: "apple_contact_export_batch"},
	"apple_messages":    {source: "apple_messages", blobKind: "apple_message_attachment", metadataKind: "apple_message_export_batch"},
	"apple_voice_memos": {source: "apple_voice_memos", blobKind: "voice_memo_audio", metadataKind: "voice_memo_metadata", legacySources: []string{"voice_memos"}},
	"apple_notes":       {source: "apple_notes", blobKind: "apple_note_body_html", metadataKind: "apple_note_revision_metadata"},
	"browser_history":   {source: "browser_history", blobKind: "browser_history_blob", metadataKind: "browser_history_export_batch"},
	// Zach's own X account, read on the Mac with the signed-in browser's session.
	"x": {source: "x", blobKind: "x_blob", metadataKind: "x_export_batch"},
	// One shared transport for every photo source (apple_photos now;
	// google_photos / photo_imports later): the metadata envelope carries the
	// photo source slug and the Dagster reader routes rows into that source's
	// raw table.
	"photos": {source: "photos", blobKind: "photo_file", metadataKind: "photo_metadata"},
	// Manually uploaded finance documents (statements, valuations, exports).
	"manual_finance": {source: "manual_finance", blobKind: "manual_finance_document", metadataKind: "manual_finance_metadata"},
	// Periodic whole-screen images and accessibility trees. Its one endpoint
	// (screen_timelapse_ingest.go) writes the row with the bytes, so nothing
	// reads this store by kind; the rows carry the pointers.
	"screen_timelapse": {source: "screen_timelapse", blobKind: "screen_timelapse_screenshot", metadataKind: "screen_timelapse_accessibility_tree"},
	// Google Recorder on the Pixel, sent by the phone's own uploader.
	"google_recorder":         {source: "google_recorder", blobKind: "google_recorder_audio", metadataKind: "google_recorder_metadata"},
	"android_call_recordings": {source: "android_call_recordings", blobKind: "android_call_recordings_audio", metadataKind: "android_call_recordings_metadata"},
	// The phone dialer's visual voicemails, from the phone's uploader.
	"android_voicemails": {source: "android_voicemails", blobKind: "android_voicemails_audio", metadataKind: "android_voicemails_metadata"},
	// Every notification the Pixel posts or removes, from the phone's uploader.
	"android_notifications": {source: "android_notifications", blobKind: "android_notification_blob", metadataKind: "android_notification_export_batch"},
	// Every SMS, MMS and RCS message on the Pixel since the switch, from the phone's uploader.
	"android_messages": {source: "android_messages", blobKind: "android_message_attachment", metadataKind: "android_message_export_batch"},
	// Usage events and daily usage totals (screen time) from each Android device's uploader.
	"android_location":    {source: "android_location", blobKind: "android_location_blob", metadataKind: "android_location_export_batch"},
	"android_screen_time": {source: "android_screen_time", blobKind: "android_screen_time_blob", metadataKind: "android_screen_time_export_batch"},
	// The OpenWhoop app's strap data (1 Hz heart rate, RR intervals, its own
	// daily and activity estimates), from the phone's uploader.
	"openwhoop": {source: "openwhoop", blobKind: "openwhoop_blob", metadataKind: "openwhoop_export_batch"},
	// Documents scanned from a network scanner's panel (pdw ingest scanner).
	"scans": {source: "scans", blobKind: "scan_document", metadataKind: "scan_export_batch"},
}

// ingestBuildResult is what an artifact's build step resolves from the request's
// domain fields. The handler turns it into a PutFile/PutJSON call; the store
// adds the pdw_* tags and content_sha256 itself.
type ingestBuildResult struct {
	objectKey        string
	contentType      string
	appProperties    map[string]string
	sourceContentSHA string // PutJSON only
}

// ingestArtifact is one semantic upload endpoint backed by a single stored
// object. build receives the request query and the sha the app computed over
// the received body.
type ingestArtifact struct {
	endpoint     string
	sourceSlug   string
	kind         string
	isJSON       bool
	skipExisting bool
	build        func(q url.Values, sha string, now time.Time) (ingestBuildResult, error)
	// guarded bodies are images of a screen: the screen guard reads each one
	// first, and one that shows a secret is never stored.
	guarded bool
	// notifyChannel, when set, is a Postgres NOTIFY channel told about every
	// stored object, to wake a resident worker instead of leaving the object
	// for the next sensor tick.
	notifyChannel string
}

// voiceMemoLandingChannel wakes the resident voice-memo landing worker
// (personal_data_warehouse.voice_memo_landing_worker). The Drive inbox stays
// the durable queue: the notification only removes the sensor's wait.
const voiceMemoLandingChannel = "pdw_voice_memo_landing"

// agentSessionsLandingChannel wakes the resident agent-sessions landing
// worker (personal_data_warehouse.agent_sessions_landing_worker), which
// ingests the batch and lands its turns on the timeline in seconds. As with
// voice memos, the Drive inbox and the 60 s sensor stay the floor.
const agentSessionsLandingChannel = "pdw_agent_sessions_landing"

// postgresNotifier sends NOTIFYs over a lazily opened pool. sql.Open does not
// connect, so an unreachable database costs a warning per upload, never the
// app's startup.
func postgresNotifier(databaseURL string, timeout time.Duration) (func(ctx context.Context, channel, payload string) error, error) {
	db, err := pgpool.Open(databaseURL, pgpool.PoolIngest)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return func(ctx context.Context, channel, payload string) error {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		_, err := db.ExecContext(ctx, "SELECT pg_notify($1, $2)", channel, payload)
		return err
	}, nil
}

// voiceMemoMetadataDedupSHA is the sidecar's dedup identity: the audio it
// describes plus the instant it says the audio was recorded. The audio sha
// alone made a sidecar correcting recorded_at a duplicate of the wrong one.
func voiceMemoMetadataDedupSHA(audioSHA string, recordedAt time.Time) string {
	sum := sha256.Sum256([]byte(audioSHA + "|" + recordedAt.UTC().Format(time.RFC3339Nano)))
	return hex.EncodeToString(sum[:])
}

// ingestService wires the configured per-source object stores to the artifact
// registry and verifies upload signatures.
type ingestService struct {
	artifacts map[string]ingestArtifact
	resumable map[string]resumableFileArtifact
	stores    map[string]objectstore.ObjectStore
	signer    *pdwauth.Service
	maxBytes  int64
	now       func() time.Time
	logger    *slog.Logger
	guard     screenImageGuard // checks every guarded artifact; nil refuses them
	// notify sends a Postgres NOTIFY; nil when the app has no database.
	notify func(ctx context.Context, channel, payload string) error
}

// newIngestService builds the ingestion service from config. It returns
// nil when ingestion is not configured, and skips any artifact whose
// source has no resolvable Drive folder (logging the omission).
func newIngestService(cfg config.Config, signer *pdwauth.Service, now func() time.Time, logger *slog.Logger) (*ingestService, error) {
	if !cfg.IngestEnabled() {
		return nil, nil
	}
	conn, err := driveConnectionFromConfig(cfg)
	if err != nil {
		return nil, err
	}
	stores := map[string]objectstore.ObjectStore{}
	for slug, def := range ingestSourceDefs {
		folder := cfg.IngestFolderIDs[slug]
		if folder == "" {
			continue
		}
		store, err := objectstore.BuildObjectStore(objectstore.GoogleDriveSpec(
			folder, def.source, def.blobKind, def.metadataKind, def.legacySources,
			conn,
		))
		if err != nil {
			return nil, fmt.Errorf("build ingest store for %s: %w", slug, err)
		}
		stores[slug] = store
	}
	artifacts := map[string]ingestArtifact{}
	for _, a := range ingestArtifacts() {
		if _, ok := stores[a.sourceSlug]; !ok {
			logger.Warn("ingestion endpoint disabled: no folder configured", "endpoint", a.endpoint, "source", a.sourceSlug)
			continue
		}
		artifacts[a.endpoint] = a
	}
	resumable := map[string]resumableFileArtifact{}
	for _, a := range resumableFileArtifacts() {
		if _, ok := stores[a.sourceSlug]; !ok {
			logger.Warn("ingestion endpoint disabled: no folder configured", "endpoint", a.endpoint, "source", a.sourceSlug)
			continue
		}
		resumable[a.endpoint] = a
	}
	if len(artifacts) == 0 && len(resumable) == 0 {
		return nil, nil
	}
	return &ingestService{artifacts: artifacts, resumable: resumable, stores: stores, signer: signer, maxBytes: cfg.IngestMaxObjectBytes, now: now, logger: logger}, nil
}

type ingestResponse struct {
	StorageBackend string `json:"storage_backend"`
	StorageKey     string `json:"storage_key"`
	StorageFileID  string `json:"storage_file_id"`
	StorageURL     string `json:"storage_url,omitempty"`
}

type resumableFileRequest struct {
	Timestamp     string `json:"-"`
	Extension     string `json:"extension"`
	ContentType   string `json:"content_type"`
	ContentSHA256 string `json:"content_sha256"`
	SizeBytes     int64  `json:"size_bytes"`
}

type resumableFileResponse struct {
	Complete       bool   `json:"complete"`
	UploadURL      string `json:"upload_url,omitempty"`
	ChunkSizeBytes int64  `json:"chunk_size_bytes,omitempty"`
	StorageBackend string `json:"storage_backend"`
	StorageKey     string `json:"storage_key"`
	StorageFileID  string `json:"storage_file_id,omitempty"`
	StorageURL     string `json:"storage_url,omitempty"`
}

func (svc *ingestService) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		endpoint := path.Clean(r.URL.Path)
		if artifact, ok := svc.resumable[endpoint]; ok {
			svc.handleResumableFile(w, r, artifact)
			return
		}
		artifact, ok := svc.artifacts[endpoint]
		if !ok {
			http.NotFound(w, r)
			return
		}
		body, actualSHA, ok := svc.readSignedBody(w, r, endpoint)
		if !ok {
			return
		}
		q := r.URL.Query()
		if endpoint == "/ingest/agent-sessions/batch" {
			var err error
			body, err = redaction.ConversationBatch(body, svc.maxBytes)
			if err != nil {
				http.Error(w, "invalid conversation batch", http.StatusBadRequest)
				return
			}
			actualSHA = hex.EncodeToString(sha256Sum(body))
		}
		built, err := artifact.build(q, actualSHA, svc.now().UTC())
		if err != nil {
			svc.logger.WarnContext(r.Context(), "ingest request rejected", "endpoint", endpoint, "error", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if artifact.sourceSlug == "android_location" {
			body, err = stampLocationReceipt(body, svc.now(), svc.maxBytes)
			if err != nil {
				http.Error(w, "invalid location batch", http.StatusBadRequest)
				return
			}
			actualSHA = hex.EncodeToString(sha256Sum(body))
		}
		store := svc.stores[artifact.sourceSlug]
		if artifact.guarded {
			kinds, err := checkScreenImage(r.Context(), svc.guard, body, built.contentType)
			if screenRefused(w, r, svc.logger, kinds, err, "endpoint", endpoint) {
				return
			}
		}
		var stored objectstore.StoredObject
		if artifact.isJSON {
			stored, err = store.PutJSON(r.Context(), objectstore.PutJSONInput{
				ObjectKey:           built.objectKey,
				Payload:             body,
				ContentSHA256:       actualSHA,
				SourceContentSHA256: built.sourceContentSHA,
				SkipExistingCheck:   artifact.skipExisting,
				AppProperties:       built.appProperties,
				Kind:                artifact.kind,
			})
		} else {
			stored, err = store.PutFile(r.Context(), objectstore.PutFileInput{
				ObjectKey:         built.objectKey,
				Content:           body,
				ContentSHA256:     actualSHA,
				ContentType:       built.contentType,
				SkipExistingCheck: artifact.skipExisting,
				AppProperties:     built.appProperties,
				Kind:              artifact.kind,
			})
		}
		if err != nil {
			svc.logger.ErrorContext(r.Context(), "ingest store write failed", "endpoint", endpoint, "error", err)
			http.Error(w, "object store error", http.StatusBadGateway)
			return
		}
		svc.logger.InfoContext(r.Context(), "ingest object stored", "endpoint", endpoint, "storage_key", stored.StorageKey, "bytes", len(body))
		if artifact.notifyChannel != "" && svc.notify != nil {
			// Best effort: the object is stored and the sensor will find it.
			if err := svc.notify(r.Context(), artifact.notifyChannel, stored.StorageKey); err != nil {
				svc.logger.WarnContext(r.Context(), "ingest notification failed", "endpoint", endpoint, "channel", artifact.notifyChannel, "error", err)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ingestResponse{
			StorageBackend: stored.StorageBackend,
			StorageKey:     stored.StorageKey,
			StorageFileID:  stored.StorageFileID,
			StorageURL:     stored.StorageURL,
		})
	})
}

func (svc *ingestService) readSignedBody(w http.ResponseWriter, r *http.Request, endpoint string) ([]byte, string, bool) {
	q := r.URL.Query()
	declaredSHA := q.Get("content_sha256")
	// The signature covers endpoint + content sha + exp, so it authorizes this
	// exact body for this exact endpoint until exp. A failure gets one generic
	// message and the sig never reaches logs.
	if err := svc.signer.VerifyObjectUpload(endpoint, declaredSHA, q.Get("exp"), q.Get("sig")); err != nil {
		svc.logger.WarnContext(r.Context(), "ingest upload link rejected", "endpoint", endpoint, "error", err)
		http.Error(w, "invalid or expired upload link", http.StatusForbidden)
		return nil, "", false
	}
	body, err := readLimited(r.Body, svc.maxBytes)
	if err == errTooLarge {
		http.Error(w, "object too large", http.StatusRequestEntityTooLarge)
		return nil, "", false
	}
	if err != nil {
		http.Error(w, "could not read body", http.StatusBadRequest)
		return nil, "", false
	}
	actualSHA := hex.EncodeToString(sha256Sum(body))
	if actualSHA != declaredSHA {
		svc.logger.WarnContext(r.Context(), "ingest body sha mismatch", "endpoint", endpoint, "declared", declaredSHA, "actual", actualSHA)
		http.Error(w, "content_sha256 does not match body", http.StatusBadRequest)
		return nil, "", false
	}
	return body, actualSHA, true
}

var (
	sha256HexPattern     = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)
	fileExtensionPattern = regexp.MustCompile(`^\.[A-Za-z0-9]{1,16}$`)
)

// decodeResumableFileRequest reads exactly the artifact's fields: its own
// timestamp field plus the file facts. An unknown or missing field is refused,
// so a photo request posted to the memo endpoint cannot be keyed on nothing.
func decodeResumableFileRequest(body []byte, timeField string) (resumableFileRequest, error) {
	var fields map[string]json.RawMessage
	decoder := json.NewDecoder(bytes.NewReader(body))
	if err := decoder.Decode(&fields); err != nil {
		return resumableFileRequest{}, err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return resumableFileRequest{}, fmt.Errorf("trailing data")
	}
	allowed := map[string]bool{timeField: true, "extension": true, "content_type": true, "content_sha256": true, "size_bytes": true}
	for key := range fields {
		if !allowed[key] {
			return resumableFileRequest{}, fmt.Errorf("unknown field %q", key)
		}
	}
	raw, ok := fields[timeField]
	if !ok {
		return resumableFileRequest{}, fmt.Errorf("missing %s", timeField)
	}
	var request resumableFileRequest
	if err := json.Unmarshal(raw, &request.Timestamp); err != nil {
		return resumableFileRequest{}, err
	}
	delete(fields, timeField)
	rest, err := json.Marshal(fields)
	if err != nil {
		return resumableFileRequest{}, err
	}
	if err := json.Unmarshal(rest, &request); err != nil {
		return resumableFileRequest{}, err
	}
	return request, nil
}

func (svc *ingestService) handleResumableFile(w http.ResponseWriter, r *http.Request, artifact resumableFileArtifact) {
	store, ok := svc.stores[artifact.sourceSlug]
	resumableStore, resumable := store.(objectstore.ResumableFileStore)
	if !ok || !resumable {
		http.Error(w, "resumable uploads are unavailable", http.StatusNotImplemented)
		return
	}
	body, _, ok := svc.readSignedBody(w, r, artifact.endpoint)
	if !ok {
		return
	}
	request, err := decodeResumableFileRequest(body, artifact.timeField)
	if err != nil {
		http.Error(w, "invalid resumable upload request", http.StatusBadRequest)
		return
	}
	if !sha256HexPattern.MatchString(request.ContentSHA256) {
		http.Error(w, "invalid content_sha256", http.StatusBadRequest)
		return
	}
	request.ContentSHA256 = strings.ToLower(request.ContentSHA256)
	if request.SizeBytes <= 0 {
		http.Error(w, "size_bytes must be positive", http.StatusBadRequest)
		return
	}
	if !fileExtensionPattern.MatchString(request.Extension) {
		http.Error(w, "invalid extension", http.StatusBadRequest)
		return
	}
	// Wall clock, never shifted to UTC: the date in the key is the local day
	// the photo was taken or the memo recorded.
	stamp, err := parseTimestamp(request.Timestamp)
	if err != nil {
		http.Error(w, "invalid "+artifact.timeField, http.StatusBadRequest)
		return
	}
	contentType := request.ContentType
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	objectKey := fmt.Sprintf(
		"%s/%04d/%02d/%s-%s%s",
		artifact.keyPrefix,
		stamp.Year(),
		int(stamp.Month()),
		stamp.Format("2006-01-02"),
		request.ContentSHA256,
		request.Extension,
	)
	started, err := resumableStore.BeginResumableFileUpload(
		r.Context(),
		objectstore.ResumableFileUploadInput{
			ObjectKey:     objectKey,
			ContentSHA256: request.ContentSHA256,
			ContentType:   contentType,
			SizeBytes:     request.SizeBytes,
			Kind:          artifact.kind,
		},
	)
	if err != nil {
		svc.logger.ErrorContext(r.Context(), "resumable upload initiation failed", "endpoint", artifact.endpoint, "storage_key", objectKey, "error", err)
		http.Error(w, "object store error", http.StatusBadGateway)
		return
	}
	response := resumableFileResponse{
		StorageBackend: store.Backend(),
		StorageKey:     objectKey,
	}
	if started.Existing != nil {
		response.Complete = true
		response.StorageBackend = started.Existing.StorageBackend
		response.StorageKey = started.Existing.StorageKey
		response.StorageFileID = started.Existing.StorageFileID
		response.StorageURL = started.Existing.StorageURL
		svc.logger.InfoContext(r.Context(), "resumable upload dedup hit", "endpoint", artifact.endpoint, "storage_key", response.StorageKey, "bytes", request.SizeBytes)
	} else {
		response.UploadURL = started.UploadURL
		response.ChunkSizeBytes = resumableChunkSizeBytes
		svc.logger.InfoContext(r.Context(), "resumable upload session created", "endpoint", artifact.endpoint, "storage_key", objectKey, "bytes", request.SizeBytes)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(response)
}

func sha256Sum(b []byte) []byte {
	sum := sha256.Sum256(b)
	return sum[:]
}

// --- object key builders (ported from the Python clients) -------------------

var ingestNonSafeRun = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// safeObjectKeyPart mirrors the Python safe_object_key_part: collapse runs of
// disallowed chars to "-", trim leading/trailing "." and "-", cap at 120, and
// fall back to "untitled".
func safeObjectKeyPart(value string) string {
	trimmed := strings.Trim(ingestNonSafeRun.ReplaceAllString(value, "-"), ".-")
	if len(trimmed) > 120 {
		trimmed = trimmed[:120]
	}
	if trimmed == "" {
		return "untitled"
	}
	return trimmed
}

// sanitizeAccountFolder normalizes the uploader-supplied account folder
// segment for manual-finance object keys (lowercase, safe key characters,
// "unsorted" when absent or fully unsafe).
func sanitizeAccountFolder(value string) string {
	part := safeObjectKeyPart(strings.ToLower(strings.TrimSpace(value)))
	if part == "untitled" {
		return "unsorted"
	}
	return part
}

// pythonSuffix mirrors pathlib.PurePath(filename).suffix: the extension
// including its dot, or "" when there is none (a leading-dot-only name, a
// trailing dot, or no dot all yield "").
func pythonSuffix(filename string) string {
	if idx := strings.LastIndexByte(filename, '/'); idx >= 0 {
		filename = filename[idx+1:]
	}
	i := strings.LastIndexByte(filename, '.')
	if i <= 0 || i == len(filename)-1 {
		return ""
	}
	return filename[i:]
}

// parseTimestampUTC parses an ISO-8601 timestamp and converts it to UTC. Used
// where the Python builder calls .astimezone(UTC) before formatting.
func parseTimestampUTC(value string) (time.Time, error) {
	t, err := parseTimestamp(value)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

// parseTimestamp parses an ISO-8601 timestamp, accepting an explicit offset, a
// trailing Z, or a naive value (no offset, treated as wall-clock).
func parseTimestamp(value string) (time.Time, error) {
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, value); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unparseable timestamp %q", value)
}

// batchObjectKey builds the inbox batch key shared by agent-sessions and
// apple-messages:
// <prefix>/batches/YYYY/MM/<YYYYMMDDTHHMMSSZ>-<sha>.jsonl.gz
func batchObjectKey(prefix string, exportedAt time.Time, sha string) string {
	e := exportedAt.UTC()
	return fmt.Sprintf("%s/batches/%04d/%02d/%s-%s.jsonl.gz", prefix, e.Year(), int(e.Month()), e.Format("20060102T150405Z"), sha)
}

func required(q url.Values, key string) (string, error) {
	if v := q.Get(key); v != "" {
		return v, nil
	}
	return "", fmt.Errorf("missing required field %q", key)
}

// museFileExtensionRe is the only extension shape allowed into a Muse blob key.
var museFileExtensionRe = regexp.MustCompile(`^\.[A-Za-z0-9]{1,12}$`)

// withNotify sets the NOTIFY channel a stored object of artifact wakes.
func withNotify(artifact ingestArtifact, channel string) ingestArtifact {
	artifact.notifyChannel = channel
	return artifact
}

// ingestArtifacts is the registry of single-object semantic endpoints.
func ingestArtifacts() []ingestArtifact {
	batch := func(endpoint, slug, prefix, kind string) ingestArtifact {
		return ingestArtifact{
			endpoint:   endpoint,
			sourceSlug: slug,
			kind:       kind,
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				exportedAt, err := required(q, "exported_at")
				if err != nil {
					return ingestBuildResult{}, err
				}
				ts, err := parseTimestampUTC(exportedAt)
				if err != nil {
					return ingestBuildResult{}, err
				}
				return ingestBuildResult{
					objectKey:     batchObjectKey(prefix, ts, sha),
					contentType:   "application/gzip",
					appProperties: map[string]string{"batch_sha256": sha, "exported_at": exportedAt},
				}, nil
			},
		}
	}
	return []ingestArtifact{
		withNotify(batch("/ingest/agent-sessions/batch", "agent_sessions", "agent-sessions/inbox", "agent_sessions_export_batch"), agentSessionsLandingChannel),
		batch("/ingest/apple-contacts/batch", "apple_contacts", "apple-contacts/inbox", "apple_contact_export_batch"),
		batch("/ingest/apple-messages/batch", "apple_messages", "apple-messages/inbox", "apple_message_export_batch"),
		batch("/ingest/browser-history/batch", "browser_history", "browser-history/inbox", "browser_history_export_batch"),
		batch("/ingest/x/batch", "x", "x/inbox", "x_export_batch"),
		batch("/ingest/android-notifications/batch", "android_notifications", "android-notifications/inbox", "android_notification_export_batch"),
		batch("/ingest/android-messages/batch", "android_messages", "android-messages/inbox", "android_message_export_batch"),
		batch("/ingest/android-screen-time/batch", "android_screen_time", "android-screen-time/inbox", "android_screen_time_export_batch"),
		batch("/ingest/android-location/batch", "android_location", "android-location/inbox", "android_location_export_batch"),
		batch("/ingest/openwhoop/batch", "openwhoop", "openwhoop/inbox", "openwhoop_export_batch"),
		batch("/ingest/scans/batch", "scans", "scans/inbox", "scan_export_batch"),
		// --- muse: a workspace file whose bytes do not ride inline in a batch
		{
			endpoint: "/ingest/muse/file",
			// The Muse uploader's transcripts and text files travel as
			// agent-sessions batches, so its binaries share that store (and
			// Drive folder) rather than needing a folder of their own. Nothing
			// reads these by kind: base_muse.files carries the pointer.
			sourceSlug: "agent_sessions",
			kind:       "muse_file_blob",
			// Content-addressed: an unchanged file re-sent is the same object.
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				extension := q.Get("extension")
				if !museFileExtensionRe.MatchString(extension) {
					extension = ""
				}
				return ingestBuildResult{
					objectKey:     fmt.Sprintf("muse/files/%s/%s%s", sha[:2], sha, strings.ToLower(extension)),
					contentType:   q.Get("content_type"),
					appProperties: map[string]string{},
				}, nil
			},
		},
		{
			endpoint:   "/ingest/apple-messages/attachment",
			sourceSlug: "apple_messages",
			kind:       "apple_message_attachment",
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				attachmentGUID, err := required(q, "attachment_guid")
				if err != nil {
					return ingestBuildResult{}, err
				}
				messageGUID := q.Get("message_guid")
				contentType := q.Get("content_type")
				created, err := parseTimestampUTC(q.Get("created_at"))
				if err != nil || created.Year() == 1970 {
					created = now
				}
				suffix := pythonSuffix(q.Get("filename"))
				if suffix == "" {
					suffix = ".bin"
				}
				key := fmt.Sprintf("apple-messages/inbox/attachments/%04d/%02d/%s-%s-%s%s",
					created.Year(), int(created.Month()), created.Format("2006-01-02"), safeObjectKeyPart(attachmentGUID), sha, suffix)
				return ingestBuildResult{
					objectKey:     key,
					contentType:   contentType,
					appProperties: map[string]string{"attachment_guid": attachmentGUID, "message_guid": messageGUID},
				}, nil
			},
		},
		// --- voice memos: resumable audio session + JSON metadata sidecar ---
		// The audio is a resumableFileArtifact (resumableFileArtifacts).
		{
			endpoint:   "/ingest/voice-memos/metadata",
			sourceSlug: "apple_voice_memos",
			kind:       "voice_memo_metadata",
			isJSON:     true,
			// Deduped by (audio sha, recorded_at) via SourceContentSHA256, so a
			// re-run whose json differs only in uploaded_at does not dup, while
			// a sidecar correcting recorded_at does land.
			notifyChannel: voiceMemoLandingChannel,
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				// The sidecar shares the audio's basename, which is keyed by the
				// AUDIO sha (not this JSON's sha).
				audioSHA, err := required(q, "audio_content_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				recordedAt, err := parseTimestamp(q.Get("recorded_at"))
				if err != nil {
					return ingestBuildResult{}, fmt.Errorf("invalid recorded_at: %w", err)
				}
				key := fmt.Sprintf("apple-voice-memos/inbox/%04d/%02d/%s-%s.json",
					recordedAt.Year(), int(recordedAt.Month()), recordedAt.Format("2006-01-02"), audioSHA)
				return ingestBuildResult{objectKey: key, sourceContentSHA: voiceMemoMetadataDedupSHA(audioSHA, recordedAt), appProperties: map[string]string{}}, nil
			},
		},
		// --- Google Recorder (Pixel): resumable audio session + JSON sidecar --
		// The audio is a resumableFileArtifact (resumableFileArtifacts).
		{
			endpoint:   "/ingest/google-recorder/metadata",
			sourceSlug: "google_recorder",
			kind:       "google_recorder_metadata",
			isJSON:     true,
			// Deduped by the client's sha over the sidecar without its upload
			// time: a rename in Recorder keeps the audio and changes the title,
			// and must land, while a re-send of an unchanged sidecar must not.
			notifyChannel: voiceMemoLandingChannel,
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				audioSHA, err := required(q, "audio_content_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				dedupSHA, err := required(q, "metadata_dedup_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				if !sha256HexPattern.MatchString(dedupSHA) {
					return ingestBuildResult{}, fmt.Errorf("metadata_dedup_sha256 must be a hex sha256")
				}
				recordedAt, err := parseTimestamp(q.Get("recorded_at"))
				if err != nil {
					return ingestBuildResult{}, fmt.Errorf("invalid recorded_at: %w", err)
				}
				key := fmt.Sprintf("google-recorder/inbox/%04d/%02d/%s-%s.json",
					recordedAt.Year(), int(recordedAt.Month()), recordedAt.Format("2006-01-02"), safeObjectKeyPart(audioSHA))
				return ingestBuildResult{objectKey: key, sourceContentSHA: dedupSHA, appProperties: map[string]string{}}, nil
			},
		},
		{
			endpoint:   "/ingest/android-call-recordings/metadata",
			sourceSlug: "android_call_recordings",
			kind:       "android_call_recordings_metadata",
			isJSON:     true,
			// Deduped by the client's sha over the sidecar without its upload
			// time: corrected metadata lands while unchanged sidecars deduplicate.
			notifyChannel: voiceMemoLandingChannel,
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				audioSHA, err := required(q, "audio_content_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				dedupSHA, err := required(q, "metadata_dedup_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				if !sha256HexPattern.MatchString(dedupSHA) {
					return ingestBuildResult{}, fmt.Errorf("metadata_dedup_sha256 must be a hex sha256")
				}
				recordedAt, err := parseTimestamp(q.Get("recorded_at"))
				if err != nil {
					return ingestBuildResult{}, fmt.Errorf("invalid recorded_at: %w", err)
				}
				key := fmt.Sprintf("android-call-recordings/inbox/%04d/%02d/%s-%s.json",
					recordedAt.Year(), int(recordedAt.Month()), recordedAt.Format("2006-01-02"), safeObjectKeyPart(audioSHA))
				return ingestBuildResult{objectKey: key, sourceContentSHA: dedupSHA, appProperties: map[string]string{}}, nil
			},
		},
		{
			endpoint:   "/ingest/android-voicemails/metadata",
			sourceSlug: "android_voicemails",
			kind:       "android_voicemails_metadata",
			isJSON:     true,
			// Deduped by the client's sha over the sidecar without its upload
			// time: a voicemail marked read or transcribed later lands a new
			// sidecar, while an unchanged one deduplicates.
			notifyChannel: voiceMemoLandingChannel,
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				audioSHA, err := required(q, "audio_content_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				dedupSHA, err := required(q, "metadata_dedup_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				if !sha256HexPattern.MatchString(dedupSHA) {
					return ingestBuildResult{}, fmt.Errorf("metadata_dedup_sha256 must be a hex sha256")
				}
				recordedAt, err := parseTimestamp(q.Get("recorded_at"))
				if err != nil {
					return ingestBuildResult{}, fmt.Errorf("invalid recorded_at: %w", err)
				}
				key := fmt.Sprintf("android-voicemails/inbox/%04d/%02d/%s-%s.json",
					recordedAt.Year(), int(recordedAt.Month()), recordedAt.Format("2006-01-02"), safeObjectKeyPart(audioSHA))
				return ingestBuildResult{objectKey: key, sourceContentSHA: dedupSHA, appProperties: map[string]string{}}, nil
			},
		},
		// --- photos: resumable file session + JSON metadata envelope ----------
		{
			// A screenshot, unlike a photo, comes through the app so that the
			// screen guard reads it before a byte is stored; the resumable
			// session sends bytes straight to Drive.
			endpoint:   "/ingest/photos/screenshot",
			sourceSlug: "photos",
			kind:       "photo_file",
			guarded:    true,
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				capturedAt, err := parseTimestamp(q.Get("captured_at"))
				if err != nil {
					return ingestBuildResult{}, fmt.Errorf("invalid captured_at: %w", err)
				}
				extension, contentType := q.Get("extension"), q.Get("content_type")
				if !fileExtensionPattern.MatchString(extension) {
					return ingestBuildResult{}, fmt.Errorf("invalid extension")
				}
				if !strings.HasPrefix(contentType, "image/") {
					return ingestBuildResult{}, fmt.Errorf("content_type must be an image")
				}
				key := fmt.Sprintf("photos/inbox/%04d/%02d/%s-%s%s",
					capturedAt.Year(), int(capturedAt.Month()), capturedAt.Format("2006-01-02"), sha, extension)
				return ingestBuildResult{objectKey: key, contentType: contentType, appProperties: map[string]string{}}, nil
			},
		},
		{
			endpoint:   "/ingest/photos/metadata",
			sourceSlug: "photos",
			kind:       "photo_metadata",
			isJSON:     true,
			// Deduped by the PROVENANCE sha — sha256 over
			// (source|account|native_id|role|file_sha) — not the file sha: the
			// same bytes can arrive from two photo sources and both envelopes
			// must survive, while a re-run of one source (whose envelope JSON
			// differs only in uploaded_at) must not dup.
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				fileSHA, err := required(q, "file_content_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				dedupSHA, err := required(q, "metadata_dedup_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				capturedAt, err := parseTimestamp(q.Get("captured_at"))
				if err != nil {
					return ingestBuildResult{}, fmt.Errorf("invalid captured_at: %w", err)
				}
				key := fmt.Sprintf("photos/inbox/%04d/%02d/%s-%s.json",
					capturedAt.Year(), int(capturedAt.Month()), capturedAt.Format("2006-01-02"), dedupSHA)
				return ingestBuildResult{
					objectKey:        key,
					sourceContentSHA: dedupSHA,
					appProperties:    map[string]string{"file_content_sha256": fileSHA},
				}, nil
			},
		},
		// --- manual finance: uploaded document blob + JSON metadata envelope
		{
			endpoint:   "/ingest/manual-finance/file",
			sourceSlug: "manual_finance",
			kind:       "manual_finance_document",
			// Deduped by content sha: re-uploading the same statement is a
			// no-op. Keys are account-keyed (the uploader's folder-per-account
			// organization) with a content-addressed suffix.
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				modifiedAt, err := parseTimestamp(q.Get("modified_at"))
				if err != nil {
					return ingestBuildResult{}, fmt.Errorf("invalid modified_at: %w", err)
				}
				folder := sanitizeAccountFolder(q.Get("account_folder"))
				key := fmt.Sprintf("manual-finance/inbox/%s/%s-%s%s",
					folder, modifiedAt.Format("2006-01-02"), sha, q.Get("extension"))
				return ingestBuildResult{objectKey: key, contentType: q.Get("content_type"), appProperties: map[string]string{}}, nil
			},
		},
		{
			endpoint:   "/ingest/manual-finance/metadata",
			sourceSlug: "manual_finance",
			kind:       "manual_finance_metadata",
			isJSON:     true,
			// Deduped by the provenance sha (photos pattern): a re-upload of
			// the same document claim (envelope differing only in uploaded_at
			// or original_path) must not dup.
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				fileSHA, err := required(q, "file_content_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				dedupSHA, err := required(q, "metadata_dedup_sha256")
				if err != nil {
					return ingestBuildResult{}, err
				}
				modifiedAt, err := parseTimestamp(q.Get("modified_at"))
				if err != nil {
					return ingestBuildResult{}, fmt.Errorf("invalid modified_at: %w", err)
				}
				folder := sanitizeAccountFolder(q.Get("account_folder"))
				key := fmt.Sprintf("manual-finance/inbox/%s/%s-%s.json",
					folder, modifiedAt.Format("2006-01-02"), dedupSHA)
				return ingestBuildResult{
					objectKey:        key,
					sourceContentSHA: dedupSHA,
					appProperties:    map[string]string{"file_content_sha256": fileSHA},
				}, nil
			},
		},
		// --- apple notes: body HTML + attachments + JSON revision metadata
		{
			endpoint:   "/ingest/apple-notes/body",
			sourceSlug: "apple_notes",
			kind:       "apple_note_body_html",
			// Deduped by html content sha (stable per revision body).
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				base, err := appleNotesRevisionBase(q)
				if err != nil {
					return ingestBuildResult{}, err
				}
				return ingestBuildResult{
					objectKey:     base + ".html",
					contentType:   "text/html",
					appProperties: map[string]string{"note_id": q.Get("note_id"), "revision_id": q.Get("revision_id")},
				}, nil
			},
		},
		{
			endpoint:   "/ingest/apple-notes/attachment",
			sourceSlug: "apple_notes",
			kind:       "apple_note_attachment",
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				base, err := appleNotesRevisionBase(q)
				if err != nil {
					return ingestBuildResult{}, err
				}
				attachmentID, err := required(q, "attachment_id")
				if err != nil {
					return ingestBuildResult{}, err
				}
				suffix := pythonSuffix(q.Get("filename"))
				if suffix == "" {
					suffix = ".bin"
				}
				key := fmt.Sprintf("%s/attachments/%s-%s%s", base, safeObjectKeyPart(attachmentID), sha, suffix)
				return ingestBuildResult{
					objectKey:   key,
					contentType: q.Get("content_type"),
					appProperties: map[string]string{
						"note_id":       q.Get("note_id"),
						"revision_id":   q.Get("revision_id"),
						"attachment_id": attachmentID,
					},
				}, nil
			},
		},
		{
			endpoint:     "/ingest/apple-notes/revision",
			sourceSlug:   "apple_notes",
			kind:         "apple_note_revision_metadata",
			isJSON:       true,
			skipExisting: true,
			build: func(q url.Values, sha string, now time.Time) (ingestBuildResult, error) {
				base, err := appleNotesRevisionBase(q)
				if err != nil {
					return ingestBuildResult{}, err
				}
				return ingestBuildResult{
					objectKey: base + ".json",
					appProperties: map[string]string{
						"note_id":             q.Get("note_id"),
						"revision_id":         q.Get("revision_id"),
						"note_content_sha256": q.Get("note_content_sha256"),
					},
				}, nil
			},
		},
	}
}

// appleNotesRevisionBase mirrors the Python revision_object_key_base:
// apple-notes/inbox/YYYY/MM/<safe note_id>/<revision_id> (modified_at in UTC).
func appleNotesRevisionBase(q url.Values) (string, error) {
	noteID, err := required(q, "note_id")
	if err != nil {
		return "", err
	}
	revisionID, err := required(q, "revision_id")
	if err != nil {
		return "", err
	}
	modified, err := parseTimestampUTC(q.Get("modified_at"))
	if err != nil {
		return "", fmt.Errorf("invalid modified_at: %w", err)
	}
	return fmt.Sprintf("apple-notes/inbox/%04d/%02d/%s/%s", modified.Year(), int(modified.Month()), safeObjectKeyPart(noteID), revisionID), nil
}

// errTooLarge is returned by readLimited when the body exceeds the cap.
var errTooLarge = fmt.Errorf("object exceeds size limit")

// readLimited reads up to maxBytes from r, returning errTooLarge if there are
// more bytes than the cap allows. A non-positive maxBytes means no limit.
func readLimited(r io.Reader, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return io.ReadAll(r)
	}
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, errTooLarge
	}
	return data, nil
}
