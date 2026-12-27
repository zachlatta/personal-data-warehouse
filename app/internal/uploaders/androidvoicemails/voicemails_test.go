package androidvoicemails

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// The calls table as Android 17's call log provider creates it, cut to the
// columns the reader touches plus a few it only copies.
const callsDDL = `CREATE TABLE calls (_id INTEGER PRIMARY KEY AUTOINCREMENT, number TEXT, presentation INTEGER NOT NULL DEFAULT 1,
	date INTEGER, duration INTEGER, type INTEGER, new INTEGER, name TEXT, numbertype INTEGER, countryiso TEXT,
	voicemail_uri TEXT, is_read INTEGER, geocoded_location TEXT, subscription_component_name TEXT, subscription_id TEXT,
	last_modified INTEGER DEFAULT 0, _data TEXT, has_content INTEGER, mime_type TEXT, source_data TEXT, source_package TEXT,
	transcription TEXT, transcription_state INTEGER NOT NULL DEFAULT 0, deleted INTEGER NOT NULL DEFAULT 0,
	is_omtp_voicemail INTEGER NOT NULL DEFAULT 0, photo_blob BLOB)`

const privateNumber = "+15550100100"
const privateName = "Example Caller"
const privateTranscript = "Hi it is Example Caller about the invoice"

// 2024-01-02T03:04:05Z
const leftAtMS = int64(1704164645000)

type provider struct {
	dir string
	db  *sql.DB
	t   *testing.T
}

func newProvider(t *testing.T) *provider {
	t.Helper()
	dir := t.TempDir()
	for _, sub := range []string{"databases", "app_voicemail-data"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	db, err := common.OpenSQLite(filepath.Join(dir, "databases", databaseName))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	// The provider's own journal mode, not WAL.
	for _, statement := range []string{"PRAGMA journal_mode=DELETE", callsDDL} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	return &provider{dir: dir, db: db, t: t}
}

// voicemail inserts a voicemail row and, when audio is non-empty, its file
// aged a minute so it is settled.
func (p *provider) voicemail(id int64, at int64, file, audio string, extra map[string]any) {
	p.t.Helper()
	columns := map[string]any{"_id": id, "number": privateNumber, "presentation": 1, "date": at, "duration": 40, "type": VoicemailType,
		"new": 0, "name": privateName, "countryiso": "US", "is_read": 1, "geocoded_location": "Example City, ST",
		"subscription_id": "2", "_data": "/data/user/0/com.android.providers.contacts/app_voicemail-data/" + file,
		"has_content": 1, "mime_type": "audio/amr", "source_data": "321", "source_package": "com.google.android.dialer",
		"transcription": privateTranscript, "is_omtp_voicemail": 1, "photo_blob": []byte{1, 2, 3}}
	for k, v := range extra {
		columns[k] = v
	}
	var names, marks []string
	var values []any
	for k, v := range columns {
		names = append(names, k)
		marks = append(marks, "?")
		values = append(values, v)
	}
	if _, err := p.db.Exec("INSERT INTO calls ("+strings.Join(names, ",")+") VALUES ("+strings.Join(marks, ",")+")", values...); err != nil {
		p.t.Fatal(err)
	}
	if audio != "" {
		path := filepath.Join(p.dir, "app_voicemail-data", file)
		if err := os.WriteFile(path, []byte(audio), 0o600); err != nil {
			p.t.Fatal(err)
		}
		old := time.Now().Add(-time.Minute)
		if err := os.Chtimes(path, old, old); err != nil {
			p.t.Fatal(err)
		}
	}
}

type fakeUpload struct {
	audio, metadata int
	fail            string
	types, exts     []string
	payloads        []map[string]any
}

func (f *fakeUpload) UploadAndroidVoicemailsAudio(path, recordedAt, ext, contentType, sha string) (ingestclient.StoredObject, error) {
	f.audio++
	f.types = append(f.types, contentType)
	f.exts = append(f.exts, ext)
	if f.fail == "audio" {
		return ingestclient.StoredObject{}, errors.New(privateNumber)
	}
	return ingestclient.StoredObject{}, nil
}

func (f *fakeUpload) UploadAndroidVoicemailsMetadata(p map[string]any, recordedAt, sha, dedup string) (ingestclient.StoredObject, error) {
	f.metadata++
	f.payloads = append(f.payloads, p)
	if f.fail == "metadata" {
		return ingestclient.StoredObject{}, errors.New(privateNumber)
	}
	return ingestclient.StoredObject{}, nil
}

func (p *provider) runner(client Uploader) *Runner {
	p.t.Helper()
	state, err := OpenState(filepath.Join(p.t.TempDir(), "ledger.sqlite"))
	if err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { state.Close() })
	return &Runner{ProviderDir: p.dir, ScratchDir: p.t.TempDir(), State: state, Client: client, Account: "owner@example.com", Device: "example-phone"}
}

func assertPrivate(t *testing.T, text string) {
	t.Helper()
	for _, secret := range []string{privateNumber, privateName, privateTranscript, "voicemail-private"} {
		if strings.Contains(text, secret) {
			t.Fatalf("private value leaked: %q", text)
		}
	}
}

// This fixture is consumed by Python's row-mapping test; compare it with the
// real reader and BuildMetadata so the two sides cannot drift apart.
func TestVoicemailMetadataFixture(t *testing.T) {
	t.Parallel()
	p := newProvider(t)
	p.voicemail(900, leftAtMS, "voicemail1000000000000000001", "#!AMR\nexample", nil)
	voicemails, invalid, err := ReadVoicemails(p.dir, t.TempDir())
	if err != nil || invalid != 0 || len(voicemails) != 1 {
		t.Fatalf("read fixture: %v invalid=%d", err, invalid)
	}
	v := voicemails[0]
	v.ModifiedAt = time.UnixMilli(leftAtMS + 90_000).UTC()
	got := BuildMetadata("owner@example.com", "example-phone", v, strings.Repeat("a", 64), time.UnixMilli(leftAtMS+120_000).UTC())
	encoded, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if path := os.Getenv("PDW_WRITE_VOICEMAIL_FIXTURE"); path != "" {
		if err := os.WriteFile(path, append(encoded, '\n'), 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile("../../../../tests/fixtures/android_voicemails_metadata.json")
	if err != nil {
		t.Fatal(err)
	}
	var want, actual map[string]any
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &actual); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(actual, want) {
		t.Fatalf("Python's voicemail sidecar fixture differs from BuildMetadata:\n%s", encoded)
	}
}

func TestReadsVoicemailsFromACopyAndParsesTheCallLogRow(t *testing.T) {
	t.Parallel()
	p := newProvider(t)
	p.voicemail(900, leftAtMS, "voicemail1", "#!AMR\none", nil)
	p.voicemail(901, leftAtMS+3_600_000, "voicemail2", "#!AMR\ntwo", map[string]any{"name": nil, "is_read": 0, "new": 1})
	// An ordinary missed call is not a voicemail.
	p.voicemail(902, leftAtMS+7_200_000, "", "", map[string]any{"type": 3, "_data": nil, "has_content": nil, "mime_type": nil})
	before, err := os.ReadDir(filepath.Join(p.dir, "databases"))
	if err != nil {
		t.Fatal(err)
	}
	voicemails, invalid, err := ReadVoicemails(p.dir, t.TempDir())
	if err != nil || invalid != 0 || len(voicemails) != 2 {
		t.Fatalf("read: %v invalid=%d n=%d", err, invalid, len(voicemails))
	}
	after, err := os.ReadDir(filepath.Join(p.dir, "databases"))
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != len(after) {
		t.Fatal("reading created a file beside the provider's live database")
	}
	newest, older := voicemails[0], voicemails[1]
	if newest.ID != fmt.Sprintf("%d-901", leftAtMS+3_600_000) || older.ID != fmt.Sprintf("%d-900", leftAtMS) {
		t.Fatalf("ids/order: %s %s", newest.ID, older.ID)
	}
	if !older.Ready || !older.Exists || older.Extension != ".amr" || older.ContentType != "audio/amr" || older.DurationMS != 40_000 {
		t.Fatalf("older: %+v", older)
	}
	if !older.EndedAt.Equal(older.CreatedAt.Add(40 * time.Second)) {
		t.Fatal("a voicemail ends its duration after it was left")
	}
	if older.Title != "Voicemail from "+privateName || newest.Title != "Voicemail from "+privateNumber {
		t.Fatalf("titles: %q %q", older.Title, newest.Title)
	}
	if newest.Fields["is_new"] != true || newest.Fields["is_read"] != false || older.Fields["provider_transcription"] != privateTranscript {
		t.Fatalf("fields: %v", newest.Fields)
	}
	if older.Raw["photo_blob"] != nil || older.Raw["source_data"] != "321" || older.Raw["number"] != privateNumber {
		t.Fatalf("raw row: %v", older.Raw)
	}
}

func TestWithheldCallerHasNoNumberAndUnknownTitle(t *testing.T) {
	t.Parallel()
	p := newProvider(t)
	p.voicemail(1, leftAtMS, "voicemail1", "#!AMR\none", map[string]any{"presentation": 2, "number": "", "name": nil})
	voicemails, _, err := ReadVoicemails(p.dir, t.TempDir())
	if err != nil || len(voicemails) != 1 {
		t.Fatal(err)
	}
	if len(voicemails[0].Fields["phone_numbers"].([]string)) != 0 || voicemails[0].Title != "Voicemail from an unknown caller" {
		t.Fatalf("withheld: %v %q", voicemails[0].Fields, voicemails[0].Title)
	}
}

func TestUploadsOnceThenOnlyANewSidecarWhenTheRowChanges(t *testing.T) {
	t.Parallel()
	p := newProvider(t)
	p.voicemail(900, leftAtMS, "voicemail1", "#!AMR\none", map[string]any{"is_read": 0})
	client := &fakeUpload{}
	r := p.runner(client)
	summary, err := r.Sync()
	if err != nil || summary.AudioUploaded != 1 || summary.MetadataUploaded != 1 {
		t.Fatalf("first: %+v %v", summary, err)
	}
	if client.types[0] != "audio/amr" || client.exts[0] != ".amr" {
		t.Fatalf("audio type: %v %v", client.types, client.exts)
	}
	if want := common.ISOFormat(time.UnixMilli(leftAtMS).UTC().Add(40 * time.Second)); summary.NewestFinishedAt != want {
		t.Fatalf("newest finished %q, want %q", summary.NewestFinishedAt, want)
	}
	if summary, err = r.Sync(); err != nil || summary.Skipped != 1 || client.audio != 1 || client.metadata != 1 {
		t.Fatalf("resend: %+v %v", summary, err)
	}
	// Zach listens to it: the read state is the only change.
	if _, err := p.db.Exec("UPDATE calls SET is_read = 1 WHERE _id = 900"); err != nil {
		t.Fatal(err)
	}
	if summary, err = r.Sync(); err != nil || client.audio != 1 || client.metadata != 2 {
		t.Fatalf("read state: %+v %v", summary, err)
	}
	if client.payloads[1]["recording"].(map[string]any)["is_read"] != true {
		t.Fatal("the new sidecar must carry the new read state")
	}
	// Deleting it on the phone sends nothing and tombstones nothing.
	if _, err := p.db.Exec("UPDATE calls SET deleted = 1 WHERE _id = 900"); err != nil {
		t.Fatal(err)
	}
	if summary, err = r.Sync(); err != nil || summary.Seen != 0 || client.metadata != 2 {
		t.Fatalf("deleted: %+v %v", summary, err)
	}
}

func TestNotYetDownloadedMissingAndUnsettledAudioWait(t *testing.T) {
	t.Parallel()
	p := newProvider(t)
	p.voicemail(1, leftAtMS, "voicemail1", "", map[string]any{"has_content": 0})
	p.voicemail(2, leftAtMS+1, "voicemail2", "", nil)
	p.voicemail(3, leftAtMS+2, "voicemail3", "#!AMR\nthree", nil)
	now := time.Now().UTC()
	if err := os.Chtimes(filepath.Join(p.dir, "app_voicemail-data", "voicemail3"), now, now); err != nil {
		t.Fatal(err)
	}
	client := &fakeUpload{}
	r := p.runner(client)
	r.Now = func() time.Time { return now }
	summary, err := r.Sync()
	if err != nil || summary.NotDownloaded != 1 || summary.Missing != 1 || summary.Unsettled != 1 || client.audio != 0 {
		t.Fatalf("waiting: %+v %v", summary, err)
	}
	if summary.NewestFinishedAt != "" {
		t.Fatal("an unsettled voicemail is not yet on the phone's inventory")
	}
}

func TestUnknownAudioTypeIsInvalidAndDoesNotBlockOthers(t *testing.T) {
	t.Parallel()
	p := newProvider(t)
	p.voicemail(1, leftAtMS, "voicemail1", "bytes", map[string]any{"mime_type": "application/x-private"})
	p.voicemail(2, leftAtMS+1, "voicemail2", "#!AMR\ntwo", nil)
	client := &fakeUpload{}
	summary, err := p.runner(client).Sync()
	if err == nil || summary.Invalid != 1 || client.audio != 1 {
		t.Fatalf("invalid: %+v %v", summary, err)
	}
	assertPrivate(t, err.Error())
}

func TestAMidWriteJournalIsRetriedAndThenFails(t *testing.T) {
	t.Parallel()
	p := newProvider(t)
	p.voicemail(1, leftAtMS, "voicemail1", "#!AMR\none", nil)
	if err := os.WriteFile(filepath.Join(p.dir, "databases", databaseName+"-journal"), []byte("hot"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadVoicemails(p.dir, t.TempDir()); err == nil || !strings.Contains(err.Error(), "mid-write") {
		t.Fatalf("hot journal: %v", err)
	}
	if err := os.WriteFile(filepath.Join(p.dir, "databases", databaseName+"-journal"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if voicemails, _, err := ReadVoicemails(p.dir, t.TempDir()); err != nil || len(voicemails) != 1 {
		t.Fatalf("an empty persisted journal is not a write: %v", err)
	}
}

func TestMissingDatabaseNamesTheProblem(t *testing.T) {
	t.Parallel()
	if _, _, err := ReadVoicemails(t.TempDir(), t.TempDir()); err == nil || !strings.Contains(err.Error(), "call log database is not at") {
		t.Fatalf("missing database: %v", err)
	}
}

func TestFailureStopsSerialUploadsAndNeverLeaksIdentity(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"audio", "metadata"} {
		t.Run(failure, func(t *testing.T) {
			p := newProvider(t)
			p.voicemail(1, leftAtMS, "voicemail-private1", "#!AMR\none", nil)
			p.voicemail(2, leftAtMS+1, "voicemail-private2", "#!AMR\ntwo", nil)
			client := &fakeUpload{fail: failure}
			r := p.runner(client)
			var logs bytes.Buffer
			r.Logger = common.NewWriterLogger(&logs)
			_, err := r.Sync()
			if err == nil || client.audio != 1 || client.metadata > 1 {
				t.Fatalf("serial failure: %+v %v", client, err)
			}
			assertPrivate(t, err.Error())
			assertPrivate(t, logs.String())
		})
	}
}

func TestDryRunCLINeverLeaksIdentityAndHonoursTheLimit(t *testing.T) {
	t.Parallel()
	p := newProvider(t)
	for i := int64(1); i <= 3; i++ {
		p.voicemail(i, leftAtMS+i, fmt.Sprintf("voicemail-private%d", i), fmt.Sprintf("#!AMR\n%d", i), nil)
	}
	project := t.TempDir()
	var out, stderr bytes.Buffer
	getenv := func(key string) string {
		switch key {
		case "PDW_INGEST_PROJECT_DIR":
			return project
		case "TMPDIR":
			return project
		}
		return ""
	}
	code := Run([]string{"--dry-run", "--limit", "1", "--provider-dir", p.dir,
		"--state-file", filepath.Join(project, "state.sqlite"), "--lock-file", filepath.Join(project, "lock")},
		nil, &out, &stderr, getenv, ingestclient.Config{})
	if code != 0 || !strings.Contains(out.String(), "audio=1 sidecars=1") || !strings.Contains(out.String(), "remaining=2") {
		t.Fatalf("dry run: code=%d stdout=%s stderr=%s", code, out.String(), stderr.String())
	}
	if !strings.Contains(out.String(), "heartbeat_device=pichu") || !strings.Contains(out.String(), "newest_finished_at=2024-01-02T03:04:45") {
		t.Fatalf("heartbeat lines: %s", out.String())
	}
	assertPrivate(t, out.String()+stderr.String())
}
