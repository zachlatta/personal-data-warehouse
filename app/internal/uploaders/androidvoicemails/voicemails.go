// Package androidvoicemails is `pdw ingest android-voicemails`: it ships the
// visual voicemails the phone's dialer downloaded to the app, from the phone.
//
// It runs as root on the rooted Pixel (a Magisk service starts it, see
// bin/voicemails-upload-android). Android keeps every visual voicemail in the
// call log provider: one row of calllog.db's `calls` table with type 4
// (CallLog.Calls.VOICEMAIL_TYPE) per message, and the audio the dialer fetched
// from the carrier's voicemail server in the provider's private
// app_voicemail-data directory (`_data`). On the Pixel the dialer is Google's
// Phone app (com.google.android.dialer) over OMTP visual voicemail, with
// AMR-NB audio.
//
// Everything the warehouse records about a voicemail comes from that row: the
// caller's number and cached contact name, when it was left (`date`, epoch
// milliseconds UTC), its length, the read state and any transcription the
// dialer stored. The audio is sent unchanged.
package androidvoicemails

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// DefaultProviderDir is the call log provider's data directory (user 0).
const DefaultProviderDir = "/data/data/com.android.providers.contacts"

// VoicemailType is CallLog.Calls.VOICEMAIL_TYPE.
const VoicemailType = 4

const databaseName = "calllog.db"

// audioTypes maps the provider's mime_type to the extension the stored object
// carries. A type outside this list is counted invalid, loudly, rather than
// sent under a guessed name.
var audioTypes = map[string]string{
	"audio/amr":    ".amr",
	"audio/3gpp":   ".amr",
	"audio/amr-wb": ".awb",
	"audio/mp4":    ".m4a",
	"audio/mpeg":   ".mp3",
	"audio/ogg":    ".ogg",
	"audio/wav":    ".wav",
	"audio/x-wav":  ".wav",
}

// Voicemail is one voicemail row of the call log with its audio file.
type Voicemail struct {
	ID          string // the warehouse recording_id: "<date ms>-<call log _id>"
	CallLogID   int64
	Title       string
	Path        string
	Extension   string
	ContentType string
	CreatedAt   time.Time // when the caller left it (`date`)
	EndedAt     time.Time
	ModifiedAt  time.Time // the audio file's mtime
	DurationMS  int64
	SizeBytes   int64
	// Ready is false until the dialer has downloaded the audio (has_content).
	Ready  bool
	Exists bool
	// ReadErr is why the audio could not be looked at; audio that is gone is only not Exists.
	ReadErr error
	Fields  map[string]any
	// Raw is the call log row as the provider stored it, BLOBs as "<N bytes>".
	Raw map[string]any
}

// ReadVoicemails reads every voicemail, newest first, from a copy of the call
// log database made in scratchDir.
//
// The live database is never opened. The provider holds it under its own uid
// with a rollback journal; a copy taken while it writes can be torn, so a copy
// is accepted only when the journal was empty before and after, and the copy
// passes quick_check. Otherwise it is taken again.
func ReadVoicemails(providerDir, scratchDir string) ([]Voicemail, int, error) {
	databases := filepath.Join(providerDir, "databases")
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		voicemails, invalid, err := readCopy(databases, filepath.Join(scratchDir, fmt.Sprintf("copy-%d", attempt)), providerDir)
		if err == nil {
			return voicemails, invalid, nil
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, fmt.Errorf("the call log database is not at %s (is this Android, and has the storage been unlocked?)", databases)
		}
		lastErr = err
		time.Sleep(200 * time.Millisecond)
	}
	return nil, 0, lastErr
}

func journalBytes(path string) int64 {
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.Size()
}

func readCopy(databases, copyDir, providerDir string) ([]Voicemail, int, error) {
	if err := os.MkdirAll(copyDir, 0o700); err != nil {
		return nil, 0, err
	}
	defer os.RemoveAll(copyDir)
	live := filepath.Join(databases, databaseName)
	if _, err := os.Stat(live); err != nil {
		return nil, 0, err
	}
	journal := live + "-journal"
	if journalBytes(journal) > 0 {
		return nil, 0, errors.New("the call log database is mid-write (its journal is not empty)")
	}
	copied := filepath.Join(copyDir, databaseName)
	if err := copyFile(live, copied); err != nil {
		return nil, 0, err
	}
	// A WAL, should a future Android switch the provider to one, carries
	// committed rows the main file does not have yet.
	if err := copyFile(live+"-wal", copied+"-wal"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, 0, err
	}
	if journalBytes(journal) > 0 {
		return nil, 0, errors.New("the call log database was written while it was copied")
	}
	db, err := common.OpenSQLite(copied)
	if err != nil {
		return nil, 0, err
	}
	defer db.Close()
	check, err := common.Query(db, "PRAGMA quick_check")
	if err != nil {
		return nil, 0, fmt.Errorf("check copy of the call log database: %w", err)
	}
	if len(check) != 1 || check[0].String("quick_check") != "ok" {
		return nil, 0, errors.New("copy of the call log database failed its integrity check")
	}
	tables, err := common.TableNames(db)
	if err != nil {
		return nil, 0, err
	}
	if !tables["calls"] {
		return nil, 0, errors.New("the call log database has no calls table; its schema changed")
	}
	// SELECT * keeps every column the provider has, so the warehouse holds the
	// row as Android stored it; the parsed fields below are copies.
	rows, err := common.Query(db, "SELECT * FROM calls WHERE type = ? ORDER BY date DESC, _id DESC", VoicemailType)
	if err != nil {
		return nil, 0, fmt.Errorf("read the call log's voicemails: %w", err)
	}
	audioDir := filepath.Join(providerDir, "app_voicemail-data")
	invalid := 0
	voicemails := make([]Voicemail, 0, len(rows))
	for _, row := range rows {
		for _, column := range []string{"_id", "date", "_data"} {
			if !row.Has(column) {
				return nil, 0, fmt.Errorf("the call log's calls table has no %s column; its schema changed", column)
			}
		}
		// A voicemail deleted on the phone waits for the dialer to delete it
		// on the server; it is not sent, and an earlier copy is never
		// tombstoned.
		if row.Int("deleted") != 0 {
			continue
		}
		dateMS := row.Int("date")
		if dateMS <= 0 || row.Int("_id") <= 0 {
			invalid++
			continue
		}
		mime := strings.ToLower(strings.TrimSpace(row.String("mime_type")))
		ext, known := audioTypes[mime]
		hasContent := row.Int("has_content") != 0
		if hasContent && !known {
			invalid++
			continue
		}
		created := time.UnixMilli(dateMS).UTC()
		duration := row.Int("duration")
		v := Voicemail{
			ID:          fmt.Sprintf("%d-%d", dateMS, row.Int("_id")),
			CallLogID:   row.Int("_id"),
			Extension:   ext,
			ContentType: mime,
			CreatedAt:   created,
			EndedAt:     created.Add(time.Duration(duration) * time.Second),
			DurationMS:  duration * 1000,
			Ready:       hasContent && row.String("_data") != "",
			Raw:         row.PublicWithoutBlobs(),
		}
		if v.Ready {
			v.Path = filepath.Join(audioDir, filepath.Base(row.String("_data")))
			info, err := os.Stat(v.Path)
			switch {
			case err == nil && info.Mode().IsRegular():
				v.Exists = true
				v.SizeBytes = info.Size()
				v.ModifiedAt = info.ModTime().UTC()
			case err != nil && !errors.Is(err, os.ErrNotExist):
				v.ReadErr = err
			}
		}
		v.Fields = fields(row, v)
		v.Title = title(v.Fields)
		voicemails = append(voicemails, v)
	}
	return voicemails, invalid, nil
}

// fields are the parsed copies of the row the warehouse reads as columns, in
// the same shape as a call recording's (direction, phone_numbers,
// contact_names), so the voice mart serves both as call metadata.
func fields(row common.Row, v Voicemail) map[string]any {
	numbers, contacts := []string{}, []string{}
	// presentation 1 is PRESENTATION_ALLOWED; a withheld or unknown caller's
	// `number` is empty or a placeholder, never a number to show.
	if number := strings.TrimSpace(row.String("number")); number != "" && (!row.Has("presentation") || row.Int("presentation") == 1) {
		numbers = append(numbers, number)
	}
	if name := strings.TrimSpace(row.String("name")); name != "" {
		contacts = append(contacts, name)
	}
	return map[string]any{
		"kind":                   "voicemail",
		"direction":              "in",
		"phone_numbers":          numbers,
		"contact_names":          contacts,
		"caller_names":           []string{},
		"ended_at":               v.EndedAt.Format(time.RFC3339Nano),
		"call_log_id":            v.CallLogID,
		"presentation":           row.Int("presentation"),
		"geocoded_location":      row.String("geocoded_location"),
		"country_iso":            row.String("countryiso"),
		"is_read":                row.Int("is_read") != 0,
		"is_new":                 row.Int("new") != 0,
		"provider_transcription": row.String("transcription"),
		"transcription_state":    row.Int("transcription_state"),
		"source_package":         row.String("source_package"),
		"phone_account_id":       row.String("subscription_id"),
	}
}

func title(f map[string]any) string {
	if contacts, _ := f["contact_names"].([]string); len(contacts) > 0 {
		return "Voicemail from " + contacts[0]
	}
	if numbers, _ := f["phone_numbers"].([]string); len(numbers) > 0 {
		return "Voicemail from " + numbers[0]
	}
	return "Voicemail from an unknown caller"
}

func copyFile(source, destination string) error {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(destination, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
