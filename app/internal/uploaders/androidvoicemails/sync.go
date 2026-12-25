package androidvoicemails

import (
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/recordingupload"
)

// DefaultSettleAge is how long the audio file must be unchanged before it is
// hashed: the dialer writes it once, after the download finishes.
const DefaultSettleAge = 10 * time.Second
const DefaultLimit = 50

type Uploader interface {
	UploadAndroidVoicemailsAudio(string, string, string, string, string) (ingestclient.StoredObject, error)
	UploadAndroidVoicemailsMetadata(map[string]any, string, string, string) (ingestclient.StoredObject, error)
}

type Summary struct {
	Seen             int
	AudioUploaded    int
	MetadataUploaded int
	Skipped          int
	NotDownloaded    int
	Missing          int
	Unsettled        int
	Remaining        int
	Invalid          int
	Deferred         bool
	NewestFinishedAt string
}

type Runner struct {
	ProviderDir, ScratchDir, Device, Account string
	Client                                   Uploader
	State                                    *State
	Logger                                   common.Logger
	Now                                      func() time.Time
	SettleAge                                time.Duration
	Limit                                    int
	BeforeUploadCheck                        func() string
}

func (r *Runner) Sync() (Summary, error) {
	if r.Client == nil || r.State == nil {
		return Summary{}, errors.New("client and state are required")
	}
	if r.Now == nil {
		r.Now = func() time.Time { return time.Now().UTC() }
	}
	if r.SettleAge <= 0 {
		r.SettleAge = DefaultSettleAge
	}
	scratch := r.ScratchDir
	if scratch == "" {
		dir, err := os.MkdirTemp("", "pdw-android-voicemails-")
		if err != nil {
			return Summary{}, err
		}
		defer os.RemoveAll(dir)
		scratch = dir
	}
	shared := recordingupload.Runner[Voicemail]{State: r.State, Now: r.Now, SettleAge: r.SettleAge, Limit: r.Limit, BeforeUploadCheck: r.BeforeUploadCheck, Logger: r.Logger,
		Read: func() ([]recordingupload.Item[Voicemail], int, error) {
			voicemails, invalid, err := ReadVoicemails(r.ProviderDir, scratch)
			items := make([]recordingupload.Item[Voicemail], 0, len(voicemails))
			for _, v := range voicemails {
				items = append(items, recordingupload.Item[Voicemail]{Key: v.ID, Path: v.Path, SizeBytes: v.SizeBytes,
					ModifiedAt: v.ModifiedAt, SettleAt: v.ModifiedAt, EndedAt: v.EndedAt, Ready: v.Ready, Exists: v.Exists, ReadErr: v.ReadErr, Value: v})
			}
			return items, invalid, err
		},
		BuildMetadata: func(v Voicemail, sha string, now time.Time) map[string]any {
			return BuildMetadata(r.Account, r.Device, v, sha, now)
		},
		UploadAudio: func(v Voicemail, sha string) error {
			_, err := r.Client.UploadAndroidVoicemailsAudio(v.Path, common.ISOFormat(v.CreatedAt), v.Extension, v.ContentType, sha)
			return err
		},
		UploadMetadata: func(v Voicemail, p map[string]any, sha, dedup string) error {
			_, err := r.Client.UploadAndroidVoicemailsMetadata(p, common.ISOFormat(v.CreatedAt), sha, dedup)
			return err
		},
	}
	s, err := shared.Sync()
	return Summary{Seen: s.Seen, AudioUploaded: s.AudioUploaded, MetadataUploaded: s.MetadataUploaded, Skipped: s.Skipped,
		NotDownloaded: s.InProgress, Missing: s.Missing, Unsettled: s.Unsettled, Remaining: s.Remaining, Invalid: s.Invalid,
		Deferred: s.Deferred, NewestFinishedAt: s.NewestFinishedAt}, err
}

// BuildMetadata is the sidecar the app files beside the audio. Its
// `recording` object has the shared paired-audio fields plus the parsed call
// log fields; `calllog_raw_json` is the provider's row verbatim.
func BuildMetadata(account, device string, v Voicemail, audioSHA string, uploadedAt time.Time) map[string]any {
	recording := map[string]any{
		"recording_id":     v.ID,
		"title":            v.Title,
		"recorded_at":      common.ISOFormat(v.CreatedAt),
		"duration_ms":      v.DurationMS,
		"duration_seconds": float64(v.DurationMS) / 1000,
		"filename":         v.ID + v.Extension,
		"extension":        v.Extension,
		"content_type":     v.ContentType,
		"size_bytes":       v.SizeBytes,
		"content_sha256":   audioSHA,
		"file_modified_at": common.ISOFormat(v.ModifiedAt),
	}
	// Round-trip the parsed fields through JSON so the sidecar's value types
	// are the ones the app will decode ([]string becomes []any), which keeps
	// the dedup sha identical between runs. Every value is a plain scalar or
	// string slice, so neither step can fail.
	var parsed map[string]any
	encoded, _ := json.Marshal(v.Fields)
	_ = json.Unmarshal(encoded, &parsed)
	for key, value := range parsed {
		recording[key] = value
	}
	raw, _ := json.Marshal(v.Raw)
	return map[string]any{
		"schema_version":   int64(1),
		"source":           "android_voicemails",
		"account":          account,
		"device":           device,
		"uploaded_at":      common.ISOFormat(uploadedAt),
		"recording":        recording,
		"calllog_raw_json": string(raw),
	}
}
