package androidvoicemails

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Usage is `pdw ingest android-voicemails --help`.
const Usage = `pdw ingest android-voicemails - upload the phone's visual voicemails.

USAGE
  pdw ingest android-voicemails [--provider-dir DIR] [--device NAME]
      [--account EMAIL] [--limit N] [--max-run-seconds N] [--dry-run]
      [--state-file PATH] [--lock-file PATH]

Runs as root on Android. Reads a copy of the call log provider's calllog.db
(never the live file), and uploads each voicemail (call log type 4) whose
audio the dialer has downloaded, once its file has been unchanged for ten
seconds, newest first, on any network. A changed read state or transcription
sends a new sidecar only. Never deletes or tombstones a voicemail.
The default provider directory is /data/data/com.android.providers.contacts,
the default device is pichu and the account is Zach's warehouse account;
ANDROID_VOICEMAILS_PROVIDER_DIR, ANDROID_VOICEMAILS_DEVICE and
ANDROID_VOICEMAILS_ACCOUNT override them.
--limit defaults to 50; --max-run-seconds defaults to 900 (0 disables).
--dry-run sends nothing. State and lock paths default to the state directory.
`

const skipMessage = "Android voicemails upload skipped: another uploader run is active"

const defaultMaxRunSeconds = 900

// Run is the `pdw ingest android-voicemails` entry point.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string, cfg ingestclient.Config) int {
	fs := common.NewFlagSet("pdw ingest android-voicemails")
	providerDir := fs.String("provider-dir", "", "")
	device := fs.String("device", "", "")
	account := fs.String("account", "", "")
	stateFile := fs.String("state-file", DefaultStateFile(), "")
	lockFile := fs.String("lock-file", "", "")
	limit := fs.Int("limit", DefaultLimit, "")
	maxRunSeconds := fs.Int("max-run-seconds", defaultMaxRunSeconds, "")
	dryRun := fs.Bool("dry-run", false, "")
	if _, code, done := common.ParseArgs(fs, args, Usage, stdout, stderr); done {
		return code
	}
	if *limit <= 0 {
		return common.UsageError(fs, stderr, "--limit must be greater than 0")
	}
	if *maxRunSeconds < 0 {
		return common.UsageError(fs, stderr, "--max-run-seconds must be 0 or more")
	}
	env, err := common.LoadProjectDotenv(getenv)
	if err != nil {
		return common.Fail(fs, stderr, err)
	}
	cfg = cfg.WithEnvFallback(env)
	dir := common.FirstNonEmpty(*providerDir, env.Env("ANDROID_VOICEMAILS_PROVIDER_DIR"), DefaultProviderDir)
	deviceName := common.FirstNonEmpty(*device, env.Env("ANDROID_VOICEMAILS_DEVICE"), "pichu")
	accountName := common.FirstNonEmpty(*account, env.Env("ANDROID_VOICEMAILS_ACCOUNT"), "zach@zachlatta.com")
	fmt.Fprintf(stdout, "heartbeat_device=%s\n", deviceName)
	logger := common.NewWriterLogger(stdout)

	lockPath := common.FirstNonEmpty(*lockFile, common.LockFileFor(*stateFile))
	lock, code, done := common.AcquireRunLock(lockPath, skipMessage, stdout, stderr)
	if done {
		return code
	}
	defer lock.Release()
	defer common.StartRunDeadline(fs.Name(), *maxRunSeconds, stderr)()

	scratch, err := os.MkdirTemp("", "pdw-android-voicemails-")
	if err != nil {
		return common.Fail(fs, stderr, err)
	}
	defer os.RemoveAll(scratch)
	statePath := *stateFile
	var client Uploader
	guard := func() string { return "" }
	if *dryRun {
		statePath = filepath.Join(scratch, "state.sqlite")
		client = &dryRunUploader{out: stdout}
	} else {
		ingest, err := ingestclient.FromEnv(env, cfg, logger)
		if err != nil {
			return common.Fail(fs, stderr, err)
		}
		client = ingest
		// Not UploadGuard: its tethering policy is about a Mac on a phone's
		// hotspot, and this runs on the phone (see common.PreflightGuard).
		guard = common.PreflightGuard(env, "ANDROID_VOICEMAILS", cfg.BaseURL)
	}
	state, err := OpenState(statePath)
	if err != nil {
		return common.Fail(fs, stderr, err)
	}
	defer state.Close()
	summary, err := (&Runner{
		ProviderDir:       dir,
		ScratchDir:        filepath.Join(scratch, "calllog"),
		Device:            deviceName,
		Account:           accountName,
		Client:            client,
		State:             state,
		Logger:            logger,
		Limit:             *limit,
		BeforeUploadCheck: guard,
	}).Sync()
	fmt.Fprintf(stdout, "newest_finished_at=%s\n", summary.NewestFinishedAt)
	fmt.Fprintf(stdout, "Android voicemails upload complete: seen=%d audio=%d sidecars=%d already_landed=%d not_downloaded=%d missing=%d unsettled=%d invalid=%d remaining=%d deferred=%t dry_run=%t\n",
		summary.Seen, summary.AudioUploaded, summary.MetadataUploaded, summary.Skipped, summary.NotDownloaded,
		summary.Missing, summary.Unsettled, summary.Invalid, summary.Remaining, summary.Deferred, *dryRun)
	if err != nil {
		return common.Fail(fs, stderr, err)
	}
	return 0
}

// dryRunUploader reports hashes without logging phone numbers or names.
type dryRunUploader struct{ out io.Writer }

func (d *dryRunUploader) UploadAndroidVoicemailsAudio(path, recordedAt, extension, contentType, sha string) (ingestclient.StoredObject, error) {
	fmt.Fprintf(d.out, "would send audio sha256=%s\n", common.ShortSHA256(sha))
	return ingestclient.StoredObject{}, nil
}

func (d *dryRunUploader) UploadAndroidVoicemailsMetadata(payload map[string]any, recordedAt, sha, dedup string) (ingestclient.StoredObject, error) {
	fmt.Fprintf(d.out, "would send sidecar sha256=%s\n", common.ShortSHA256(sha))
	return ingestclient.StoredObject{}, nil
}
