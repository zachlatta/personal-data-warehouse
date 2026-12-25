package macscreenshots

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Usage is `pdw ingest mac-screenshots --help`.
const Usage = `pdw ingest mac-screenshots - upload the screenshots taken on this Mac.

USAGE
  pdw ingest mac-screenshots [--folders DIR,...] [--device NAME] [--account EMAIL]
                             [--limit N] [--dry-run]
                             [--state-file PATH] [--lock-file PATH]

Sends the original file of every screenshot in this Mac's screenshot folders
to the photo pipeline (source mac_screenshots), existing ones included, newest
first. A file counts when it is an image that macOS marked as a screen capture
or that is named like one ("Screenshot ...", "Screen Shot ...", "CleanShot
...", "SCR-..."). Folders inside those folders are not entered; the periodic
whole-screen captures have their own command, screen-timelapse.

The app reads the text in each screenshot before it stores it. One that shows a
password, a token or a login code, or a private browser window, or that it
cannot read, is refused: nothing is stored, the file stays here, and it is
asked about again only once it is edited.

A file is remembered by its path and sent again only when its bytes change. A
run stops at the first failed upload and exits non-zero. A folder or file it
cannot read fails the run too, after the rest is sent.

FLAGS
  --folders DIR,...   Folders to look in (default MAC_SCREENSHOTS_FOLDERS, else
                      the folder macOS saves screenshots in, ~/Desktop, and
                      iCloud Drive's Desktop, those that exist).
  --device NAME       This Mac's name in the warehouse (default
                      MAC_SCREENSHOTS_DEVICE, else the short hostname).
  --account EMAIL     Account the screenshots are keyed by (default
                      MAC_SCREENSHOTS_ACCOUNT, else PHOTOS_ACCOUNT).
  --limit N           Files asked about per run, newest first (default 40).
  --dry-run           List what would be sent; sends nothing and records nothing.
  --state-file PATH   Upload ledger (default: the state directory).
  --lock-file PATH    Nonblocking lock against overlapping runs
                      (default: beside the state file).

ENVIRONMENT
  MAC_SCREENSHOTS_FOLDERS, MAC_SCREENSHOTS_DEVICE, MAC_SCREENSHOTS_ACCOUNT
  PDW_INGEST_PROJECT_DIR   Directory whose .env is loaded (default: current directory).
  PDW_API_URL, PDW_SECRET_TOKEN   (or pdw's own config file)
`

const skipMessage = "Mac screenshot upload skipped: another uploader run is active"

// Run is the `pdw ingest mac-screenshots` entry point.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string, cfg ingestclient.Config) int {
	_ = stdin
	fs := common.NewFlagSet("pdw ingest mac-screenshots")
	foldersFlag := fs.String("folders", "", "")
	device := fs.String("device", "", "")
	account := fs.String("account", "", "")
	limit := fs.Int("limit", DefaultLimit, "")
	dryRun := fs.Bool("dry-run", false, "")
	stateFile := fs.String("state-file", DefaultStateFile(), "")
	lockFile := fs.String("lock-file", "", "")
	if _, code, done := common.ParseArgs(fs, args, Usage, stdout, stderr); done {
		return code
	}
	if *limit <= 0 {
		return common.UsageError(fs, stderr, "--limit must be greater than 0")
	}
	fail := func(err error) int {
		fmt.Fprintf(stderr, "pdw ingest mac-screenshots: %v\n", err)
		return common.ExitFailure
	}
	env, err := common.LoadProjectDotenv(getenv)
	if err != nil {
		return fail(err)
	}
	cfg = cfg.WithEnvFallback(env)
	accountName := common.FirstNonEmpty(*account, env.Env("MAC_SCREENSHOTS_ACCOUNT"), env.PhotosAccount())
	if accountName == "" {
		return fail(fmt.Errorf("--account or MAC_SCREENSHOTS_ACCOUNT must be set"))
	}
	var folders []string
	for _, folder := range strings.Split(common.FirstNonEmpty(*foldersFlag, env.Env("MAC_SCREENSHOTS_FOLDERS")), ",") {
		if folder = strings.TrimSpace(folder); folder != "" {
			folders = append(folders, common.ExpandUser(folder))
		}
	}
	var foldersErr error
	if len(folders) == 0 {
		var saved string
		saved, foldersErr = saveLocation()
		folders = DefaultFolders(common.HomeDir(), saved)
	}
	lockPath := *lockFile
	if lockPath == "" {
		lockPath = common.LockFileFor(*stateFile)
	}
	lock, code, done := common.AcquireRunLock(lockPath, skipMessage, stdout, stderr)
	if done {
		return code
	}
	defer lock.Release()

	logger := common.NewWriterLogger(stdout)
	runner := &Runner{
		Home:       common.HomeDir(),
		Folders:    folders,
		FoldersErr: foldersErr,
		Device:     common.FirstNonEmpty(*device, env.Env("MAC_SCREENSHOTS_DEVICE"), common.LocalDeviceName()),
		Account:    accountName,
		Logger:     logger,
		Limit:      *limit,
	}
	statePath := *stateFile
	if *dryRun {
		// A scratch ledger: the dry run sees every file as unsent.
		scratch, err := os.MkdirTemp("", "pdw-mac-screenshots-dry-run-")
		if err != nil {
			return fail(err)
		}
		defer os.RemoveAll(scratch)
		statePath = filepath.Join(scratch, "state.sqlite")
		runner.Client = &dryRunUploader{out: stdout}
	} else {
		ingest, err := ingestclient.FromEnv(env, cfg, logger)
		if err != nil {
			return fail(err)
		}
		runner.Client = ingest
		runner.Observe = ingest.PostSourceObservation
		runner.BeforeUploadCheck = common.UploadGuard(env, "MAC_SCREENSHOTS", cfg.BaseURL)
	}
	if runner.State, err = OpenState(statePath); err != nil {
		return fail(err)
	}
	defer runner.State.Close()
	summary, err := runner.Sync()
	fmt.Fprintf(stdout, "Mac screenshot upload complete: folders=%d seen=%d uploaded=%d withheld=%d already_answered=%d unsettled=%d unread=%d remaining=%d deferred=%t dry_run=%t\n",
		len(folders), summary.Seen, summary.Uploaded, summary.Withheld, summary.Skipped, summary.Unsettled, summary.Unread, summary.Remaining, summary.Deferred, *dryRun)
	if err != nil {
		return fail(err)
	}
	return 0
}

// dryRunUploader prints what a real run would send.
type dryRunUploader struct {
	out io.Writer
}

func (d *dryRunUploader) UploadScreenshot(content []byte, capturedAt, extension, contentType string) (ingestclient.StoredObject, []string, error) {
	return ingestclient.StoredObject{}, nil, nil
}

func (d *dryRunUploader) UploadPhotoMetadata(payload map[string]any, capturedAt, fileContentSHA256, metadataDedupSHA256 string) (ingestclient.StoredObject, error) {
	file, _ := payload["file"].(map[string]any)
	fmt.Fprintf(d.out, "would send %v (%v, %vx%v, captured_at %s%v, sha256=%s)\n", file["native_id"], file["mime_type"], file["width"], file["height"],
		capturedAt, file["capture_tz_offset"], common.ShortSHA256(fileContentSHA256))
	return ingestclient.StoredObject{}, nil
}
