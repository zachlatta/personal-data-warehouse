package openwhoop

import (
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Usage is `pdw ingest openwhoop --help`.
const Usage = `pdw ingest openwhoop - upload the OpenWhoop app's WHOOP strap data.

USAGE
  pdw ingest openwhoop [--database PATH] [--device NAME] [--account EMAIL]
                       [--state-file PATH] [--max-run-seconds N]
                       [--dry-run [--reconcile-hours N]] [--lock-file PATH]

Runs ON the phone, as root. It reads the OpenWhoop app's own database
(com.zachlatta.whoop, open_whoop.db) read-only, and only while the app has it
open (its -wal and -shm files exist), and sends gzipped batches to the app's
/ingest/openwhoop/batch endpoint:

  hr_samples    heart rate about once a second with its beat-to-beat (RR)
                intervals: what is new since the last run (re-reading ten
                minutes back), plus any ten-minute bucket of the last week
                whose sample count changed (the app's "Pull History" writes
                the strap's stored history with its original times)
  daily_cycles  the app's own estimates of each day, and
  activities    of each activity: the rows whose content changed
  strap_events  wrist on/off, battery and link events, and
  raw_ble_frames every strap frame the app does not turn into heart rate,
                its payload undecoded (Room schema 4; the app prunes them
                after 14 days): what is new since the last run, re-reading
                ten minutes back

The first run (or a lost state file) sends the whole database, in batches,
saving progress after each. Columns are read by name: a column the warehouse
does not type goes in the row's raw_json, and a table the app has not created
yet is skipped. Rows are keyed by --account and --device.

FLAGS
  --database PATH        The app's database (default
                         ` + DefaultDatabasePath + `).
  --device NAME          The device's name in the warehouse (default
                         OPENWHOOP_DEVICE, else the hostname).
  --account EMAIL        Account the rows are keyed by (default
                         OPENWHOOP_ACCOUNT).
  --state-file PATH      What was sent (default: the state directory).
  --max-run-seconds N    Exit 124 when a run takes longer; 0 disables (default 300).
  --dry-run              Read and print what would be sent, and the phone's
                         sample count per closed UTC hour; sends nothing and
                         records nothing.
  --reconcile-hours N    Closed hours a dry run counts (default 48).
  --lock-file PATH       Nonblocking lock against overlapping runs
                         (default: the state directory).

ENVIRONMENT
  OPENWHOOP_DEVICE, OPENWHOOP_ACCOUNT
  PDW_API_URL, PDW_SECRET_TOKEN   (or pdw's own config file)
`

const skipMessage = "OpenWhoop upload skipped: another uploader run is active"

// ExitCodeRunDeadline is the exit code of a run that hit --max-run-seconds.
const ExitCodeRunDeadline = 124

const defaultMaxRunSeconds = 300

const defaultReconcileHours = 48

// exitProcess is replaced in tests.
var exitProcess = os.Exit

// Run is the `pdw ingest openwhoop` entry point.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string, cfg ingestclient.Config) int {
	fs := common.NewFlagSet("pdw ingest openwhoop")
	database := fs.String("database", DefaultDatabasePath, "")
	stateFile := fs.String("state-file", common.DefaultStateFile("openwhoop-upload.json"), "")
	device := fs.String("device", "", "")
	account := fs.String("account", "", "")
	lockFile := fs.String("lock-file", common.DefaultStateFile("openwhoop-upload.lock"), "")
	maxRunSeconds := fs.Int("max-run-seconds", defaultMaxRunSeconds, "")
	dryRun := fs.Bool("dry-run", false, "")
	reconcileHours := fs.Int("reconcile-hours", defaultReconcileHours, "")
	if _, code, done := common.ParseArgs(fs, args, Usage, stdout, stderr); done {
		return code
	}
	if *maxRunSeconds < 0 {
		return common.UsageError(fs, stderr, "--max-run-seconds must be 0 or more")
	}
	if *reconcileHours < 0 {
		return common.UsageError(fs, stderr, "--reconcile-hours must be 0 or more")
	}
	env, err := common.LoadProjectDotenv(getenv)
	if err != nil {
		fmt.Fprintf(stderr, "pdw ingest openwhoop: %v\n", err)
		return common.ExitFailure
	}
	cfg = cfg.WithEnvFallback(env)
	accountName := common.FirstNonEmpty(*account, env.Env("OPENWHOOP_ACCOUNT"))
	if accountName == "" {
		fmt.Fprintln(stderr, "pdw ingest openwhoop: --account or OPENWHOOP_ACCOUNT must be set")
		return common.ExitFailure
	}
	deviceName := common.FirstNonEmpty(*device, env.Env("OPENWHOOP_DEVICE"), common.LocalDeviceName())
	logger := common.NewWriterLogger(stdout)

	lock, code, done := common.AcquireRunLock(*lockFile, skipMessage, stdout, stderr)
	if done {
		return code
	}
	defer lock.Release()
	if *maxRunSeconds > 0 {
		limitDuration := time.Duration(*maxRunSeconds) * time.Second
		timer := time.AfterFunc(limitDuration, func() {
			fmt.Fprintf(stderr, "pdw ingest openwhoop: run exceeded its %s deadline; exiting so the next run can start\n", limitDuration)
			exitProcess(ExitCodeRunDeadline)
		})
		defer timer.Stop()
	}

	var client Uploader
	var observe ingestclient.ObservationPoster // a dry run posts nothing
	guard := func() string { return "" }
	if *dryRun {
		client = &dryRunUploader{}
	} else {
		ingest, err := ingestclient.FromEnv(env, cfg, logger)
		if err != nil {
			fmt.Fprintf(stderr, "pdw ingest openwhoop: %v\n", err)
			return common.ExitFailure
		}
		client = ingest
		observe = ingest.PostSourceObservation
		// Not UploadGuard: this runs on the phone (see common.PreflightGuard).
		guard = common.PreflightGuard(env, "OPENWHOOP", cfg.BaseURL)
	}
	summary, err := (&Runner{
		DatabasePath:      *database,
		StatePath:         *stateFile,
		Account:           accountName,
		Device:            deviceName,
		Client:            client,
		Logger:            logger,
		DryRun:            *dryRun,
		BeforeUploadCheck: guard,
		Observe:           observe,
		ReconcileHours:    *reconcileHours,
	}).Sync()
	if *dryRun {
		writeReconciliation(stdout, summary)
	}
	newest := ""
	if !summary.NewestSampleAt.IsZero() {
		newest = common.ISOFormat(summary.NewestSampleAt)
	}
	fmt.Fprintf(stdout, "OpenWhoop upload complete: samples_read=%d samples=%d buckets_reread=%d cycles_read=%d cycles=%d activities_read=%d activities=%d strap_events_read=%d strap_events=%d frames_read=%d frames=%d batches=%d newest_sample_at=%s skipped_tables=%s deferred=%t dry_run=%t\n",
		summary.SamplesRead, summary.SamplesSent, summary.BucketsReread, summary.CyclesRead, summary.CyclesSent,
		summary.ActivitiesRead, summary.ActivitiesSent, summary.StrapEventsRead, summary.StrapEventsSent,
		summary.FramesRead, summary.FramesSent, summary.Batches, newest,
		strings.Join(summary.SkippedTables, ","), summary.Deferred, *dryRun)
	if err != nil {
		fmt.Fprintf(stderr, "pdw ingest openwhoop: %v\n", err)
		return common.ExitFailure
	}
	return 0
}

// writeReconciliation prints the phone's sample counts per closed UTC hour,
// one line each, to compare with
//
//	SELECT date_trunc('hour', sample_at) AT TIME ZONE 'UTC', count(*)
//	FROM base_openwhoop.hr_samples WHERE device = '<device>' GROUP BY 1
func writeReconciliation(w io.Writer, summary Summary) {
	fmt.Fprintf(w, "hr_samples on the phone: total=%d\n", summary.TotalSamples)
	for _, h := range summary.ClosedHourCount {
		fmt.Fprintf(w, "hr_samples_hour %s %d\n", h.Hour.Format("2006-01-02T15:04:05Z"), h.Count)
	}
}

// dryRunUploader stands in for the ingest client in a dry run.
type dryRunUploader struct {
	batches int
}

func (d *dryRunUploader) UploadOpenWhoopBatch(gzipBytes []byte, exportedAt string) (ingestclient.StoredObject, error) {
	d.batches++
	return ingestclient.StoredObject{StorageKey: fmt.Sprintf("dry-run-%d (%d gzipped bytes)", d.batches, len(gzipBytes))}, nil
}
