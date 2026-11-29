package x

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/browsersessions/chromium"
	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Usage is `pdw ingest x --help`.
const Usage = `pdw ingest x - upload Zach's own X (Twitter) account: posts, likes, bookmarks, mentions, notifications and followers.

USAGE
  pdw ingest x [--mode incremental|full] [--streams posts,likes,bookmarks,mentions,notifications,followers,engagements]
               [--pages N] [--backfill-pages N] [--post-ids ID,...] [--browser NAME] [--dry-run]
               [--state-file PATH] [--lock-file PATH]

Reads the x.com login from this Mac's Chrome-family browser (one keychain
prompt, "Always Allow"), then reads the account through the same read-only
GraphQL queries the x.com web client uses -- his posts and replies, his likes,
his bookmarks, his mentions, his full notifications timeline (likes, reposts,
replies, quotes, follows) and his followers list (detecting unfollowers once a
sweep completes) -- and posts them as gzipped batches to the app's
/ingest/x/batch endpoint. Every post a page shows rides along: the post he
replied to, the post he quoted or reposted. Nothing is ever written to X.

Each run reads the newest pages of every stream until it reaches items it has
already shipped, then walks a few more pages back into history from where the
last run stopped, so a first sync of years of likes or thousands of followers
takes many runs rather than one burst. A rate limit stops that stream until the
next run. The cookie never leaves this Mac and never reaches stdout.

FLAGS
  --mode MODE            incremental (default) or full (restart every stream's
                         history walk and start a new follower sweep; the
                         warehouse upserts).
  --streams LIST         Comma-separated subset of posts, likes, bookmarks,
                         mentions, notifications, followers, engagements.
  --pages N              Newest pages read per stream per run (default 3).
  --backfill-pages N     History pages read per stream per run (default 5; 0 stops the walk).
  --post-ids LIST        Comma-separated post IDs to check in the engagements stream.
  --browser NAME         Force a browser (chrome|brave|edge|arc|chromium|vivaldi).
  --clear-cooldown       Lift the session cooldown (after signing back in to x.com).
  --dry-run              Read and count without uploading or recording state
                         (no start wait, and every stream is read).
  --start-jitter D       Wait a random 0..D before the first request (default
                         X_START_JITTER_SECONDS, 600; 0 for a dry run).
  --state-file PATH      Upload state (default: the Application Support state database).
  --lock-file PATH       Nonblocking lock against overlapping LaunchAgent runs.

ENVIRONMENT
  X_ACCOUNT                        Required: the X handle (e.g. zachlatta). The run refuses
                                   a browser signed in to a different account.
  X_USER_AGENT                     User-Agent for x.com (default: desktop Chrome on macOS).
  X_REQUEST_DELAY_MS               Median pause between x.com requests (default 3000); each
                                   gap is a random half to twice it, sometimes a longer pause.
  X_START_JITTER_SECONDS           Upper bound of the random wait before a run's first request.
  X_FOLLOWER_SWEEP_INTERVAL_HOURS  Hours between completed follower sweeps (default 6).

Each run also shuffles the stream order, lets a stream sit out now and then,
varies its page budgets, sends the headers the installed Chrome sends (its
version in the User-Agent and sec-ch-ua, and the x.com page as Referer), and
after a rate limit or a refused session stays off x.com for a randomized
cooldown (a stream: past X's own reset and at least 35-75 minutes; the session: 2-6 hours).
  PDW_INGEST_PROJECT_DIR Directory whose .env is loaded (default: current directory).
`

const skipMessage = "X upload skipped: another uploader run is active"

// Deps are the seams Run wires to the real machine; tests inject fakes.
type Deps struct {
	Capture func(browser string) (Session, error)
	NewAPI  func(Session, common.Getenv) API
	// Pacer makes the run's random choices; nil seeds one from the clock.
	Pacer func(base time.Duration) *Pacer
	Sleep func(time.Duration)
	Now   func() time.Time
}

func defaultDeps() Deps {
	host := chromium.DefaultHost()
	return Deps{
		Capture: func(browser string) (Session, error) { return Capture(host, browser) },
		NewAPI: func(session Session, env common.Getenv) API {
			userAgent := env.Env("X_USER_AGENT")
			if userAgent == "" {
				// Match the Chrome the session came from, version and all.
				userAgent = ChromeUserAgent(InstalledChromeVersion(session.Browser))
			}
			return NewClient(session, env.Env("X_BASE_URL"), userAgent)
		},
	}
}

// InstalledChromeVersion reads the version of the Chrome the session was
// captured from ("142.0.7444.60"), or "" when it cannot.
func InstalledChromeVersion(browserDisplayName string) string {
	return BundleChromeVersion(browserDisplayName, func(bundle string) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, "/usr/bin/defaults", "read", bundle+"/Contents/Info", "CFBundleShortVersionString").Output()
		return string(out), err
	})
}

// BundleChromeVersion is the Chrome version of a session's browser, read
// from its app bundle, or "" (the default User-Agent). Only Chrome and
// Chromium number their bundles with the Chrome version: Arc ("1.79.1") and
// Vivaldi ("7.1...") use their own, which would make "Chrome/1.0.0.0".
func BundleChromeVersion(browserDisplayName string, readBundleVersion func(bundle string) (string, error)) string {
	for _, profile := range chromium.Browsers {
		if profile.DisplayName != browserDisplayName || profile.AppBundle == "" {
			continue
		}
		if profile.Key != "chrome" && profile.Key != "chromium" {
			return ""
		}
		out, err := readBundleVersion(profile.AppBundle)
		if err != nil {
			return ""
		}
		return strings.TrimSpace(out)
	}
	return ""
}

// DefaultStartJitter bounds the random wait before a scheduled run's first
// request, so runs do not hit x.com on launchd's exact 30-minute grid.
const DefaultStartJitter = 10 * time.Minute

// Run is the `pdw ingest x` entry point.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string, cfg ingestclient.Config) int {
	return RunWith(args, stdout, stderr, getenv, cfg, defaultDeps())
}

// RunWith is Run with injectable dependencies.
func RunWith(args []string, stdout, stderr io.Writer, getenv func(string) string, cfg ingestclient.Config, deps Deps) int {
	fs := common.NewFlagSet("pdw ingest x")
	mode := fs.String("mode", "incremental", "")
	streamList := fs.String("streams", "", "")
	pages := fs.Int("pages", DefaultIncrementalPages, "")
	backfillPages := fs.Int("backfill-pages", DefaultBackfillPages, "")
	postIDList := fs.String("post-ids", "", "")
	browser := fs.String("browser", "", "")
	dryRun := fs.Bool("dry-run", false, "")
	startJitter := fs.Duration("start-jitter", -1, "")
	clearCooldown := fs.Bool("clear-cooldown", false, "")
	stateFile := fs.String("state-file", DefaultStateFile(), "")
	lockFile := fs.String("lock-file", common.LockFileFor(DefaultStateFile()), "")
	if _, code, done := common.ParseArgs(fs, args, Usage, stdout, stderr); done {
		return code
	}
	if err := common.ValidateMode(*mode); err != nil {
		return common.UsageError(fs, stderr, "%v", err)
	}
	if *pages < 1 || *backfillPages < 0 {
		return common.UsageError(fs, stderr, "--pages must be at least 1 and --backfill-pages at least 0")
	}
	streams, err := SelectStreams(*streamList)
	if err != nil {
		return common.UsageError(fs, stderr, "%v", err)
	}

	env, err := common.LoadProjectDotenv(getenv)
	if err != nil {
		fmt.Fprintf(stderr, "pdw ingest x: %v\n", err)
		return common.ExitFailure
	}
	cfg = cfg.WithEnvFallback(env)
	account := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(env.Env("X_ACCOUNT")), "@"))
	if account == "" {
		fmt.Fprintln(stderr, "pdw ingest x: X_ACCOUNT must be set to the X handle to sync (e.g. zachlatta)")
		return common.ExitFailure
	}
	logger := common.NewWriterLogger(stdout)

	lock, code, done := common.AcquireRunLock(*lockFile, skipMessage, stdout, stderr)
	if done {
		return code
	}
	defer lock.Release()

	if deps.Sleep == nil {
		deps.Sleep = time.Sleep
	}
	if deps.Now == nil {
		deps.Now = func() time.Time { return time.Now().UTC() }
	}
	if deps.Pacer == nil {
		deps.Pacer = NewPacer
	}
	pacer := deps.Pacer(requestDelay(env))
	if *dryRun {
		// A dry run is the check that every stream answers: none sits out.
		pacer.SkipChance = 0
	}

	var state *State
	if !*dryRun {
		state, err = OpenState(*stateFile, account)
		if err != nil {
			fmt.Fprintf(stderr, "pdw ingest x: %v\n", err)
			return common.ExitFailure
		}
		defer state.Close()
		// After x.com refused or challenged the session, nothing calls it
		// until the randomized cooldown ends: retrying a challenged session
		// every 30 minutes is the pattern that gets an account locked.
		if *clearCooldown {
			if err := state.ClearCooldown(RunScope); err != nil {
				fmt.Fprintf(stderr, "pdw ingest x: %v\n", err)
				return common.ExitFailure
			}
		}
		until, reason, err := state.Cooldown(RunScope)
		if err != nil {
			fmt.Fprintf(stderr, "pdw ingest x: %v\n", err)
			return common.ExitFailure
		}
		if until.After(deps.Now()) && reason == "rate_limit" {
			logger.Infof("X: cooling down after a rate limit until %s; not calling x.com", until.Format(time.RFC3339))
			return 0
		}
		if until.After(deps.Now()) {
			fmt.Fprintf(stderr, "pdw ingest x: not calling x.com until %s (cooling down after: %s); sign in to x.com in Chrome if it signed out, then run once with --clear-cooldown\n",
				until.Format(time.RFC3339), reason)
			return common.ExitFailure
		}
	}
	jitter := *startJitter
	if jitter < 0 {
		jitter = 0
		if !*dryRun {
			jitter = startJitterFromEnv(env)
		}
	}
	if wait := pacer.StartDelay(jitter); wait > 0 {
		logger.Infof("Waiting %s before the first x.com request", wait.Round(time.Second))
		deps.Sleep(wait)
	}

	session, err := deps.Capture(*browser)
	if err != nil {
		fmt.Fprintf(stderr, "pdw ingest x: %v\n", err)
		return common.ExitFailure
	}
	logger.Infof("Using the x.com session from %s (login %s)", session.Browser, session.Fingerprint())
	api := deps.NewAPI(session, env)
	// A refusal before the streams run (the page load or the account lookup,
	// the first calls every run makes) cools the run down like one during them.
	refused := func(err error) int {
		var auth *AuthError
		var limit *RateLimitError
		switch {
		case state != nil && errors.As(err, &auth):
			until := pacer.ChallengeCooldown(deps.Now())
			if cerr := state.SetCooldown(RunScope, until, "session"); cerr != nil {
				fmt.Fprintf(stderr, "pdw ingest x: %v\n", cerr)
			}
			fmt.Fprintf(stderr, "pdw ingest x: no request to x.com until %s\n", until.Format(time.RFC3339))
		case state != nil && errors.As(err, &limit):
			until := pacer.RateLimitCooldown(limit.Reset, deps.Now())
			if cerr := state.SetCooldown(RunScope, until, "rate_limit"); cerr != nil {
				fmt.Fprintf(stderr, "pdw ingest x: %v\n", cerr)
				return common.ExitFailure
			}
			logger.Warningf("X: rate limited before the streams; next request no sooner than %s", until.Format(time.RFC3339))
			return 0
		}
		return common.ExitFailure
	}
	if err := api.Discover(); err != nil {
		fmt.Fprintf(stderr, "pdw ingest x: %v\n", err)
		return refused(err)
	}
	if check, ok := api.(interface{ HasTransactionID() bool }); ok && !check.HasTransactionID() {
		logger.Warningf("X: could not initialize x-client-transaction-id from x.com/home; UserTweetsAndReplies may answer 404")
	}
	if setter, ok := api.(interface{ SetReferer(string) }); ok {
		setter.SetReferer("/" + account)
	}
	user, err := api.Query("UserByScreenName", map[string]any{"screen_name": account})
	if err != nil {
		fmt.Fprintf(stderr, "pdw ingest x: could not look up @%s: %v\n", account, err)
		return refused(err)
	}
	userID := UserID(user)
	if userID == "" {
		fmt.Fprintf(stderr, "pdw ingest x: x.com has no account @%s\n", account)
		return common.ExitFailure
	}
	if session.UserID != "" && session.UserID != userID {
		fmt.Fprintf(stderr, "pdw ingest x: the browser is signed in to a different X account than @%s; refusing to read another account's likes and bookmarks as this one's\n", account)
		return common.ExitFailure
	}

	var postIDs []string
	for _, rawID := range strings.Split(*postIDList, ",") {
		if id := strings.TrimSpace(rawID); id != "" {
			postIDs = append(postIDs, id)
		}
	}

	runner := &Runner{
		Account:               account,
		UserID:                userID,
		API:                   api,
		Logger:                logger,
		Streams:               streams,
		Mode:                  *mode,
		Pages:                 *pages,
		BackfillPages:         *backfillPages,
		PostIDs:               postIDs,
		Delay:                 requestDelay(env),
		FollowerSweepInterval: followerSweepIntervalFromEnv(env),
		ExpectedFollowers:     UserFollowersCount(user),
		Pace:                  pacer,
		Sleep:                 deps.Sleep,
		Now:                   deps.Now,
	}
	if *dryRun {
		runner.Client = &dryRunUploader{}
		// No state: a dry run reads only the newest pages and records nothing.
		runner.BackfillPages = 0
	} else {
		ingest, err := ingestclient.FromEnv(env, cfg, logger)
		if err != nil {
			fmt.Fprintf(stderr, "pdw ingest x: %v\n", err)
			return common.ExitFailure
		}
		runner.State = state
		runner.Client = ingest
		runner.Observe = ingest.PostSourceObservation
		runner.BeforeUploadCheck = common.UploadGuard(env, "X", cfg.BaseURL)
	}
	summary, err := runner.Sync()
	fmt.Fprintf(stdout, "X upload complete: pages=%d posts=%d relations=%d notifications=%d engagements=%d followers=%d unfollows=%d batches=%d rate_limited=%s deferred=%t failed=%d dry_run=%t\n",
		summary.Pages, summary.Posts, summary.Relations, summary.Notifications, summary.Engagements, summary.Followers, summary.Unfollows, summary.Batches, strings.Join(summary.RateLimited, ","),
		summary.Deferred, len(summary.Failed), *dryRun)
	if err != nil {
		fmt.Fprintf(stderr, "pdw ingest x: %v\n", err)
		var auth *AuthError
		if errors.As(err, &auth) {
			fmt.Fprintln(stderr, "pdw ingest x: open x.com in Chrome on this Mac, sign in as @"+account+", then kickstart the LaunchAgent")
		}
		return common.ExitFailure
	}
	return 0
}

func startJitterFromEnv(env common.Getenv) time.Duration {
	raw := env.Env("X_START_JITTER_SECONDS")
	if raw == "" {
		return DefaultStartJitter
	}
	var seconds int
	if _, err := fmt.Sscanf(raw, "%d", &seconds); err != nil || seconds < 0 {
		return DefaultStartJitter
	}
	return time.Duration(seconds) * time.Second
}

func requestDelay(env common.Getenv) time.Duration {
	raw := env.Env("X_REQUEST_DELAY_MS")
	if raw == "" {
		return DefaultRequestDelay
	}
	var ms int
	if _, err := fmt.Sscanf(raw, "%d", &ms); err != nil || ms < 0 {
		return DefaultRequestDelay
	}
	return time.Duration(ms) * time.Millisecond
}

func followerSweepIntervalFromEnv(env common.Getenv) time.Duration {
	raw := env.Env("X_FOLLOWER_SWEEP_INTERVAL_HOURS")
	if raw == "" {
		return DefaultFollowerSweepInterval
	}
	var hours int
	if _, err := fmt.Sscanf(raw, "%d", &hours); err != nil || hours <= 0 {
		return DefaultFollowerSweepInterval
	}
	return time.Duration(hours) * time.Hour
}

// dryRunUploader counts what a real run would post.
type dryRunUploader struct{ batches int }

func (d *dryRunUploader) UploadXBatch(gzipBytes []byte, _ string) (ingestclient.StoredObject, error) {
	d.batches++
	return ingestclient.StoredObject{StorageKey: fmt.Sprintf("dry-run-%d (%d gzipped bytes)", d.batches, len(gzipBytes))}, nil
}

// SelectStreams resolves --streams (empty means every stream).
func SelectStreams(list string) ([]Stream, error) {
	if strings.TrimSpace(list) == "" {
		return Streams, nil
	}
	var out []Stream
	for _, name := range strings.Split(list, ",") {
		name = strings.ToLower(strings.TrimSpace(name))
		stream, ok := StreamByName(name)
		if !ok {
			return nil, fmt.Errorf("unknown stream %q (want posts, likes, bookmarks, mentions, notifications, followers or engagements)", name)
		}
		out = append(out, stream)
	}
	return out, nil
}
