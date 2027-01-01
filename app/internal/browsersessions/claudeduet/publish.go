package claudeduet

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/browsersessions/chromium"
	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
)

const (
	credentialEndpoint = "/ingest/claude-duet/credential"
	maxStdinBytes      = 16384
)

const usage = `usage: pdw ingest claude-duet [--browser NAME] [--profile DIR] [--dry-run]
       pdw ingest claude-duet --stdin [--dry-run]

Find the claude.ai login that has Duet in this Mac's Chrome-family browsers and
publish it to the warehouse for the server-side poller. Each login found is
checked with claude.ai; one without Duet is never uploaded.

  --browser NAME  Search one browser (chrome|brave|edge|arc|chromium|vivaldi)
  --profile DIR   Search one profile directory, e.g. "Default" or "Profile 1"
  --dry-run       Report which profile has Duet without uploading
  --stdin         Publish a login piped from a secret manager instead. Only its
                  format is checked here; the server checks it on the next poll
`

// Deps are the parts of the machine a run touches; tests replace them.
type Deps struct {
	Host chromium.Host
	// Transport carries every request, to claude.ai and to the app. nil is
	// the default transport.
	Transport http.RoundTripper
	// Sleep paces the claude.ai checks.
	Sleep func(time.Duration)
}

// Run is the `pdw ingest claude-duet` entry point.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer, _ func(string) string, cfg ingestclient.Config) int {
	return RunWith(args, stdin, stdout, stderr, cfg, Deps{Host: chromium.DefaultHost(), Sleep: time.Sleep})
}

// RunWith is Run with injectable dependencies.
func RunWith(args []string, stdin io.Reader, stdout, stderr io.Writer, cfg ingestclient.Config, deps Deps) int {
	fail := func(code int, format string, a ...any) int {
		fmt.Fprintf(stderr, "pdw ingest claude-duet: "+format+"\n", a...)
		return code
	}
	flags := flag.NewFlagSet("pdw ingest claude-duet", flag.ContinueOnError)
	// The flag package repeats bad values in its messages, and a misplaced
	// value here may be a login. Nothing below echoes an argument either.
	flags.SetOutput(io.Discard)
	browser := flags.String("browser", "", "")
	profile := flags.String("profile", "", "")
	dryRun := flags.Bool("dry-run", false, "")
	fromStdin := flags.Bool("stdin", false, "")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		fmt.Fprint(stdout, usage)
		return 0
	} else if err != nil || flags.NArg() != 0 || (*fromStdin && (*browser != "" || *profile != "")) {
		fmt.Fprint(stderr, usage)
		return 2
	}
	browsers := chromium.Browsers
	if *browser != "" {
		found, ok := chromium.BrowserByKey(*browser)
		if !ok {
			return fail(2, "unknown --browser; valid: %s", chromium.BrowserKeys())
		}
		browsers = []chromium.Profile{found}
	}
	if problem := cfg.Problem(); problem != "" && !*dryRun {
		return fail(1, "%s", problem)
	}

	var key string
	if *fromStdin {
		var err error
		if key, err = readKey(stdin); err != nil {
			return fail(2, "%v", err)
		}
		if *dryRun {
			fmt.Fprintln(stdout, "The piped Duet login is well formed. --dry-run: no network requests made.")
			return 0
		}
	} else {
		found, err := discover(deps.Host, newProber(deps.Transport, deps.Sleep), browsers, *profile)
		if err != nil {
			return fail(1, "%v", err)
		}
		fmt.Fprintf(stdout, "Found a Duet login in %s, profile %s.\n", found.browser, found.profile)
		if *dryRun {
			fmt.Fprintln(stdout, "--dry-run: not uploading it.")
			return 0
		}
		key = found.key
	}
	if err := Publish(cfg, key, deps.Transport); err != nil {
		return fail(1, "could not upload the Duet login: %v", err)
	}
	fmt.Fprintln(stdout, "Duet login uploaded. The server checks it on its next poll.")
	return 0
}

func readKey(stdin io.Reader) (string, error) {
	if stdin == nil {
		return "", errors.New("--stdin needs a login piped from a secret manager")
	}
	if file, ok := stdin.(*os.File); ok {
		info, err := file.Stat()
		if err != nil || info.Mode()&os.ModeCharDevice != 0 {
			return "", errors.New("refusing to read a login from a terminal")
		}
	}
	data, err := io.ReadAll(io.LimitReader(stdin, maxStdinBytes+1))
	key := strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r")
	if err != nil || len(data) > maxStdinBytes || !validKey(key) {
		return "", errors.New("expected a single Duet login on stdin")
	}
	return key, nil
}

// Publish uploads key to the configured app and nowhere else: over HTTPS
// (plain HTTP only to this machine), refusing redirects. Its errors hold a
// status at most, because a response or a signed URL is not ours to print.
func Publish(cfg ingestclient.Config, key string, transport http.RoundTripper) error {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.Scheme != "https" && (u.Scheme != "http" || !loopback(u.Hostname()))) {
		return errors.New("the warehouse URL must be a plain HTTPS URL")
	}
	client, err := ingestclient.New(cfg.BaseURL, cfg.Token, ingestclient.WithHTTPClient(&http.Client{
		Transport: transport, CheckRedirect: refuseRedirect,
	}))
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]string{"session_key": key})
	if err != nil {
		return errors.New("could not encode the login")
	}
	ack, err := client.SignedPost(credentialEndpoint, body, "application/json", nil)
	var status *ingestclient.HTTPError
	switch {
	case errors.As(err, &status):
		return fmt.Errorf("the warehouse returned HTTP %d", status.StatusCode)
	case err != nil:
		return errors.New("no valid answer from the warehouse")
	case ack["ok"] != true:
		return errors.New("the warehouse did not confirm it")
	}
	return nil
}

func loopback(host string) bool {
	return host == "127.0.0.1" || host == "::1" || host == "localhost"
}
