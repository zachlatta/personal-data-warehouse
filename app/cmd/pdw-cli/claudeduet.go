package main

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

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
)

// Accept only a deliberately supplied Duet login. There is no fallback to
// the Desktop credential and no secret in argv, progress output or errors.
func runDuet(args []string, stdin io.Reader, stdout, stderr io.Writer, _ func(string) string, cfg ingestclient.Config) int {
	flags := flag.NewFlagSet("pdw ingest claude-duet", flag.ContinueOnError)
	// The flag package includes invalid values in its diagnostics.
	flags.SetOutput(io.Discard)
	dry := flags.Bool("dry-run", false, "validate input locally without uploading")
	fromPipe := flags.Bool("stdin", false, "read a single Duet login from a secret manager pipe")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		flags.SetOutput(stdout)
		flags.Usage()
		return 0
	} else if err != nil || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "Usage: pdw ingest claude-duet --stdin [--dry-run]")
		return 2
	}
	if !*fromPipe || stdin == nil {
		fmt.Fprintln(stderr, "Use --stdin with a secret manager pipe.")
		return 2
	}
	if file, ok := stdin.(*os.File); ok {
		info, err := file.Stat()
		if err != nil || info.Mode()&os.ModeCharDevice != 0 {
			fmt.Fprintln(stderr, "Refusing to read a login from a terminal.")
			return 2
		}
	}
	const maxBytes = 16384
	data, err := io.ReadAll(io.LimitReader(stdin, maxBytes+1))
	key := strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r")
	if err != nil || len(data) > maxBytes || !validDuetInput(key) {
		fmt.Fprintln(stderr, "Expected a single Duet credential.")
		return 2
	}
	if *dry {
		fmt.Fprintln(stdout, "Duet login supplied. No network requests made.")
		return 0
	}
	if err := publishDuet(cfg, key, &http.Client{}); err != nil {
		fmt.Fprintln(stderr, "Could not upload the Duet login. Check the PDW HTTPS URL and ingest configuration.")
		return 1
	}
	fmt.Fprintln(stdout, "Duet login uploaded. The next poll will check access.")
	return 0
}

func validDuetInput(value string) bool {
	if value == "" {
		return false
	}
	for _, c := range value {
		if c < 0x21 || c > 0x7e || strings.ContainsRune("\",;\\", c) {
			return false
		}
	}
	return true
}

func publishDuet(cfg ingestclient.Config, key string, transport *http.Client) error {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return errors.New("expected a PDW HTTPS URL")
	}
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client, err := ingestclient.New(cfg.BaseURL, cfg.Token, ingestclient.WithHTTPClient(transport))
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]string{"session_key": key})
	if err != nil {
		return err
	}
	result, err := client.SignedPost("/ingest/claude-duet/credential", body, "application/json", nil)
	if err != nil || result["ok"] != true {
		return errors.New("credential upload failed")
	}
	return nil
}
