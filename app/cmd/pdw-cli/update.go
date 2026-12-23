package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/zachlatta/personal-data-warehouse/app/internal/cliconfig"
	"github.com/zachlatta/personal-data-warehouse/app/internal/selfupdate"
)

func runVersion(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		fmt.Fprintln(stderr, "pdw version: unexpected arguments")
		return 2
	}
	fmt.Fprintln(stdout, version)
	return 0
}

// runUpdate replaces this binary with the latest release, read through the
// warehouse app's release proxy (--base-url > PDW_API_URL > saved config >
// the default app), never from GitHub directly.
func runUpdate(args []string, stdout, stderr io.Writer, getenv func(string) string, flagBase string) int {
	return update(args, stdout, stderr, getenv, flagBase, false)
}

// update is `pdw update` and, with background set, the auto-update worker. Both
// remember a release this machine refused; only the worker waits before it
// tries that release again, and only the worker reports to the warehouse.
func update(args []string, stdout, stderr io.Writer, getenv func(string) string, flagBase string, background bool) int {
	fs := flag.NewFlagSet("update", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	check := fs.Bool("check", false, "only report whether an update is available")
	force := fs.Bool("force", false, "reinstall even if already on the latest version")
	target := fs.String("target", "", "path to replace (default: this binary)")
	if err := fs.Parse(args); err != nil {
		fmt.Fprintln(stderr, "pdw update:", err)
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintln(stderr, "pdw update: unexpected positional arguments")
		return 2
	}

	var savedBase string
	if loaded, _, err := cliconfig.Resolve(getenv); err == nil {
		savedBase = loaded.BaseURL
	}
	appURL := firstNonEmpty(flagBase, getenv("PDW_API_URL"), savedBase, defaultBaseURL)
	resolvedTarget := *target
	if resolvedTarget == "" {
		exe, err := os.Executable()
		if err != nil {
			fmt.Fprintf(stderr, "pdw update: cannot determine current binary path: %v\n", err)
			return 1
		}
		resolvedTarget = exe
	}

	client := selfupdate.NewClient(appURL)

	ctx := context.Background()
	rel, err := client.LatestRelease(ctx)
	if err != nil {
		fmt.Fprintln(stderr, "pdw update:", err)
		return 1
	}

	newer, err := selfupdate.ShouldUpdate(version, rel.Version)
	if err != nil {
		fmt.Fprintln(stderr, "pdw update:", err)
		return 1
	}

	refusals := newRefusalStore(getenv)
	refusal, haveRefusal := refusals.load()
	refusedThis := haveRefusal && refusal.Version == rel.Version
	reporter := updateReporter{getenv: getenv, flagBase: flagBase, target: resolvedTarget}

	if *check {
		if newer {
			fmt.Fprintf(stdout, "update available: %s -> %s\n", version, rel.Version)
			if refusedThis {
				fmt.Fprintln(stdout, refusal.describe())
			}
		} else {
			fmt.Fprintf(stdout, "already up to date (%s)\n", rel.Version)
		}
		return 0
	}

	if !newer && !*force {
		if background {
			refusals.settle(reporter, nowFunc())
		}
		fmt.Fprintf(stdout, "already up to date (%s)\n", rel.Version)
		return 0
	}

	if background && refusedThis && !refusal.due(nowFunc()) {
		refusals.reportRefusal(reporter, nowFunc())
		return 0
	}

	binary, err := client.FetchBinary(ctx, rel, selfupdate.CurrentOS(), selfupdate.CurrentArch())
	var warning string
	if err == nil {
		warning, err = selfupdate.ApplyUpdate(resolvedTarget, binary, rel.Version)
	}
	var refused *selfupdate.RefusedError
	if errors.As(err, &refused) {
		fmt.Fprintf(stderr, "pdw update: %v; %s is unchanged\n", err, resolvedTarget)
		if err := refusals.record(refused, rel.Version, nowFunc()); err != nil {
			fmt.Fprintln(stderr, "pdw update: could not note the refusal:", err)
		}
		if background {
			refusals.reportRefusal(reporter, nowFunc())
		}
		return 1
	}
	if err != nil {
		fmt.Fprintln(stderr, "pdw update:", err)
		return 1
	}
	if warning != "" {
		fmt.Fprintln(stderr, "pdw update:", warning)
	}
	if background {
		refusals.settle(reporter, nowFunc())
	}
	fmt.Fprintf(stdout, "updated %s to %s\n", resolvedTarget, rel.Version)
	return 0
}
