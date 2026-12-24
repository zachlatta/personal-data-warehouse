package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/cliconfig"
	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/selfupdate"
)

const (
	// updateRefusalFile sits next to config.json and exists while this machine
	// refuses (or has not yet reported that it stopped refusing) a release.
	updateRefusalFile = "update-refused.json"
	// updateHeartbeatPipeline is the ops.uploader_heartbeats pipeline refusals
	// are posted under. The uploader_heartbeats row of
	// marts_ops.pipeline_health reads it (UPDATER_HEARTBEAT_PIPELINE in
	// pipeline_health.py).
	updateHeartbeatPipeline = "pdw_update"
	// The background worker tries one release at most this often: at once, then
	// 1, 2, 4 and 8 hours after the refusal before. A machine that was only too
	// busy gets another chance; a broken release is downloaded five times, not
	// every five minutes. The next release starts afresh, and `pdw update`
	// always tries.
	maxRefusedAttempts = 5
	refusedRetryDelay  = time.Hour
	// refusalReportEvery repeats the report while the release is still refused,
	// so a machine that is gone ages out of the health row and one that is
	// stuck does not (UPDATER_REFUSAL_WINDOW in pipeline_health.py).
	refusalReportEvery = 24 * time.Hour
)

// updateRefusal is the on-disk record of the release this machine refused.
type updateRefusal struct {
	Version     string    `json:"version"`
	Reason      string    `json:"reason"`
	Attempts    int       `json:"attempts"`
	LastAttempt time.Time `json:"last_attempt"`
	// LastReport is the last time the warehouse was told; zero if it never was.
	LastReport time.Time `json:"last_report"`
}

// nextAttempt is when the worker may download the release again; ok is false
// when it has used up its attempts and waits for another release.
func (r updateRefusal) nextAttempt() (at time.Time, ok bool) {
	if r.Attempts >= maxRefusedAttempts {
		return time.Time{}, false
	}
	return r.LastAttempt.Add(refusedRetryDelay << max(r.Attempts-1, 0)), true
}

func (r updateRefusal) due(now time.Time) bool {
	at, ok := r.nextAttempt()
	// An attempt dated in the future is a clock that has since been corrected.
	return ok && (!now.Before(at) || now.Before(r.LastAttempt))
}

func (r updateRefusal) reportDue(now time.Time) bool {
	return r.LastReport.Before(r.LastAttempt) || now.Sub(r.LastReport) >= refusalReportEvery
}

// describe is one line for a person: what was refused, why, and what is next.
func (r updateRefusal) describe() string {
	next := "not tried again until another release or `pdw update`"
	if at, ok := r.nextAttempt(); ok {
		next = "tried again after " + at.UTC().Format("2006-01-02 15:04 UTC")
	}
	return fmt.Sprintf("this machine refused %s (attempt %d of %d): %s; %s", r.Version, r.Attempts, maxRefusedAttempts, r.Reason, next)
}

// refusalStore reads and writes the record. An empty path (no config folder)
// stores nothing; the background worker never runs without one.
type refusalStore struct{ path string }

func newRefusalStore(getenv func(string) string) refusalStore {
	cfgPath, err := cliconfig.Path(getenv)
	if err != nil {
		return refusalStore{}
	}
	return refusalStore{path: filepath.Join(filepath.Dir(cfgPath), updateRefusalFile)}
}

func (s refusalStore) load() (updateRefusal, bool) {
	if s.path == "" {
		return updateRefusal{}, false
	}
	body, err := os.ReadFile(s.path)
	if err != nil {
		return updateRefusal{}, false
	}
	var r updateRefusal
	if err := json.Unmarshal(body, &r); err != nil || r.Version == "" {
		return updateRefusal{}, false
	}
	return r, true
}

func (s refusalStore) save(r updateRefusal) error {
	if s.path == "" {
		return nil
	}
	return writeJSONFile(s.path, r)
}

func (s refusalStore) clear() {
	if s.path != "" {
		_ = os.Remove(s.path)
	}
}

// record notes one more refusal of a release, or the first of a new one.
func (s refusalStore) record(refused *selfupdate.RefusedError, release string, now time.Time) error {
	r, _ := s.load()
	if r.Version != release {
		r = updateRefusal{Version: release, LastReport: r.LastReport}
	}
	r.Attempts++
	r.Reason, r.LastAttempt = refused.Reason, now
	return s.save(r)
}

// updateReporter posts the updater's state for one binary to the warehouse.
type updateReporter struct {
	getenv   func(string) string
	flagBase string
	target   string
}

func (u updateReporter) post(exitCode int, text string, now time.Time) error {
	cfg := resolveHeartbeatConfig(u.getenv, u.flagBase, "")
	if problem := cfg.Problem(); problem != "" {
		return errors.New(problem)
	}
	client, err := ingestclient.New(cfg.BaseURL, cfg.Token, ingestclient.WithTimeout(30*time.Second))
	if err != nil {
		return err
	}
	_, err = client.PostHeartbeat(ingestclient.Heartbeat{
		Pipeline: updateHeartbeatPipeline,
		// The phone's modules share a hostname and each carry their own pdw.
		Device:   defaultHeartbeatDevice() + ":" + u.target,
		RanAt:    now.UTC().Format(time.RFC3339Nano),
		ExitCode: exitCode,
		Error:    text,
	})
	return err
}

// reportRefusal tells the warehouse about the stored refusal when it has not
// heard of the last attempt, or not for a day. A failed post is tried again by
// the next worker.
func (s refusalStore) reportRefusal(u updateReporter, now time.Time) {
	r, ok := s.load()
	if !ok || !r.reportDue(now) {
		return
	}
	if u.post(1, r.describe(), now) == nil {
		r.LastReport = now
		_ = s.save(r)
	}
}

// settle drops the record once this machine runs the latest release. If the
// warehouse was told of the refusal, it is told of the recovery first, and the
// record stays until that has worked.
func (s refusalStore) settle(u updateReporter, now time.Time) {
	r, ok := s.load()
	if !ok {
		return
	}
	if !r.LastReport.IsZero() && u.post(0, "", now) != nil {
		return
	}
	s.clear()
}
