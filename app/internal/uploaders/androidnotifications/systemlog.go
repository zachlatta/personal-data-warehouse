package androidnotifications

// The system-log tail: `pdw ingest android-notifications tail-system-log`.
//
// A notification listener hears a notification posted and removed, and
// nothing in between. Android's system server and System UI log the rest to
// the `events` log buffer (frameworks/base EventLogTags): when a notification
// came on screen and left it, was expanded, tapped, had an action button
// pressed, buzzed or rang (or was muted), and was cancelled with how long it
// lived and was seen; when the shade opened and closed, a heads-up peeked,
// the screen turned on or off, and the lock screen showed. The tail runs
// `logcat` on that buffer for as long as it lives (the buffer is 256 KiB, a
// few hours at most, so reading it now and then would lose events), turns each
// line into one event in the listener's shape, and writes it into its own
// spool for the uploader. Event ids are a hash of the log line, so a restart
// that re-reads from the saved cursor writes the same ids and the warehouse
// upserts them once.

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// SystemLogVersion is stamped on every system-log event as listener_version's
// counterpart, so a change in what the tail records can be told apart later.
// Version 2 (2026-12) reads each line by its whole shape and exits when its
// binary is replaced; version 1 counted fields from the right and misread every
// seven-value notification_alert.
const SystemLogVersion = 2

// fieldKind is what one logged value may look like.
type fieldKind string

const (
	number fieldKind = `(-?[0-9]+)`
	word   fieldKind = `([a-z][a-z0-9_]*)`
	// text holds no comma; freeText may (an assistant's list of replies).
	text     fieldKind = `([^,]*)`
	freeText fieldKind = `(.*)`
)

type systemLogField struct {
	name string
	kind fieldKind
}

func numbers(names ...string) []systemLogField {
	fields := make([]systemLogField, len(names))
	for i, name := range names {
		fields[i] = systemLogField{name, number}
	}
	return fields
}

// notificationKey is StatusBarNotification's key, user|package|id|tag|uid,
// which ends in |user|package|g:<section> more when Android grouped the
// notification itself. The tag is the app's and may hold commas and pipes, so a
// line cannot be split on commas: the key ends where its uid (or that group)
// does.
const notificationKey = `(-?[0-9]+\|[^|]*\|-?[0-9]+\|.*?\|[0-9]+(?:\|-?[0-9]+\|[^|,]*\|g:[^|,]*)?)`

// systemLogShape is one way Android writes a tag: the fields after the key,
// and the pattern the whole payload must match.
type systemLogShape struct {
	fields  []systemLogField
	pattern *regexp.Regexp
}

// systemLogTag is one event-log tag the tail records: its event_type, whether
// its payload starts with the notification key, and every shape it is known to
// have.
type systemLogTag struct {
	eventType string
	keyed     bool
	shapes    []systemLogShape
}

func newSystemLogTag(eventType string, keyed bool, shapes ...[]systemLogField) systemLogTag {
	tag := systemLogTag{eventType: eventType, keyed: keyed}
	for _, fields := range shapes {
		var parts []string
		if keyed {
			parts = append(parts, notificationKey)
		}
		for _, field := range fields {
			parts = append(parts, string(field.kind))
		}
		tag.shapes = append(tag.shapes, systemLogShape{fields, regexp.MustCompile("^" + strings.Join(parts, ",") + "$")})
	}
	return tag
}

func keyedTag(eventType string, shapes ...[]systemLogField) systemLogTag {
	return newSystemLogTag(eventType, true, shapes...)
}

func phoneTag(eventType string, fields []systemLogField) systemLogTag {
	return newSystemLogTag(eventType, false, fields)
}

// systemLogTags are frameworks/base EventLogTags, checked against the Pixel's
// /system/etc/event-log-tags on Android 17 (2026-10-24, and 2026-12-23 on build
// CP4A.261205.008.B2). notification_alert gained its two light reasons with an
// Android update on 2026-11-20. tests/fixtures/android_system_log_lines.json
// holds lines of each alert and adjusted shape; the ingest
// (android_system_log.py) reads those two tags by the same rules.
var systemLogTags = map[string]systemLogTag{
	"notification_visibility": keyedTag("visibility", numbers("visible", "lifespan_ms", "freshness_ms", "exposure_ms", "rank")),
	"notification_expansion":  keyedTag("expansion", numbers("user_action", "expanded", "lifespan_ms", "freshness_ms", "exposure_ms")),
	"notification_clicked":    keyedTag("clicked", numbers("lifespan_ms", "freshness_ms", "exposure_ms", "rank", "count")),
	"notification_action_clicked": keyedTag("action_clicked", append(
		[]systemLogField{{"pending_intent_id", text}, {"pending_intent", freeText}},
		numbers("action_index", "lifespan_ms", "freshness_ms", "exposure_ms", "rank", "count")...)),
	"notification_alert": keyedTag("alert",
		numbers("buzz", "beep", "blink", "politeness", "mute_reason"),
		numbers("buzz", "beep", "blink", "politeness", "mute_reason", "notification_light_reason", "priority_light_reason")),
	"notification_canceled": keyedTag("canceled", append(
		numbers("removal_reason", "lifespan_ms", "freshness_ms", "exposure_ms", "rank", "count"),
		systemLogField{"canceled_by_listener", text})),
	"notification_autogrouped":       keyedTag("autogrouped", nil),
	"notification_unautogrouped":     keyedTag("unautogrouped", nil),
	"notification_adjusted":          keyedTag("adjusted", []systemLogField{{"adjustment_type", word}, {"new_value", freeText}}),
	"notification_cancel_prevented":  keyedTag("cancel_prevented", nil),
	"notification_summary_converted": keyedTag("summary_converted", nil),
	"sysui_heads_up_status":          keyedTag("heads_up", numbers("visible")),
	"notification_panel_revealed":    phoneTag("shade_opened", numbers("items")),
	"notification_panel_hidden":      phoneTag("shade_closed", nil),
	"screen_toggled":                 phoneTag("screen", numbers("screen_state")),
	"sysui_status_bar_state":         phoneTag("status_bar", numbers("status_bar_state", "keyguard_showing", "keyguard_occluded", "bouncer_showing", "secure", "currently_insecure")),
}

// `logcat -v epoch,uid`: seconds.millis, uid, pid, tid, priority, tag: payload.
var systemLogLine = regexp.MustCompile(`^\s*(\d+)\.(\d{3})\d*\s+(\S+)\s+(\d+)\s+(\d+)\s+[VDIWEF]\s+([A-Za-z0-9_]+): ?(.*)$`)

// parseSystemLogLine turns one logcat line into an event, or nil for a line
// the tail does not record.
func parseSystemLogLine(line string) map[string]any {
	m := systemLogLine.FindStringSubmatch(line)
	if m == nil {
		return nil
	}
	tag, ok := systemLogTags[m[6]]
	if !ok {
		return nil
	}
	secs, _ := strconv.ParseInt(m[1], 10, 64)
	millis, _ := strconv.ParseInt(m[2], 10, 64)
	sum := sha256.Sum256([]byte(strings.TrimSpace(line)))
	event := map[string]any{
		"event_id":         "syslog-" + hex.EncodeToString(sum[:16]),
		"event_type":       tag.eventType,
		"event_source":     "system_log",
		"event_at_ms":      secs*1000 + millis,
		"listener_version": SystemLogVersion,
		"log_tag":          m[6],
		"log_line":         strings.TrimSpace(line),
	}
	payload := strings.TrimSpace(m[7])
	payload = strings.TrimSuffix(strings.TrimPrefix(payload, "["), "]")
	values, ok := tag.read(payload)
	if !ok {
		// A shape Android did not have when this was written: keep the line,
		// say so, and store no value under a name that may not be its own.
		event["unknown_shape"] = true
		return event
	}
	for name, value := range values {
		event[name] = value
	}
	if tag.eventType == "canceled" {
		if reason, ok := event["removal_reason"].(int64); ok {
			event["removal_reason_name"] = removalReasonName(reason)
		}
	}
	return event
}

// read names a payload's values by the shape it matches, or reports that it
// matches none.
func (tag systemLogTag) read(payload string) (map[string]any, bool) {
	for _, shape := range tag.shapes {
		found := shape.pattern.FindStringSubmatch(payload)
		if found == nil {
			continue
		}
		found = found[1:]
		values := map[string]any{}
		if tag.keyed {
			readNotificationKey(values, found[0])
			found = found[1:]
		}
		for i, field := range shape.fields {
			if field.kind == number {
				n, err := strconv.ParseInt(found[i], 10, 64)
				if err != nil {
					return nil, false
				}
				values[field.name] = n
				continue
			}
			value := strings.TrimSpace(found[i])
			if value == "NULL" {
				value = ""
			}
			values[field.name] = value
		}
		return values, true
	}
	return nil, false
}

func readNotificationKey(values map[string]any, key string) {
	pieces := strings.Split(key, "|")
	values["notification_key"] = key
	values["user_id"], _ = strconv.Atoi(pieces[0])
	values["package_name"] = pieces[1]
	values["notification_id"], _ = strconv.Atoi(pieces[2])
	if t := strings.Join(pieces[3:len(pieces)-1], "|"); t != "null" {
		values["tag"] = t
	}
}

// systemLogFilter drops repeats that carry nothing new. A notification that
// re-posts every second (a parking timer) logs an "alert" each time even when
// it makes no sound; the status bar and screen log the same state again when
// nothing changed. A real alert (buzz, beep or blink) is always kept, and so is
// a line of an unknown shape, whose values nobody can compare.
type systemLogFilter struct {
	last map[string]string
}

func (f *systemLogFilter) keep(event map[string]any) bool {
	if f.last == nil {
		f.last = map[string]string{}
	}
	if event["unknown_shape"] == true {
		return true
	}
	var key, state string
	switch event["event_type"] {
	case "alert":
		if event["buzz"] != int64(0) || event["beep"] != int64(0) || event["blink"] != int64(0) {
			return true
		}
		key = "alert|" + fmt.Sprint(event["notification_key"])
		state = fmt.Sprint(event["politeness"], ",", event["mute_reason"], ",",
			event["notification_light_reason"], ",", event["priority_light_reason"])
	case "status_bar":
		key = "status_bar"
		state = fmt.Sprint(event["status_bar_state"], event["keyguard_showing"], event["keyguard_occluded"], event["bouncer_showing"])
	case "screen":
		key = "screen"
		state = fmt.Sprint(event["screen_state"])
	default:
		return true
	}
	if f.last[key] == state {
		return false
	}
	if len(f.last) > 10000 {
		f.last = map[string]string{}
	}
	f.last[key] = state
	return true
}

// writeSpoolEvent writes one event as the listener does: into .tmp/, then
// renamed into place, named by its epoch milliseconds and id.
func writeSpoolEvent(dir string, event map[string]any) error {
	tmp := filepath.Join(dir, ".tmp")
	if err := os.MkdirAll(tmp, 0o700); err != nil {
		return err
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	name := fmt.Sprintf("%013d-%s.json", event["event_at_ms"], event["event_id"])
	partial := filepath.Join(tmp, name)
	if err := os.WriteFile(partial, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(partial, filepath.Join(dir, name))
}

// Tail reads logcat output and spools what it records. It returns when the
// reader ends.
type Tail struct {
	SpoolDir   string
	CursorFile string
	Logger     common.Logger
	filter     systemLogFilter
}

// Consume spools every recorded line of r and saves the cursor (the last
// line's timestamp) after each write.
func (t *Tail) Consume(r io.Reader) (int, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	scanner.Split(wholeLines)
	written := 0
	for scanner.Scan() {
		event := parseSystemLogLine(scanner.Text())
		if event == nil || !t.filter.keep(event) {
			continue
		}
		if err := writeSpoolEvent(t.SpoolDir, event); err != nil {
			return written, err
		}
		written++
		if t.CursorFile != "" {
			ms := event["event_at_ms"].(int64)
			cursor := fmt.Sprintf("%d.%03d", ms/1000, ms%1000)
			if err := writeFileAtomic(t.CursorFile, []byte(cursor+"\n")); err != nil {
				return written, err
			}
		}
	}
	return written, scanner.Err()
}

// wholeLines is bufio.ScanLines without a last line that has no newline. When
// logcat is killed that line may be cut short, and a cut line would be stored
// under its own id beside the whole one; the cursor is still before it, so the
// next tail reads it whole.
func wholeLines(data []byte, atEOF bool) (int, []byte, error) {
	if atEOF && bytes.IndexByte(data, '\n') < 0 {
		return len(data), nil, nil
	}
	return bufio.ScanLines(data, atEOF)
}

func writeFileAtomic(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// logcatArgs is the logcat command line: the events buffer, epoch times, only
// the recorded tags, from the cursor when there is one (a line at the cursor
// is read again and gets the same id) or else the whole buffer.
func logcatArgs(cursor string) []string {
	args := []string{"-b", "events", "-v", "epoch,uid"}
	if cursor != "" {
		args = append(args, "-T", cursor)
	}
	args = append(args, "-s")
	return append(args, sortedSystemLogTags()...)
}

func sortedSystemLogTags() []string {
	tags := make([]string, 0, len(systemLogTags))
	for tag := range systemLogTags {
		tags = append(tags, tag)
	}
	sort.Strings(tags)
	return tags
}

// TailUsage is `pdw ingest android-notifications tail-system-log --help`.
const TailUsage = `pdw ingest android-notifications tail-system-log - record what happens to each notification on screen.

USAGE
  pdw ingest android-notifications tail-system-log --spool-dir DIR [--cursor-file PATH]
                                                   [--logcat PATH]

Runs ON the phone, as root, for as long as the phone is up (the
pdw-android-notifications Magisk service supervises it). Follows Android's
events log and writes one JSON event per notification state change into
DIR, which ` + "`pdw ingest android-notifications --system-log-spool-dir DIR`" + ` sends:

  visibility      came on screen (visible=1) or left it (0), with how long it
                  had lived (lifespan_ms) and been seen (exposure_ms)
  expansion       expanded (expanded=1) or collapsed, by Zach (user_action=1)
  clicked         tapped
  action_clicked  an action button pressed (action_index into its actions)
  alert           buzzed, beeped or blinked, or was muted (mute_reason), and
                  why its light did or did not come on
  canceled        removed, with Android's reason and its lifespan and exposure
  heads_up        a heads-up peek shown (visible=1) or gone
  autogrouped, unautogrouped, adjusted, cancel_prevented, summary_converted
  shade_opened, shade_closed, screen, status_bar   (the phone around them)

Restarts resume from the cursor file (default: next to DIR); a re-read line
gets the same event id, so nothing is stored twice. When its own binary is
replaced (pdw updates itself) it exits 0 within a minute, so the supervisor
starts the new one. A line whose shape it does not know is kept whole in
log_line with unknown_shape set and none of its values named.

FLAGS
  --spool-dir DIR      Where events are written (required).
  --cursor-file PATH   The last recorded line's time (default DIR/../system-log.cursor).
  --logcat PATH        The logcat binary (default logcat).
`

// executableFiles is the file this process runs and the path it was started
// from, which stop being the same file when pdw updates itself. A variable for
// the tests.
var executableFiles = func() (os.FileInfo, string, error) {
	path, err := os.Executable()
	if err != nil {
		return nil, "", err
	}
	// The running file, even when the one at path is already another.
	running, err := os.Stat("/proc/self/exe")
	if err != nil {
		running, err = os.Stat(path)
	}
	return running, path, err
}

// binaryCheckInterval is how often the tail looks for a new binary.
var binaryCheckInterval = time.Minute

// binaryReplaced reports whether path now holds another file than the running
// one. A missing file is not a replacement: there is nothing to start instead.
func binaryReplaced(running os.FileInfo, path string) bool {
	now, err := os.Stat(path)
	return err == nil && !os.SameFile(running, now)
}

// stopWhenReplaced calls stop once this process's binary has been replaced, and
// returns when that happens or done closes.
func stopWhenReplaced(done <-chan struct{}, running os.FileInfo, path string, stop func()) {
	ticker := time.NewTicker(binaryCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			if binaryReplaced(running, path) {
				stop()
				return
			}
		}
	}
}

// RunTail is the tail-system-log entry point.
func RunTail(args []string, stdout, stderr io.Writer) int {
	fs := common.NewFlagSet("pdw ingest android-notifications tail-system-log")
	spoolDir := fs.String("spool-dir", "", "")
	cursorFile := fs.String("cursor-file", "", "")
	logcat := fs.String("logcat", "logcat", "")
	if _, code, done := common.ParseArgs(fs, args, TailUsage, stdout, stderr); done {
		return code
	}
	if *spoolDir == "" {
		return common.UsageError(fs, stderr, "--spool-dir is required")
	}
	if *cursorFile == "" {
		*cursorFile = filepath.Join(filepath.Dir(filepath.Clean(*spoolDir)), "system-log.cursor")
	}
	logger := common.NewWriterLogger(stdout)
	cursor := ""
	if raw, err := os.ReadFile(*cursorFile); err == nil {
		cursor = strings.TrimSpace(string(raw))
	} else if !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(stderr, "pdw ingest android-notifications tail-system-log: %v\n", err)
		return common.ExitFailure
	}
	cmd := exec.Command(*logcat, logcatArgs(cursor)...)
	cmd.Stderr = stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		fmt.Fprintf(stderr, "pdw ingest android-notifications tail-system-log: %v\n", err)
		return common.ExitFailure
	}
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(stderr, "pdw ingest android-notifications tail-system-log: %v\n", err)
		return common.ExitFailure
	}
	logger.Infof("Following the events log from %s", common.FirstNonEmpty(cursor, "the start of the buffer"))
	started := time.Now()
	// The tail outlives many releases: without this it ran a deleted binary for
	// weeks. Ending logcat ends Consume; what it had not read stays in Android's
	// buffer, after the cursor, for the next tail.
	var replaced atomic.Bool
	done := make(chan struct{})
	if running, path, err := executableFiles(); err != nil {
		logger.Warningf("Cannot tell when pdw is updated, so this tail will not restart for it: %v", err)
	} else {
		go stopWhenReplaced(done, running, path, func() {
			replaced.Store(true)
			_ = cmd.Process.Kill()
		})
	}
	tail := &Tail{SpoolDir: *spoolDir, CursorFile: *cursorFile, Logger: logger}
	written, err := tail.Consume(out)
	close(done)
	waitErr := cmd.Wait()
	logger.Infof("logcat ended after %s; %d events written", time.Since(started).Round(time.Second), written)
	if err != nil {
		fmt.Fprintf(stderr, "pdw ingest android-notifications tail-system-log: %v\n", err)
		return common.ExitFailure
	}
	if replaced.Load() {
		logger.Infof("pdw was replaced by another version; exiting so it starts")
		return 0
	}
	if waitErr != nil {
		fmt.Fprintf(stderr, "pdw ingest android-notifications tail-system-log: logcat: %v\n", waitErr)
		return common.ExitFailure
	}
	return 0
}

// removalReasonName is NotificationListenerService's REASON_* name, as the
// listener records it.
func removalReasonName(reason int64) string {
	names := map[int64]string{
		1: "click", 2: "cancel", 3: "cancel_all", 4: "error", 5: "package_changed",
		6: "user_stopped", 7: "package_banned", 8: "app_cancel", 9: "app_cancel_all",
		10: "listener_cancel", 11: "listener_cancel_all", 12: "group_summary_canceled",
		13: "group_optimization", 14: "package_suspended", 15: "profile_turned_off",
		16: "unautobundled", 17: "channel_banned", 18: "snoozed", 19: "timeout",
		20: "channel_removed", 21: "clear_data", 22: "assistant_cancel", 23: "lockdown",
	}
	if name, ok := names[reason]; ok {
		return name
	}
	return fmt.Sprintf("reason_%d", reason)
}
