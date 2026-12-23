package androidnotifications

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// shapeCase is one line of tests/fixtures/android_system_log_lines.json, which
// the Python ingest reads too: the two readers must agree on every line.
type shapeCase struct {
	Name         string         `json:"name"`
	Line         string         `json:"line"`
	Fields       map[string]any `json:"fields"`
	UnknownShape bool           `json:"unknown_shape"`
}

func shapeCases(t *testing.T) []shapeCase {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "tests", "fixtures", "android_system_log_lines.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []shapeCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no cases")
	}
	return cases
}

// readFields is everything an event says beyond which line it came from.
func readFields(t *testing.T, event map[string]any) (map[string]any, bool) {
	t.Helper()
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	unknown := fields["unknown_shape"] == true
	for _, name := range []string{"event_id", "event_type", "event_source", "event_at_ms", "listener_version", "log_tag", "log_line", "unknown_shape"} {
		delete(fields, name)
	}
	return fields, unknown
}

func TestEachLineShapeIsReadByItsOwnFieldNames(t *testing.T) {
	for _, c := range shapeCases(t) {
		t.Run(c.Name, func(t *testing.T) {
			event := parseSystemLogLine(c.Line)
			if event == nil {
				t.Fatal("the line was not recorded")
			}
			if event["log_line"] != strings.TrimSpace(c.Line) {
				t.Fatalf("log_line = %q", event["log_line"])
			}
			fields, unknown := readFields(t, event)
			if unknown != c.UnknownShape {
				t.Errorf("unknown_shape = %t, want %t", unknown, c.UnknownShape)
			}
			if !reflect.DeepEqual(fields, c.Fields) {
				t.Errorf("fields = %v\nwant     %v", fields, c.Fields)
			}
		})
	}
}

func TestAVibrationReadsAsBuzzAndNotAsAMuteReason(t *testing.T) {
	event := parseSystemLogLine("1795800000.104  1000  1408  1408 I notification_alert: [0|com.example.chat|7|null|10123,1,0,0,0,0,1,201]")
	for name, want := range map[string]any{
		"buzz": int64(1), "beep": int64(0), "blink": int64(0), "politeness": int64(0), "mute_reason": int64(0),
		"notification_light_reason": int64(1), "priority_light_reason": int64(201),
		"notification_key": "0|com.example.chat|7|null|10123",
	} {
		if event[name] != want {
			t.Errorf("%s = %v, want %v", name, event[name], want)
		}
	}
}

// Every other tag is held to its shape too: a field Android adds to one of
// them must not shift its values either.
func TestOtherTagsWithAnUnexpectedFieldKeepOnlyTheLine(t *testing.T) {
	const key = "0|com.example.chat|7|null|10123"
	for _, payload := range []string{
		"notification_visibility: [" + key + ",1,347179,223,0,2,9]",
		"notification_canceled: [" + key + ",2,1,1,0,0,11,NULL,4]",
		"sysui_heads_up_status: [" + key + ",1,1]",
		"notification_autogrouped: " + key + ",1",
		"sysui_status_bar_state: [1,1,0,0,1,0,1]",
		"screen_toggled: [1,2]",
	} {
		event := parseSystemLogLine("1795800000.104  1000  1408  1408 I " + payload)
		if fields, unknown := readFields(t, event); !unknown || len(fields) != 0 {
			t.Errorf("%s: unknown = %t, fields = %v", payload, unknown, fields)
		}
	}
}

func TestTheRepeatFilterDecidesOnTheRealValues(t *testing.T) {
	const line = "1795800000.104  1000  1408  1408 I notification_alert: [0|com.example.chat|7|null|10123,"
	filter := systemLogFilter{}
	for i, step := range []struct {
		what, values string
		keep         bool
	}{
		{"first muted alert", "0,0,0,0,6,1,201]", true},
		{"the same muted alert again", "0,0,0,0,6,1,201]", false},
		{"a vibration", "1,0,0,0,0,1,201]", true},
		{"the same vibration again", "1,0,0,0,0,1,201]", true},
		{"a sound", "0,1,0,0,0,1,201]", true},
		{"the same sound again", "0,1,0,0,0,1,201]", true},
		{"muted for another reason", "0,0,0,0,5,1,201]", true},
		{"that one again", "0,0,0,0,5,1,201]", false},
		{"another light reason", "0,0,0,0,5,1,202]", true},
		{"a shape nobody knows", "0,0,0,0,5,1,202,9]", true},
		{"that shape again", "0,0,0,0,5,1,202,9]", true},
		{"five values, muted", "0,0,0,0,32]", true},
		{"five values, muted again", "0,0,0,0,32]", false},
	} {
		if got := filter.keep(parseSystemLogLine(line + step.values)); got != step.keep {
			t.Errorf("step %d, %s: keep = %t, want %t", i, step.what, got, step.keep)
		}
	}
}

// Killing logcat can cut its last line short, and a cut line is a different
// line: another id, and perhaps a shorter number. It is left for the re-read.
func TestALineCutOffAtTheEndIsNotStored(t *testing.T) {
	whole := "1795800000.104  1000  1408  1408 I notification_alert: [0|com.example.chat|7|null|10123,1,0,0,0,0,1,201]\n"
	cut := "1795800009.104  1000  1408  1408 I screen_toggled: 1"
	dir := filepath.Join(t.TempDir(), "spool")
	cursor := filepath.Join(t.TempDir(), "cursor")
	written, err := (&Tail{SpoolDir: dir, CursorFile: cursor}).Consume(strings.NewReader(whole + cut))
	if err != nil || written != 1 {
		t.Fatalf("written = %d, err = %v", written, err)
	}
	if raw, _ := os.ReadFile(cursor); strings.TrimSpace(string(raw)) != "1795800000.104" {
		t.Fatalf("cursor = %q", raw)
	}
}

// spooledLines are the log lines in a spool, sorted.
func spooledLines(t *testing.T, dir string) []string {
	t.Helper()
	names, err := spoolFiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, name := range names {
		event, err := readEvent(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, event["log_line"].(string))
	}
	sort.Strings(lines)
	return lines
}
