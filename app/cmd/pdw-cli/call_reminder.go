package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// printCallReminder prints the line a result carries for the agent
// (tool.ReminderMetaKey) to stderr, after the output. A JSON envelope already
// holds it, so --output json never comes here.
func printCallReminder(raw json.RawMessage, format string, stdout, stderr io.Writer) {
	var result struct {
		Meta map[string]json.RawMessage `json:"_meta"`
	}
	var reminder string
	if json.Unmarshal(raw, &result) != nil || json.Unmarshal(result.Meta[tool.ReminderMetaKey], &reminder) != nil {
		return
	}
	if reminder = strings.TrimSpace(reminder); reminder == "" || mergedForAScript(raw, format, stdout, stderr) {
		return
	}
	fmt.Fprintln(stderr, reminder)
}

// mergedForAScript reports whether stderr would land in what a script parses:
// both streams are one pipe (`2>&1 |`), or one file or terminal after JSON. An
// agent's own shell also gives both streams one file, and there it should read
// the reminder.
func mergedForAScript(raw json.RawMessage, format string, stdout, stderr io.Writer) bool {
	out, outIsFile := stdout.(*os.File)
	diagnostics, errIsFile := stderr.(*os.File)
	if !outIsFile || !errIsFile {
		return false
	}
	outInfo, outErr := out.Stat()
	errInfo, errErr := diagnostics.Stat()
	if outErr != nil || errErr != nil || !os.SameFile(outInfo, errInfo) {
		return false
	}
	if outInfo.Mode()&(os.ModeNamedPipe|os.ModeSocket) != 0 {
		return true
	}
	var printed bytes.Buffer
	if renderCallOutput(raw, format, &printed, io.Discard) != nil {
		return true
	}
	text := bytes.TrimSpace(printed.Bytes())
	return len(text) > 0 && (text[0] == '{' || text[0] == '[')
}
