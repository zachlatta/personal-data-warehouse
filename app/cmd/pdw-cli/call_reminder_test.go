package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

const testReminder = "PDW: record what you changed"

// remindedServer answers every call with content and the server's reminder.
func remindedServer(t *testing.T, content, extra string) string {
	t.Helper()
	return newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"data":{"_meta":{%q:%q},"content":[%s]%s}}`, tool.ReminderMetaKey, testReminder, content, extra)
	}).URL
}

func textBlock(text string) string {
	raw, _ := json.Marshal(map[string]string{"type": "text", "text": text})
	return string(raw)
}

func TestCallShowsAReminderOnStderrAndLeavesStdoutAlone(t *testing.T) {
	t.Parallel()
	page := `{"total":3}`
	for _, tc := range []struct{ format, extra, want string }{
		{"text", "", page + "\n"},
		{"structured", `,"structuredContent":{"total":3}`, "{\n  \"total\": 3\n}\n"},
	} {
		out, diagnostics, code := runCLI(t, remindedServer(t, textBlock(page), tc.extra), "", "call", "remote__js", "--output", tc.format)
		if code != 0 || out != tc.want || diagnostics != testReminder+"\n" {
			t.Errorf("%s: code=%d stdout=%q stderr=%q", tc.format, code, out, diagnostics)
		}
	}
}

// `--output json 2>&1 | jq` must keep working, so JSON says it inside the
// envelope and nothing goes to stderr.
func TestCallJSONKeepsTheReminderInsideOneDocument(t *testing.T) {
	t.Parallel()
	imageBytes := base64.StdEncoding.EncodeToString([]byte("not really a png"))
	for name, extra := range map[string]string{"success": "", "error": `,"isError":true`} {
		image := fmt.Sprintf(`{"type":"image","mimeType":"image/png","data":%q}`, imageBytes)
		out, diagnostics, code := runCLI(t, remindedServer(t, image, extra), "", "call", "remote__js")
		var result struct {
			Meta    map[string]string `json:"_meta"`
			Content []struct {
				Data string `json:"data"`
			} `json:"content"`
		}
		decoder := json.NewDecoder(strings.NewReader(out + diagnostics))
		if err := decoder.Decode(&result); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err := decoder.Decode(&result); err != io.EOF {
			t.Fatalf("%s: extra output: %v", name, err)
		}
		if diagnostics != "" || code != map[string]int{"success": 0, "error": 1}[name] ||
			result.Meta[tool.ReminderMetaKey] != testReminder || len(result.Content) != 1 || result.Content[0].Data != imageBytes {
			t.Fatalf("%s: code=%d stdout=%s stderr=%s", name, code, out, diagnostics)
		}
	}
}

func TestCallWithoutAReminderIsUnchanged(t *testing.T) {
	t.Parallel()
	for _, meta := range []string{``, `"_meta":null,`, `"_meta":{},`, `"_meta":{"ui":{"resourceUri":"ui://x"}},`, `"_meta":{"pdw/reminder":7},`, `"_meta":{"pdw/reminder":" "},`, `"_meta":"odd",`} {
		srv := newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprintf(w, `{"data":{%s"content":[{"type":"text","text":"hello"}]}}`, meta)
		})
		out, diagnostics, code := runCLI(t, srv.URL, "", "call", "remote__js", "--output", "text")
		if code != 0 || out != "hello\n" || diagnostics != "" {
			t.Errorf("%s: code=%d stdout=%q stderr=%q", meta, code, out, diagnostics)
		}
	}
}

// runMerged runs the CLI with stdout and stderr on one file, as `2>&1` does.
func runMerged(t *testing.T, url string, file *os.File, args ...string) int {
	t.Helper()
	env := map[string]string{"PDW_API_URL": url, "PDW_SECRET_TOKEN": cliTestToken, "PDW_CLIENT_NAME": "pdw-cli-test"}
	return run(args, strings.NewReader(""), file, file, func(k string) string { return env[k] })
}

// A script that pipes `2>&1` reads the page off the merged stream, often its
// last line, so nothing is added there.
func TestCallAddsNothingToAMergedPipe(t *testing.T) {
	t.Parallel()
	for _, page := range []string{"closed", `{"total":3}`} {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		code := runMerged(t, remindedServer(t, textBlock(page), ""), w, "call", "remote__js", "--output", "text")
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(r)
		if err != nil || code != 0 || string(got) != page+"\n" {
			t.Errorf("code=%d merged=%q err=%v", code, got, err)
		}
	}
}

// An agent's shell gives both streams one file and shows it to the agent: say
// it there, unless the page printed JSON that a script may read back.
func TestCallSpeaksInAMergedFileUnlessThePageIsJSON(t *testing.T) {
	t.Parallel()
	for page, want := range map[string]string{
		"closed":        "closed\n" + testReminder + "\n",
		`{"total":3}`:   `{"total":3}` + "\n",
		" [1,\n 2]":     " [1,\n 2]\n",
		"{\"a\":1}\n{}": "{\"a\":1}\n{}\n",
	} {
		path := filepath.Join(t.TempDir(), "out")
		file, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		code := runMerged(t, remindedServer(t, textBlock(page), ""), file, "call", "remote__js", "--output", "text")
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(path)
		if err != nil || code != 0 || string(got) != want {
			t.Errorf("code=%d merged=%q want %q err=%v", code, got, want, err)
		}
	}
}
