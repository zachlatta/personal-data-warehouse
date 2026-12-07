// Package mcpappstest runs an MCP Apps view against a mock host in Node, so a
// test can drive a view's postMessage bridge the way T3 Code or another MCP
// Apps host would.
package mcpappstest

import (
	_ "embed"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

//go:embed mockhost.mjs
var mockHost []byte

// Run mounts html in the mock host and runs scenario, an ES module body with
// `view` (the mounted view: sent, deliver, respond, notify, next, settle,
// document, window), `mount`, `fail` and `data` (the JSON-decoded data
// argument) in scope. The test fails when the scenario throws or calls fail.
// It returns what the scenario printed. Without Node the test is skipped,
// like the other client-half tests here.
func Run(t *testing.T, html string, data []byte, scenario string) string {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed; the MCP Apps view half is skipped")
	}
	dir := t.TempDir()
	files := map[string][]byte{"mockhost.mjs": mockHost, "view.html": []byte(html), "data.json": data}
	if data == nil {
		files["data.json"] = []byte("null")
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	module := `import { readFileSync } from "node:fs";
import { mount, fail } from "./mockhost.mjs";
const html = readFileSync(new URL("./view.html", import.meta.url), "utf8");
const data = JSON.parse(readFileSync(new URL("./data.json", import.meta.url), "utf8"));
// A page that needs globals the default mount lacks is mounted by the
// scenario itself, with options; view is then null.
let view = null;
try { view = mount(html); } catch (error) { view = null; }
try {
` + scenario + `
} catch (error) {
  fail(error && error.stack || String(error));
}
process.exit(0);
`
	path := filepath.Join(dir, "scenario.mjs")
	if err := os.WriteFile(path, []byte(module), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(node, "--no-warnings", path)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mock MCP Apps host: %v\n%s", err, out)
	}
	return string(out)
}
