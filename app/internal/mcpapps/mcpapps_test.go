package mcpapps

import (
	"encoding/json"
	"strings"
	"testing"
)

func decodeMeta(t *testing.T, raw string) map[string]any {
	t.Helper()
	var meta map[string]any
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		t.Fatal(err)
	}
	return meta
}

func TestToolUIFromMetaReadsTheNestedAndTheLegacyKey(t *testing.T) {
	ui, ok := ToolUIFromMeta(decodeMeta(t, `{"ui":{"resourceUri":"ui://board/view","visibility":["app"]}}`))
	if !ok || ui.ResourceURI != "ui://board/view" || len(ui.Visibility) != 1 || ui.ModelVisible() || !ui.AppVisible() {
		t.Fatalf("nested = %+v ok=%v", ui, ok)
	}
	ui, ok = ToolUIFromMeta(decodeMeta(t, `{"ui/resourceUri":"ui://legacy/view"}`))
	if !ok || ui.ResourceURI != "ui://legacy/view" || !ui.ModelVisible() || !ui.AppVisible() {
		t.Fatalf("legacy = %+v ok=%v", ui, ok)
	}
	if _, ok := ToolUIFromMeta(decodeMeta(t, `{"other":1}`)); ok {
		t.Fatal("a tool without _meta.ui declared a view")
	}
	// A list that names no one is not a list left out.
	for raw, model := range map[string]bool{
		`{"ui":{"resourceUri":"ui://board/view"}}`:                   true,
		`{"ui":{"resourceUri":"ui://board/view","visibility":null}}`: true,
		`{"ui":{"visibility":["model"]}}`:                            true, `{"ui":{"visibility":["model","app"]}}`: true,
		`{"ui":{"visibility":["app"]}}`: false, `{"ui":{"visibility":["other"]}}`: false, `{"ui":{"visibility":[]}}`: false,
	} {
		if ui, ok := ToolUIFromMeta(decodeMeta(t, raw)); !ok || ui.ModelVisible() != model {
			t.Errorf("%s: ModelVisible = %v ok=%v", raw, ui.ModelVisible(), ok)
		}
	}
	if ui, ok := ToolUIFromMeta(map[string]any{"ui": map[string]any{"visibility": []string{}}}); !ok || ui.ModelVisible() || ui.AppVisible() {
		t.Errorf("typed empty visibility = %+v ok=%v", ui, ok)
	}
	if _, ok := ToolUIFromMeta(nil); ok {
		t.Fatal("nil meta declared a view")
	}
}

func TestRewriteToolMetaMovesOnlyTheViewURI(t *testing.T) {
	meta := decodeMeta(t, `{"ui":{"resourceUri":"ui://board/view","visibility":["model","app"]},"ui/resourceUri":"ui://board/view","vendor":{"x":1}}`)
	out := RewriteToolMeta(meta, func(uri string) string { return "ui://connections/air/" + strings.TrimPrefix(uri, "ui://") })
	raw, _ := json.Marshal(out)
	want := `{"ui":{"resourceUri":"ui://connections/air/board/view","visibility":["model","app"]},"ui/resourceUri":"ui://connections/air/board/view","vendor":{"x":1}}`
	if string(raw) != want {
		t.Fatalf("rewritten = %s", raw)
	}
	if meta["ui"].(map[string]any)["resourceUri"] != "ui://board/view" {
		t.Fatal("the upstream definition was mutated")
	}
}

func TestToolMetaShape(t *testing.T) {
	raw, _ := json.Marshal(ToolMeta("ui://pdw/x", VisibilityApp))
	if string(raw) != `{"ui":{"resourceUri":"ui://pdw/x","visibility":["app"]}}` {
		t.Fatalf("meta = %s", raw)
	}
	raw, _ = json.Marshal(ToolMeta("ui://pdw/x"))
	if string(raw) != `{"ui":{"resourceUri":"ui://pdw/x"}}` {
		t.Fatalf("meta = %s", raw)
	}
}

func TestServerCapabilitiesAdvertiseTheExtension(t *testing.T) {
	raw, _ := json.Marshal(ServerCapabilities())
	if !strings.Contains(string(raw), `"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}`) || !strings.Contains(string(raw), `"logging":{}`) {
		t.Fatalf("capabilities = %s", raw)
	}
}

func TestInjectToolPrefixGoesBeforeTheViewsOwnScripts(t *testing.T) {
	for _, c := range []struct{ name, html, before string }{
		{"head", `<!doctype html><html><head><script>app()</script></head></html>`, `<html><head>`},
		{"head with attributes", `<HTML lang="en"><HEAD data-x="1"><script>app()</script>`, `<HEAD data-x="1">`},
		{"no head", `<html lang="en"><body><script>app()</script></body></html>`, `<html lang="en">`},
		{"fragment", `<script>app()</script>`, ``},
	} {
		out := InjectToolPrefix(c.html, "air__")
		shim := strings.Index(out, "data-pdw-mcp-app-shim")
		app := strings.Index(out, "app()")
		if shim < 0 || app < shim || !strings.Contains(out[:shim], c.before) {
			t.Errorf("%s: %s", c.name, out)
		}
		if strings.Count(out, "data-pdw-mcp-app-shim") != 1 {
			t.Errorf("%s: injected more than once", c.name)
		}
	}
	// <header> is not <head>.
	if out := InjectToolPrefix(`<header>x</header>`, "a__"); !strings.HasPrefix(out, "<script") {
		t.Fatalf("matched <header>: %s", out)
	}
}

func TestToolPrefixShimCannotBreakOutOfItsScript(t *testing.T) {
	shim := ToolPrefixShim(`x</script><script>alert(1)</script>`)
	if strings.Count(shim, "</script>") != 1 {
		t.Fatalf("prefix closed the script: %s", shim)
	}
}

func TestIsAppMIMETypeNormalizesSpelling(t *testing.T) {
	for _, ok := range []string{"text/html;profile=mcp-app", "text/html; profile=mcp-app", "TEXT/HTML; Profile=MCP-App", `text/html; charset=utf-8; profile="mcp-app"`} {
		if !IsAppMIMEType(ok) {
			t.Errorf("%q is an MCP App view", ok)
		}
	}
	for _, no := range []string{"text/html", "text/plain;profile=mcp-app", "text/html;profile=other", "", "text/html;;;"} {
		if IsAppMIMEType(no) {
			t.Errorf("%q is not an MCP App view", no)
		}
	}
}

type declaredTool struct {
	ui       ToolUI
	declared bool
}

func (d declaredTool) AppUI() (ToolUI, bool) { return d.ui, d.declared }

func TestCardOnlyIsAVisibilityThatLeavesOutTheModel(t *testing.T) {
	for name, c := range map[string]struct {
		tool any
		want bool
	}{
		"declares nothing": {struct{}{}, false},
		"no visibility":    {declaredTool{ToolUI{ResourceURI: "ui://example/view"}, true}, false},
		"model":            {declaredTool{ToolUI{Visibility: []string{"model"}}, true}, false},
		"model and app":    {declaredTool{ToolUI{Visibility: []string{"model", "app"}}, true}, false},
		"app":              {declaredTool{ToolUI{Visibility: []string{"app"}}, true}, true},
		"other":            {declaredTool{ToolUI{Visibility: []string{"other"}}, true}, true},
		"empty":            {declaredTool{ToolUI{Visibility: []string{}}, true}, true},
	} {
		if got := CardOnly(c.tool); got != c.want {
			t.Errorf("%s: CardOnly = %v", name, got)
		}
	}
}
