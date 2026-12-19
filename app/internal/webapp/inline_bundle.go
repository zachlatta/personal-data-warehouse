package webapp

import (
	"fmt"
	"io/fs"
	"regexp"
	"strings"
	"sync"
)

var (
	inlineBundleOnce sync.Once
	inlineBundleCSS  string
	inlineBundleJS   string
	inlineBundleErr  error

	exportDeclPattern   = regexp.MustCompile(`(?m)^export\s+(?:async\s+)?(?:function|const|let|var)\s+([A-Za-z_$][A-Za-z0-9_$]*)`)
	exportReexportLine  = regexp.MustCompile(`(?m)^export\s*\{([^}]+)\}\s*from\s*["'][^"']+["'];?\s*$`)
	importNamedLine     = regexp.MustCompile(`(?m)^import\s*\{([^}]+)\}\s*from\s*["']([^"']+)["'];?\s*$`)
	importStarLine      = regexp.MustCompile(`(?m)^import\s*\*\s+as\s+([A-Za-z_$][A-Za-z0-9_$]*)\s+from\s*["']([^"']+)["'];?\s*$`)
	closeScriptPattern  = regexp.MustCompile(`(?i)</script`)
	closeStylePattern   = regexp.MustCompile(`(?i)</style`)
	appCSSShellBoundary = "/* ---- brand ---- */"
)

// InlineMutationReviewBundle returns the shared CSS and JS from the web SPA
// (format.js, ui.js, mutation_view.js, mutation_messages.js, plus design tokens
// and mutations.css) packaged for the inline review iframe
// (/mutation-review/inline/requests/<id>). Inlining the exact embedded SPA
// modules under a per-request CSP nonce keeps a single source of truth without
// requiring CORS module fetches from opaque-origin sandboxed iframes.
func InlineMutationReviewBundle() (css string, js string, err error) {
	inlineBundleOnce.Do(func() {
		inlineBundleCSS, inlineBundleJS, inlineBundleErr = buildInlineMutationReviewBundle()
	})
	return inlineBundleCSS, inlineBundleJS, inlineBundleErr
}

func buildInlineMutationReviewBundle() (string, string, error) {
	read := func(name string) (string, error) {
		raw, err := fs.ReadFile(staticFS, "static/"+name)
		if err != nil {
			return "", fmt.Errorf("read %s: %w", name, err)
		}
		return string(raw), nil
	}

	appCSS, err := read("app.css")
	if err != nil {
		return "", "", err
	}
	if idx := strings.Index(appCSS, appCSSShellBoundary); idx > 0 {
		appCSS = appCSS[:idx]
	}
	mutationsCSS, err := read("mutations.css")
	if err != nil {
		return "", "", err
	}
	css := closeStylePattern.ReplaceAllString(appCSS+"\n"+mutationsCSS, `<\/style`)

	formatSrc, err := read("format.js")
	if err != nil {
		return "", "", err
	}
	uiSrc, err := read("ui.js")
	if err != nil {
		return "", "", err
	}
	viewSrc, err := read("mutation_view.js")
	if err != nil {
		return "", "", err
	}
	messagesSrc, err := read("mutation_messages.js")
	if err != nil {
		return "", "", err
	}

	var js strings.Builder
	js.WriteString("(function(global){\n\"use strict\";\n")
	js.WriteString("var __mods = {};\n")
	js.WriteString("__mods[\"./format.js\"] = " + wrapModuleIIFE(formatSrc) + ";\n")
	js.WriteString("__mods[\"./ui.js\"] = " + wrapModuleIIFE(uiSrc) + ";\n")
	js.WriteString("__mods[\"./mutation_view.js\"] = " + wrapModuleIIFE(viewSrc) + ";\n")
	js.WriteString("__mods[\"./mutation_messages.js\"] = " + wrapModuleIIFE(messagesSrc) + ";\n")
	js.WriteString("global.PDWMutationReview = {\n")
	js.WriteString("  Format: __mods[\"./format.js\"],\n")
	js.WriteString("  UI: __mods[\"./ui.js\"],\n")
	js.WriteString("  V: __mods[\"./mutation_view.js\"],\n")
	js.WriteString("  Messages: __mods[\"./mutation_messages.js\"]\n")
	js.WriteString("};\n")
	js.WriteString("})(typeof window !== \"undefined\" ? window : globalThis);\n")

	safeJS := closeScriptPattern.ReplaceAllString(js.String(), `<\/script`)
	return css, safeJS, nil
}

func wrapModuleIIFE(source string) string {
	var exports []string
	seen := map[string]bool{}
	addExport := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		exports = append(exports, name)
	}

	// Re-exports: export { a, b } from "./format.js";
	var prolog strings.Builder
	body := exportReexportLine.ReplaceAllStringFunc(source, func(line string) string {
		m := exportReexportLine.FindStringSubmatch(line)
		fromIdx := strings.LastIndex(line, "from")
		spec := strings.Trim(strings.TrimSuffix(strings.TrimSpace(line[fromIdx+4:]), ";"), `"'`)
		names := strings.Split(m[1], ",")
		var destructure []string
		for _, n := range names {
			n = strings.TrimSpace(n)
			if n == "" {
				continue
			}
			destructure = append(destructure, n)
			addExport(n)
		}
		prolog.WriteString("const { " + strings.Join(destructure, ", ") + " } = __mods[" + fmt.Sprintf("%q", spec) + "];\n")
		return ""
	})

	// Star imports: import * as V from "./mutation_view.js";
	body = importStarLine.ReplaceAllStringFunc(body, func(line string) string {
		m := importStarLine.FindStringSubmatch(line)
		prolog.WriteString("const " + m[1] + " = __mods[" + fmt.Sprintf("%q", m[2]) + "];\n")
		return ""
	})

	// Named imports: import { a, b } from "./ui.js";
	body = importNamedLine.ReplaceAllStringFunc(body, func(line string) string {
		m := importNamedLine.FindStringSubmatch(line)
		prolog.WriteString("const { " + strings.TrimSpace(m[1]) + " } = __mods[" + fmt.Sprintf("%q", m[2]) + "];\n")
		return ""
	})

	// Named declaration exports: export function foo / export const BAR
	for _, m := range exportDeclPattern.FindAllStringSubmatch(body, -1) {
		addExport(m[1])
	}
	body = regexp.MustCompile(`(?m)^export\s+`).ReplaceAllString(body, "")

	var out strings.Builder
	out.WriteString("(function(){\n")
	out.WriteString(prolog.String())
	out.WriteString(body)
	out.WriteString("\nreturn { " + strings.Join(exports, ", ") + " };\n})()")
	return out.String()
}
