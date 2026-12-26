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
// (format.js, ui.js, mutation_view.js, mutation_messages.js,
// mutation_editor.js, mutation_cards.js, review_form.js,
// plus design tokens, mutations.css and review_form.css) packaged for the inline review iframe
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
	css, js, err := buildInlineBundle("PDWMutationReview", []inlineModule{
		{"./format.js", "Format"},
		{"./ui.js", "UI"},
		{"./mutation_view.js", "V"},
		{"./mutation_messages.js", "Messages"},
		{"./mutation_editor.js", "Editor"},
		{"./mutation_cards.js", "Cards"},
		{"./review_form.js", "Form"},
	})
	if err != nil {
		return "", "", err
	}
	card, err := fs.ReadFile(staticFS, "static/review_form.css")
	if err != nil {
		return "", "", fmt.Errorf("read review_form.css: %w", err)
	}
	return css + "\n" + closeStylePattern.ReplaceAllString(string(card), `<\/style`), js, nil
}

var (
	inlineApprovalTokenOnce sync.Once
	inlineApprovalTokenCSS  string
	inlineApprovalTokenJS   string
	inlineApprovalTokenErr  error
)

// InlineApprovalTokenBundle returns the shared CSS and JS for the approval
// token inline frame (/inline-review/approval-tokens/<id>): format.js,
// ui.js, approval_token_view.js and approval_token_form.js, the same
// modules the SPA's /approval-tokens view runs, exposed as
// window.PDWApprovalToken {Format, UI, T, Form}. One source of truth for
// which operations start unchecked and what body an approval sends.
func InlineApprovalTokenBundle() (css string, js string, err error) {
	inlineApprovalTokenOnce.Do(func() {
		inlineApprovalTokenCSS, inlineApprovalTokenJS, inlineApprovalTokenErr = buildInlineBundle("PDWApprovalToken", []inlineModule{
			{"./format.js", "Format"},
			{"./ui.js", "UI"},
			{"./approval_token_view.js", "T"},
			{"./approval_token_form.js", "Form"},
		})
	})
	return inlineApprovalTokenCSS, inlineApprovalTokenJS, inlineApprovalTokenErr
}

// inlineModule is one SPA module in an inline bundle, in dependency order,
// and the name the bundle's global exposes it under.
type inlineModule struct {
	path string
	name string
}

func buildInlineBundle(global string, modules []inlineModule) (string, string, error) {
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

	var js strings.Builder
	js.WriteString("(function(global){\n\"use strict\";\n")
	js.WriteString("var __mods = {};\n")
	for _, m := range modules {
		src, err := read(strings.TrimPrefix(m.path, "./"))
		if err != nil {
			return "", "", err
		}
		js.WriteString("__mods[" + fmt.Sprintf("%q", m.path) + "] = " + wrapModuleIIFE(src) + ";\n")
	}
	js.WriteString("global." + global + " = {\n")
	for i, m := range modules {
		sep := ","
		if i == len(modules)-1 {
			sep = ""
		}
		js.WriteString("  " + m.name + ": __mods[" + fmt.Sprintf("%q", m.path) + "]" + sep + "\n")
	}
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
