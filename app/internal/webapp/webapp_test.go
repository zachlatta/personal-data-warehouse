package webapp

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"io/fs"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	h, err := New()
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	Register(mux, h)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, url string) (*http.Response, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, string(body)
}

// Every SPA route, and every deep link beneath it, returns the same shell:
// the browser router decides what to show, and a review URL pushed to the
// phone or returned to an agent must open directly.
func TestEveryRouteServesTheShellWithoutAuth(t *testing.T) {
	t.Parallel()
	srv := newServer(t)
	for _, route := range []string{"/connections", "/timeline", "/timeline/gmail_email/abc", "/mutation-review", "/mutation-review/requests/req-1", "/search", "/feed"} {
		resp, body := get(t, srv.URL+route)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: got %d, want 200", route, resp.StatusCode)
		}
		if !strings.Contains(resp.Header.Get("Content-Type"), "text/html") {
			t.Fatalf("%s: content type %q", route, resp.Header.Get("Content-Type"))
		}
		if resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s: the shell must not be cached, got %q", route, resp.Header.Get("Cache-Control"))
		}
		if !strings.Contains(body, `<div id="app"`) || regexp.MustCompile(`__[A-Z]+__`).MatchString(body) {
			t.Fatalf("%s: shell not rendered: %q", route, body[:min(len(body), 200)])
		}
	}
}

var shellAsset = regexp.MustCompile(`(?:src|href)="(/app/[^"]+)"`)

// shellAssets is what a page's shell asks for: every address once, in order.
func shellAssets(t *testing.T, shell string) []string {
	t.Helper()
	var found []string
	for _, m := range shellAsset.FindAllStringSubmatch(shell, -1) {
		if !slices.Contains(found, m[1]) {
			found = append(found, m[1])
		}
	}
	return found
}

// Every script a page runs is named in its shell, exists, is cached until its
// content changes and is asked for under that one address: a module that
// imports another by a name the shell did not use downloads it twice, uncached.
func TestShellNamesEveryScriptThePageRunsOnce(t *testing.T) {
	t.Parallel()
	srv := newServer(t)
	imported := regexp.MustCompile(`(?:import|from)\s*"(\./[^"]+)"`)
	for _, route := range slices.Concat(Routes, SubRoutes) {
		_, shell := get(t, srv.URL+route)
		assets := shellAssets(t, shell)
		if len(assets) < 4 {
			t.Fatalf("%s names %d assets; expected two stylesheets and its scripts", route, len(assets))
		}
		for _, asset := range assets {
			resp, body := get(t, srv.URL+asset)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s: %s: got %d", route, asset, resp.StatusCode)
			}
			if got := resp.Header.Get("Cache-Control"); got != "public, max-age=31536000, immutable" {
				t.Fatalf("%s: %s must be cached hard, got %q", route, asset, got)
			}
			if !strings.HasSuffix(asset, ".js") {
				continue
			}
			for _, m := range imported.FindAllStringSubmatch(body, -1) {
				if address := path.Join(path.Dir(asset), m[1]); !slices.Contains(assets, address) {
					t.Errorf("%s: %s imports %s, which the shell does not preload", route, asset, address)
				}
			}
		}
	}
}

// A page does not wait for another page's code.
func TestAPagePreloadsOnlyItsOwnView(t *testing.T) {
	t.Parallel()
	srv := newServer(t)
	for route, others := range map[string][]string{
		"/mutation-review/requests/req-1": {"mutation_editor-", "feed-", "timeline-", "approval_tokens-", "search-", "connections-"},
		"/timeline":                       {"mutations-", "feed-", "approval_tokens-"},
	} {
		_, shell := get(t, srv.URL+route)
		for _, asset := range shellAssets(t, shell) {
			for _, other := range others {
				if strings.HasPrefix(path.Base(asset), other) && strings.HasSuffix(asset, ".js") {
					t.Errorf("%s waits for %s", route, asset)
				}
			}
		}
	}
}

// A mutation request opened from an alert on a poor connection (50 KB/s, 400 ms
// a round trip) shows within three seconds only while everything before it
// stays this small. Measured gzipped; Cloudflare's compression is a little worse.
func TestAMutationRequestOpensWithinItsByteBudget(t *testing.T) {
	t.Parallel()
	const budget = 60 << 10
	srv := newServer(t)
	page := srv.URL + "/mutation-review/requests/req-1"
	_, shell := get(t, page)
	total := 0
	for _, address := range append([]string{page}, prefixed(srv.URL, shellAssets(t, shell))...) {
		_, body := get(t, address)
		var packed bytes.Buffer
		zw := gzip.NewWriter(&packed)
		_, _ = io.WriteString(zw, body)
		_ = zw.Close()
		t.Logf("%7d %s", packed.Len(), strings.TrimPrefix(address, srv.URL))
		total += packed.Len()
	}
	t.Logf("%7d in all, of %d", total, budget)
	if total > budget {
		t.Fatalf("a mutation request needs %d bytes before it can show, over its budget of %d", total, budget)
	}
}

func prefixed(prefix string, items []string) []string {
	out := make([]string, len(items))
	for i, item := range items {
		out[i] = prefix + item
	}
	return out
}

// The embedded files keep fixed addresses that other pages, the service worker
// and alerts link, so those must revalidate. A bundle a deploy replaced is gone,
// and no cache on the way may remember that.
func TestUnhashedAndMissingAssetsAreNotPinned(t *testing.T) {
	t.Parallel()
	srv := newServer(t)
	for _, name := range []string{"app.css", "notification-sw.js"} {
		resp, _ := get(t, srv.URL+AssetPrefix+name)
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Cache-Control") != "no-cache" {
			t.Errorf("%s: %d %q", name, resp.StatusCode, resp.Header.Get("Cache-Control"))
		}
	}
	for _, name := range []string{"mutations-GONE1234.js", "index.html", ""} {
		resp, _ := get(t, srv.URL+AssetPrefix+name)
		if resp.StatusCode != http.StatusNotFound || resp.Header.Get("Cache-Control") != "no-store" {
			t.Errorf("%q: %d %q, want an uncached 404", name, resp.StatusCode, resp.Header.Get("Cache-Control"))
		}
	}
}

// Every ES module the shell loads must import only modules that exist: a
// typo in an import path is a blank page in production, not a build error.
func TestModuleImportsResolve(t *testing.T) {
	t.Parallel()
	loaded := regexp.MustCompile(`\bimport\("([^"]+)"\)`)
	sub, _ := fs.Sub(staticFS, "static")
	err := fs.WalkDir(sub, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(name, ".js") {
			return err
		}
		data, _ := fs.ReadFile(sub, name)
		for _, m := range loaded.FindAllStringSubmatch(string(data), -1) {
			if _, err := fs.Stat(sub, filepath.ToSlash(filepath.Join(filepath.Dir(name), m[1]))); err != nil || !strings.HasPrefix(m[1], "./") {
				t.Fatalf("%s loads %q, which is not an embedded module", name, m[1])
			}
		}
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "import ") && !strings.HasPrefix(line, "export ") {
				continue
			}
			from := strings.LastIndex(line, " from ")
			if from < 0 {
				continue
			}
			spec := strings.Trim(strings.TrimSuffix(strings.TrimSpace(line[from+6:]), ";"), `"'`)
			if !strings.HasPrefix(spec, "./") {
				t.Fatalf("%s imports %q: only relative embedded modules are allowed (no CDN)", name, spec)
			}
			if _, err := fs.Stat(sub, filepath.ToSlash(filepath.Join(filepath.Dir(name), spec))); err != nil {
				t.Fatalf("%s imports %q which does not exist", name, spec)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The shell must not load anything from another origin: it has to work
// against a local build with the tightest CSP, and a CDN outage must not take
// the review UI with it.
func TestShellLoadsNoExternalAssets(t *testing.T) {
	t.Parallel()
	srv := newServer(t)
	_, shell := get(t, srv.URL+"/timeline")
	for _, needle := range []string{"https://", "http://", "//cdn", "esm.sh"} {
		if strings.Contains(shell, needle) {
			t.Fatalf("shell references an external origin: %q", needle)
		}
	}
}

// Mutation decisions are routinely opened from push notifications. Keep the
// phone layout intentional instead of relying on a squeezed desktop table and
// 25px controls that happen to fit inside the viewport.
func TestMutationReviewCSSIncludesPhoneLayoutAndTouchTargets(t *testing.T) {
	t.Parallel()
	css, err := fs.ReadFile(staticFS, "static/mutations.css")
	if err != nil {
		t.Fatal(err)
	}
	text := string(css)
	for _, contract := range []string{
		"@media (max-width: 640px)",
		"table.rtable th:nth-child(3)",
		".actions input.reason",
		".decision-dock",
		".review-metrics",
		".slack-review-row",
		".mutation-filter",
		// A thousand-mutation request is read a page at a time; the pager
		// is how a phone gets to the next page.
		".mutation-pager",
		// Answering a Slack message is often what settles a mark-read
		// review, so its link is a real touch target, not a 13px glyph.
		".slack-open",
		"min-height: 44px",
		"env(safe-area-inset-bottom)",
	} {
		if !strings.Contains(text, contract) {
			t.Fatalf("mutation review CSS has no phone contract %q", contract)
		}
	}
}

// Mobile deliberately opens with the attention tiers selected. The browser
// does not: broad discovery remains all-tier until the reader chooses chips,
// matching CLI and MCP. Keep that cross-surface difference explicit.
func TestSearchWebDefaultsToAllTiers(t *testing.T) {
	t.Parallel()
	source, err := fs.ReadFile(staticFS, "static/search.js")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	for _, contract := range []string{
		"const state = { priorities: {}, dead: false }",
		"if (tiers.length) input.priorities = tiers",
	} {
		if !strings.Contains(text, contract) {
			t.Fatalf("browser search no longer has its intentional all-tier default: missing %q", contract)
		}
	}
}

// The JS logic that used to be Go (contact summaries, calendar recurrence,
// time formatting) has its own node tests. They run here when node is
// available so `go test ./...` is still the one verification command.
func TestJavaScriptUnitTests(t *testing.T) {
	t.Parallel()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed; JS unit tests skipped")
	}
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	tests, _ := filepath.Glob(filepath.Join(dir, "static", "tests", "*.test.mjs"))
	if len(tests) == 0 {
		t.Fatal("no JS unit tests found under static/tests")
	}
	staticDir := filepath.Join(dir, "static")
	t.Run("unit tests", func(t *testing.T) {
		t.Parallel()
		cmd := exec.Command(node, append([]string{"--test"}, tests...)...)
		cmd.Dir = staticDir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("node --test failed: %v\n%s", err, out)
		}
	})
	// Syntax-check every script without executing browser/service-worker globals.
	entries, _ := filepath.Glob(filepath.Join(staticDir, "*.js"))
	for _, entry := range entries {
		t.Run("check/"+filepath.Base(entry), func(t *testing.T) {
			t.Parallel()
			check := exec.Command(node, "--check", entry)
			check.Dir = staticDir
			if out, err := check.CombinedOutput(); err != nil {
				t.Fatalf("%s does not parse: %v\n%s", filepath.Base(entry), err, out)
			}
		})
	}
}

// Android opens PDW links in the phone app only if this file, fetched without
// auth, names the app's package and a signing key in the documented shape.
func TestAssetLinksNameTheAndroidApp(t *testing.T) {
	t.Parallel()
	srv := newServer(t)
	resp, body := get(t, srv.URL+AssetLinksPath)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	if resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("content type %q", resp.Header.Get("Content-Type"))
	}
	var links []struct {
		Relation []string `json:"relation"`
		Target   struct {
			Namespace    string   `json:"namespace"`
			PackageName  string   `json:"package_name"`
			Fingerprints []string `json:"sha256_cert_fingerprints"`
		} `json:"target"`
	}
	if err := json.Unmarshal([]byte(body), &links); err != nil {
		t.Fatal(err)
	}
	if len(links) != 1 || links[0].Relation[0] != "delegate_permission/common.handle_all_urls" ||
		links[0].Target.Namespace != "android_app" || links[0].Target.PackageName != "com.zachlatta.pdw" ||
		len(links[0].Target.Fingerprints) == 0 {
		t.Fatalf("unexpected asset links: %s", body)
	}
	for _, fp := range links[0].Target.Fingerprints {
		if len(fp) != 95 || strings.ToUpper(fp) != fp {
			t.Fatalf("fingerprint %q is not upper-case colon-separated SHA-256", fp)
		}
	}
}

// The design lives in one set of tokens at the top of app.css: every page,
// including the server-rendered /pipelines and /oauth/authorize, links that
// file, so a colour or a radius is changed in one place. Nothing else may
// declare its own palette, and every token a stylesheet or script reads must
// be one app.css defines (or one a script sets on an element itself).
func TestDesignTokensAreDefinedOnceInAppCSS(t *testing.T) {
	t.Parallel()
	appCSS, err := fs.ReadFile(staticFS, "static/app.css")
	if err != nil {
		t.Fatal(err)
	}
	app := string(appCSS)
	for _, contract := range []string{":root {", "@media (prefers-color-scheme: dark)", "--font:", "--mono:", "--accent:", "--ok:", "--warn:", "--danger:"} {
		if !strings.Contains(app, contract) {
			t.Fatalf("app.css is missing the design token contract %q", contract)
		}
	}
	defined := map[string]bool{}
	for _, m := range regexp.MustCompile(`(--[a-z0-9-]+)\s*:`).FindAllStringSubmatch(app, -1) {
		defined[m[1]] = true
	}
	sub, _ := fs.Sub(staticFS, "static")
	files := map[string]string{}
	err = fs.WalkDir(sub, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || strings.HasPrefix(name, "tests/") {
			return err
		}
		if strings.HasSuffix(name, ".css") || strings.HasSuffix(name, ".js") {
			data, _ := fs.ReadFile(sub, name)
			files[name] = string(data)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// A script may set a token on an element (a row's source colour); CSS reads it.
	for _, text := range files {
		for _, m := range regexp.MustCompile(`setProperty\("(--[a-z0-9-]+)"`).FindAllStringSubmatch(text, -1) {
			defined[m[1]] = true
		}
	}
	for name, text := range files {
		if name != "app.css" && strings.Contains(text, ":root") {
			t.Errorf("%s declares its own :root palette; tokens belong in app.css", name)
		}
		for _, legacy := range []string{"--amber", "--bg2", "--surface2", "#0e1116", "#e8b45a", "#10131a"} {
			if strings.Contains(text, legacy) {
				t.Errorf("%s still uses the retired dark/amber palette (%s)", name, legacy)
			}
		}
		for _, m := range regexp.MustCompile(`var\((--[a-z0-9-]+)`).FindAllStringSubmatch(text, -1) {
			if !defined[m[1]] {
				t.Errorf("%s reads %s, which app.css does not define", name, m[1])
			}
		}
	}
}

// Every page carries the same header: the brand and one tab per top-level page.
func TestShellHeaderLinksEveryPage(t *testing.T) {
	t.Parallel()
	srv := newServer(t)
	_, shell := get(t, srv.URL+"/timeline")
	for _, route := range append(append([]string{}, Routes...), "/pipelines") {
		if !strings.Contains(shell, `href="`+route+`"`) {
			t.Fatalf("the header has no tab for %s", route)
		}
	}
	if !strings.Contains(shell, `class="brand-mark"`) {
		t.Fatal("the header has no brand mark")
	}
}

// themeTokens reads the hex tokens of the light :root and of the dark override.
func themeTokens(t *testing.T) (light, dark map[string]string) {
	t.Helper()
	data, err := fs.ReadFile(staticFS, "static/app.css")
	if err != nil {
		t.Fatal(err)
	}
	css := string(data)
	split := strings.Index(css, "@media (prefers-color-scheme: dark)")
	if split < 0 {
		t.Fatal("app.css has no dark theme")
	}
	end := strings.Index(css[split:], "\n}\n")
	read := func(block string) map[string]string {
		out := map[string]string{}
		for _, m := range regexp.MustCompile(`(--[a-z0-9-]+):\s*(#[0-9a-fA-F]{6})\b`).FindAllStringSubmatch(block, -1) {
			out[m[1]] = m[2]
		}
		return out
	}
	light = read(css[:split])
	dark = map[string]string{}
	for k, v := range light {
		dark[k] = v
	}
	for k, v := range read(css[split : split+end]) {
		dark[k] = v
	}
	return light, dark
}

func contrast(a, b string) float64 {
	lum := func(hex string) float64 {
		var rgb [3]float64
		for i := range rgb {
			v, _ := strconv.ParseUint(hex[1+2*i:3+2*i], 16, 8)
			c := float64(v) / 255
			if c <= 0.03928 {
				rgb[i] = c / 12.92
			} else {
				rgb[i] = math.Pow((c+0.055)/1.055, 2.4)
			}
		}
		return 0.2126*rgb[0] + 0.7152*rgb[1] + 0.0722*rgb[2]
	}
	la, lb := lum(a), lum(b)
	if la < lb {
		la, lb = lb, la
	}
	return (la + 0.05) / (lb + 0.05)
}

// Every text colour the design uses meets WCAG AA (4.5:1) on every surface it
// sits on, in both themes. Muted text and status pills are where a calm palette
// drifts below it, so they are listed explicitly.
func TestDesignTokensMeetWCAGAAContrast(t *testing.T) {
	t.Parallel()
	light, dark := themeTokens(t)
	pairs := [][2]string{
		{"--text", "--bg"}, {"--text", "--surface"}, {"--text-2", "--bg"}, {"--text-2", "--surface-3"},
		{"--text-3", "--bg"}, {"--text-3", "--surface"}, {"--text-3", "--surface-2"}, {"--text-3", "--surface-3"},
		{"--accent", "--surface"}, {"--accent-text", "--accent-soft"}, {"--on-accent", "--accent"}, {"--on-ok", "--ok"},
		{"--ok", "--surface"}, {"--ok", "--ok-soft"}, {"--warn", "--surface"}, {"--warn", "--warn-soft"},
		{"--orange", "--orange-soft"}, {"--danger", "--surface"}, {"--danger", "--danger-soft"},
		{"--violet", "--violet-soft"}, {"--info", "--surface"}, {"--info", "--info-soft"},
	}
	for name, theme := range map[string]map[string]string{"light": light, "dark": dark} {
		for _, pair := range pairs {
			fg, bg := theme[pair[0]], theme[pair[1]]
			if fg == "" || bg == "" {
				t.Fatalf("%s theme is missing %s or %s", name, pair[0], pair[1])
			}
			if got := contrast(fg, bg); got < 4.5 {
				t.Errorf("%s: %s (%s) on %s (%s) is %.2f:1, below WCAG AA 4.5:1", name, pair[0], fg, pair[1], bg, got)
			}
		}
	}
	app, _ := fs.ReadFile(staticFS, "static/app.css")
	if regexp.MustCompile(`\.row[^{]*\{[^}]*opacity`).Match(app) {
		t.Error("timeline rows fade by opacity, which takes muted text below AA; weight them by colour instead")
	}
}

// Colour literals live in app.css. The only others are named here with their
// reason: the per-source identity dots, and the frame that shows a sender's own
// HTML email on white the way a mail client does.
func TestNoColourLiteralsOutsideAppCSS(t *testing.T) {
	t.Parallel()
	allowed := map[string]bool{"format.js": true, "mutation_view.js": true}
	sub, _ := fs.Sub(staticFS, "static")
	literal := regexp.MustCompile(`#[0-9a-fA-F]{3,8}\b|rgba?\(\s*\d`)
	_ = fs.WalkDir(sub, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || strings.HasPrefix(name, "tests/") || name == "app.css" || allowed[name] {
			return err
		}
		if !strings.HasSuffix(name, ".css") && !strings.HasSuffix(name, ".js") {
			return nil
		}
		data, _ := fs.ReadFile(sub, name)
		if found := literal.FindString(string(data)); found != "" {
			t.Errorf("%s carries the colour %q; colours are tokens in app.css", name, found)
		}
		return nil
	})
}

// The consent page is opened on phones by connector flows. Its one column must
// be allowed to shrink: an auto grid track sized to the 440px card pushed a
// 390px page 66px sideways.
func TestConsentPageFitsAPhone(t *testing.T) {
	t.Parallel()
	data, _ := fs.ReadFile(staticFS, "static/app.css")
	css := string(data)
	rule := func(selector string) string {
		i := strings.Index(css, selector+" {")
		if i < 0 {
			t.Fatalf("app.css has no %s rule", selector)
		}
		return css[i : i+strings.Index(css[i:], "}")]
	}
	if page := rule("body.auth-page"); !strings.Contains(page, "grid-template-columns: minmax(0, 1fr)") {
		t.Fatalf("body.auth-page must use a shrinkable column, got %q", page)
	}
	if card := rule(".auth-card"); !strings.Contains(card, "width: min(440px, 100%)") {
		t.Fatalf(".auth-card must never be wider than the page, got %q", card)
	}
}

// What a phone showed before the redesign, it still shows: the pipelines
// actions, each pipeline's first measured column (its last data), and a
// timeline row's context. Hidden on a phone, they are simply gone.
func TestPhoneLayoutKeepsWhatPhonesShowed(t *testing.T) {
	t.Parallel()
	data, _ := fs.ReadFile(staticFS, "static/app.css")
	css := string(data)
	var phone strings.Builder
	for rest := css; ; {
		i := strings.Index(rest, "@media (max-width: 640px)")
		if i < 0 {
			break
		}
		block := rest[i:]
		depth, end := 0, 0
		for j, r := range block {
			if r == '{' {
				depth++
			} else if r == '}' {
				depth--
				if depth == 0 {
					end = j
					break
				}
			}
		}
		phone.WriteString(block[:end])
		rest = block[end:]
	}
	for _, hidden := range []string{".page-actions", ".row .right .ctx", ".pl .col {", ".pl .col{"} {
		for _, line := range strings.Split(phone.String(), "\n") {
			if strings.Contains(line, hidden) && strings.Contains(line, "display: none") {
				t.Errorf("phones hide %s: %s", hidden, strings.TrimSpace(line))
			}
		}
	}
}

func TestInlineMutationReviewBundleExecutesInNode(t *testing.T) {
	t.Parallel()
	css, js, err := InlineMutationReviewBundle()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(css, "--accent:") || !strings.Contains(css, ".mut.compact") {
		t.Fatalf("inline CSS missing tokens or compact rules")
	}
	if strings.Contains(strings.ToLower(css), "</style") {
		t.Fatalf("inline CSS contains unescaped </style")
	}
	if strings.Contains(strings.ToLower(js), "</script") {
		t.Fatalf("inline JS contains unescaped </script")
	}
	// The frame may fetch no script, so all it runs is in the bundle.
	if strings.Contains(js, "import(") || !strings.Contains(js, "function renderEditor(") {
		t.Fatalf("inline JS fetches a module, or has no edit form")
	}
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	check := js + `
const m = globalThis.PDWMutationReview;
if (!m || !m.V || !m.UI || !m.Messages) throw new Error("missing namespace");
for (const fn of ["renderGmailEmail", "renderSlackSendMessage", "renderTextMessage", "renderGmailThread"]) {
  if (typeof m.Messages[fn] !== "function") throw new Error("missing Messages." + fn);
}
`
	cmd := exec.Command(node)
	cmd.Stdin = strings.NewReader(check)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bundle failed in node: %v\n%s", err, out)
	}
}

// Approval tokens live under Review: the shell serves /approval-tokens and
// a token's page (the route a token request's push alert opens), preloads the
// view's modules, and routes it with the Review tab highlighted.
func TestApprovalTokenPagesServeTheShellUnderReview(t *testing.T) {
	t.Parallel()
	srv := newServer(t)
	for _, path := range []string{"/approval-tokens", "/approval-tokens/", "/approval-tokens/abcdefgh23456712"} {
		resp, body := get(t, srv.URL+path)
		if resp.StatusCode != http.StatusOK || !strings.Contains(body, `id="nav"`) {
			t.Fatalf("GET %s = %d, not the SPA shell", path, resp.StatusCode)
		}
		if !strings.Contains(body, `rel="modulepreload" href="/app/approval_tokens-`) {
			t.Fatal("the shell does not preload the approval token pages")
		}
	}
	_, shell := get(t, srv.URL+"/timeline")
	if strings.Contains(shell, `href="/approval-tokens"`) {
		t.Fatal("approval tokens is a Review sub-page, not a header tab")
	}
	_, app := get(t, srv.URL+"/app/app.js")
	if !regexp.MustCompile(`approval-tokens[^\n]*import\("\./approval_tokens\.js"\), nav: "mutation-review"`).MatchString(app) {
		t.Fatal("app.js does not route /approval-tokens to its view under the Review tab")
	}
}

// The approval token inline frame runs the SPA's own modules: the bundle
// carries the form and the rules it shares with /approval-tokens.
func TestInlineApprovalTokenBundleCarriesTheSharedModules(t *testing.T) {
	t.Parallel()
	css, js, err := InlineApprovalTokenBundle()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"global.PDWApprovalToken", "approvalFormModel", "renderApprovalForm", "HIGH_RISK_LABEL"} {
		if !strings.Contains(js, want) {
			t.Fatalf("bundle lacks %s", want)
		}
	}
	if regexp.MustCompile(`(?m)^\s*(import|export)\s`).MatchString(js) {
		t.Fatal("bundle still has ES module syntax")
	}
	if !strings.Contains(css, ".atf-risk-badge") {
		t.Fatal("bundle CSS lacks the approval form styles")
	}
}
