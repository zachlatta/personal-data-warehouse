// Package webapp serves the browser UI: a single-page app over the same
// bearer-protected JSON API the iOS app uses (/api/timeline*, /api/mutations/*,
// /api/tools/search). Nothing here renders data server-side; the Go binary
// only ships the static shell, so the two clients cannot drift apart on what
// the API returns.
package webapp

import (
	"bytes"
	"embed"
	"fmt"
	"io/fs"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"
)

//go:embed static
var staticFS embed.FS

// AssetPrefix is where the SPA's JS/CSS are served from. The shell names the
// bundles (bundle.go), whose names carry a content hash so they can be cached
// hard while the shell itself is never cached. The embedded files are served
// there under their own names too: /pipelines and the consent page link
// app.css, and the service worker and the alert icons keep fixed addresses.
const AssetPrefix = "/app/"

// Routes are the browser paths the SPA owns; every one of them, and every
// path beneath it, returns the same shell and the JS router takes over.
var Routes = []string{"/timeline", "/mutation-review", "/search", "/notifications", "/connections", "/feed", "/external-feeds"}

// SubRoutes are SPA pages reached from a top-level page's own sub-nav rather
// than a header tab: approval tokens sit under Review beside its requests,
// and an approval token request's push alert opens /approval-tokens/<id>.
var SubRoutes = []string{"/approval-tokens"}

// views is the source file app.js loads for each route, so that a page's shell
// can preload exactly the code the page runs.
var views = map[string]string{
	"/timeline": "timeline.js", "/mutation-review": "mutations.js", "/search": "search.js",
	"/notifications": "notifications.js", "/connections": "connections.js", "/feed": "feed.js",
	"/external-feeds": "external_feeds.js", "/approval-tokens": "approval_tokens.js",
}

// ReviewPath is the review UI's root, kept stable because approval URLs
// returned to agents and pushed to the phone point under it.
const ReviewPath = "/mutation-review"

type handler struct {
	assets http.Handler
	shells map[string][]byte // by route
	bundle *bundle
	static fs.FS
	card   http.Handler
}

// New builds the SPA handler: the bundles and one shell per route, all made
// once and served from memory.
func New() (http.Handler, error) {
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		return nil, err
	}
	built, err := embeddedBundle()
	if err != nil {
		return nil, err
	}
	shell, err := fs.ReadFile(sub, "index.html")
	if err != nil {
		return nil, err
	}
	card, err := newCard(built)
	if err != nil {
		return nil, err
	}
	h := &handler{shells: map[string][]byte{}, bundle: built, static: sub, card: card}
	h.assets = http.StripPrefix(AssetPrefix, http.FileServer(http.FS(sub)))
	for _, route := range slices.Concat(Routes, SubRoutes) {
		tags, err := built.tags([]string{"app.css", "mutations.css"}, "app.js", views[route])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", route, err)
		}
		h.shells[route] = []byte(strings.NewReplacer("__ASSETS__\n", tags, "__APP__", AssetPrefix+built.entry["app.js"]).Replace(string(shell)))
	}
	return h, nil
}

// Register mounts the shell on every SPA route, the assets on AssetPrefix,
// and the Android App Links file that lets the phone app open those routes.
func Register(mux *http.ServeMux, h http.Handler) {
	if app, ok := h.(*handler); ok {
		mux.Handle(CardPath, app.card)
	}
	mux.HandleFunc(AssetLinksPath, serveAssetLinks)
	mux.Handle(AssetPrefix, h)
	for _, route := range slices.Concat(Routes, SubRoutes) {
		mux.Handle(route, h)
		mux.Handle(route+"/", h)
	}
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, AssetPrefix) {
		name := strings.TrimPrefix(r.URL.Path, AssetPrefix)
		if content, ok := h.bundle.files[name]; ok {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
			http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(content))
			return
		}
		if _, err := fs.Stat(h.static, name); err != nil || path.Base(name) == "index.html" || name == "" {
			// Often a bundle from before or after a deploy. Say so to every
			// cache on the way, or its absence outlives the deploy.
			w.Header().Set("Cache-Control", "no-store")
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-cache")
		h.assets.ServeHTTP(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// The shell is tiny and iterated on; never let a browser cache a stale copy.
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(h.shells[routeOf(r.URL.Path)])
}

// routeOf is the route a path belongs to: its first segment.
func routeOf(urlPath string) string {
	first, _, _ := strings.Cut(strings.TrimPrefix(urlPath, "/"), "/")
	return "/" + first
}
