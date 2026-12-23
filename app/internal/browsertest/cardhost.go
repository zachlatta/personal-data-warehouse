package browsertest

import (
	_ "embed"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

//go:embed cardhost.html
var cardHostHTML string

// CardHost is a chat app showing an MCP Apps card: a page at / holding view in
// the frame a real host uses, sandboxed with no origin of its own and allowed
// to frame only frameOrigin. It hands the view result as its tool's result, and
// status to every tool the view calls.
func CardHost(view, frameOrigin, result, status string) http.Handler {
	data, _ := json.Marshal(map[string]string{"result": result, "status": status})
	mux := http.NewServeMux()
	page := func(path, body string, headers map[string]string) {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			for name, value := range headers {
				w.Header().Set(name, value)
			}
			_, _ = io.WriteString(w, body)
		})
	}
	page("/{$}", strings.Replace(cardHostHTML, "__DATA__", string(data), 1), nil)
	page("/view", view, map[string]string{
		"Content-Security-Policy": "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; frame-src blob: " + frameOrigin + "; base-uri 'none'; form-action 'none'; sandbox allow-scripts allow-forms",
	})
	return mux
}
