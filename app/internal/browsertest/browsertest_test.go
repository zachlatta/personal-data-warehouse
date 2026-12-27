package browsertest

import (
	"io"
	"net/http"
	"os"
	"testing"
	"time"
)

func html(markup string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, "<!doctype html>"+markup)
	})
}

// A question to a frame that the page then takes away is never answered, however
// deep the frame, and must not use up the wait it was asked in.
func TestAFrameTakenAwayAnswersAtOnceInABrowser(t *testing.T) {
	page := Open(t, map[string]http.Handler{
		"outer.example.com":  html(`<iframe src="https://middle.example.org/"></iframe>`),
		"middle.example.org": html(`<iframe src="https://inner.example.net/"></iframe>`),
		"inner.example.net":  html(`<p id="inner">inner</p>`),
	})
	page.Goto("https://outer.example.com/")
	page.WaitForFrame("the inner frame", "!!document.getElementById('inner')")

	page.mu.Lock()
	frames := append([]jsContext{}, page.contexts...)
	page.mu.Unlock()
	var asked []<-chan reply
	for _, frame := range frames {
		if frame.session != page.session {
			asked = append(asked, page.send(frame.session, "Runtime.evaluate", map[string]any{
				"expression": "for (const end = Date.now() + 2000; Date.now() < end;);", "uniqueContextId": frame.id,
			}))
		}
	}
	page.Eval("document.querySelector('iframe').remove()")
	limit := time.After(waitLimit)
	for _, answer := range asked {
		select {
		case <-answer:
		case <-limit:
			t.Fatal("a frame that is gone was still waited for")
		}
	}
}

// A handler sees the browser give a request up as it would on a real
// connection: the request's context ends.
func TestARequestTheBrowserGivesUpEndsInABrowser(t *testing.T) {
	started, ended := make(chan struct{}), make(chan struct{})
	page := Open(t, map[string]http.Handler{
		"app.example.com": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/slow" {
				html("").ServeHTTP(w, r)
				return
			}
			close(started)
			<-r.Context().Done()
			close(ended)
		}),
	})
	page.Goto("https://app.example.com/")
	page.Eval("window.asked = new AbortController(); fetch('/slow', { signal: asked.signal }).catch(() => {}); 0")
	limit := time.After(waitLimit)
	for _, step := range []struct {
		what string
		done chan struct{}
	}{{"start", started}, {"end", ended}} {
		select {
		case <-step.done:
		case <-limit:
			t.Fatalf("the request did not %s", step.what)
		}
		page.Eval("asked.abort()")
	}
}

func TestMain(m *testing.M) {
	code := m.Run()
	Shutdown()
	os.Exit(code)
}
