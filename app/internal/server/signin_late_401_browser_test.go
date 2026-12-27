package server

import (
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
)

const (
	wrongSignIn    = "test-wrong-token"
	signInOpen     = "document.getElementById('gate').classList.contains('open')"
	signInRejected = signInOpen + " && getComputedStyle(document.getElementById('gatebad')).display === 'block'"
	runSearch      = "document.getElementById('sq').value = 'example'; document.getElementById('sform').requestSubmit()"
)

func submitSignIn(page *browsertest.Page, token string) {
	// Eval reports the expression on exception. Keep the credential out of it.
	page.WaitFor("the sign-in input", "(document.getElementById('gatetoken').value = "+js(token)+", true)")
	page.Eval("document.getElementById('gateform').requestSubmit()")
}

// A response reaching the browser doesn't mean the gate has handled it yet.
// Observe the real body read and wait for the frame after both request() and
// the submit handler have run their promise continuations.
func observeSignInRefusals(page *browsertest.Page) {
	page.Eval(`(() => {
		window.refusals = [];
		window.unauthorized = 0;
		document.addEventListener("pdw:unauthorized", () => window.unauthorized++);
		const read = Response.prototype.text;
		Response.prototype.text = async function () {
			const body = await read.call(this);
			if (this.status === 401 || this.status === 403) {
				requestAnimationFrame(() => window.refusals.push(this.status));
			}
			return body;
		};
	})()`)
}

func TestSignInIgnoresLateRefusalsInABrowser(t *testing.T) {
	t.Parallel()
	mux, _, _ := newPageTestMux(newBrowserStore())
	app := browserAPI(mux)
	var search, badge, probe atomic.Bool
	release := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		app.ServeHTTP(w, r)
		// The browser harness delivers the recorded response on return.
		switch {
		case r.URL.Path == "/api/tools/search" && auth == "Bearer web:":
			search.Store(true)
		case r.URL.Path == "/api/mutations/requests" && auth == "Bearer web:"+wrongSignIn:
			badge.Store(true)
		case r.URL.Path == "/api/timeline" && auth == "Bearer web:"+wrongSignIn:
			probe.Store(true)
		default:
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	page := browsertest.Open(t, map[string]http.Handler{pageTestHosts[0]: handler})
	page.Goto(pageTestOrigin + "/search?q=example")
	page.WaitFor("the sign-in form", signInOpen)
	page.Until("the unsigned search", search.Load)
	observeSignInRefusals(page)
	submitSignIn(page, wrongSignIn)
	page.Until("the first sign-in check", probe.Load)
	page.Eval("document.dispatchEvent(new Event('pdw:mutations-changed'))")
	page.Until("the badge refresh during sign-in", badge.Load)

	submitSignIn(page, muxAPITestSecret)
	signedIn := "!" + signInOpen + " && " + hasText("Example hit")
	page.WaitFor("the successful second sign-in", signedIn)
	close(release)
	page.WaitFor("all three late responses", "window.refusals.length === 3")
	if page.Eval("window.refusals.every(status => status === 401)") != true {
		t.Fatal("expected three unauthorized responses")
	}
	if page.Eval("window.unauthorized === 0 && "+signedIn) != true {
		t.Fatal("a late refusal locked the signed-in page")
	}
	page.Eval(runSearch)
	page.WaitFor("another authenticated search", signedIn)
	page.NoProblems("late sign-in refusals")
}

func TestSignInShowsCurrentRefusalsInABrowser(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			mux, _, _ := newPageTestMux(newBrowserStore())
			app := browserAPI(mux)
			var expired atomic.Bool
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// The mux already refuses unsigned and wrong credentials with
				// 401. Simulate a scope refusal or losing access after sign-in.
				auth := r.Header.Get("Authorization")
				unsigned := r.URL.Path == "/api/tools/search" && auth == "Bearer web:"
				wrong := r.URL.Path == "/api/timeline" && auth == "Bearer web:"+wrongSignIn
				revoked := r.URL.Path == "/api/tools/search" && auth == "Bearer web:"+muxAPITestSecret && expired.Load()
				if revoked || (status == http.StatusForbidden && (unsigned || wrong)) {
					http.Error(w, http.StatusText(status), status)
					return
				}
				app.ServeHTTP(w, r)
			})
			page := browsertest.Open(t, map[string]http.Handler{pageTestHosts[0]: handler})
			page.Goto(pageTestOrigin + "/search")
			page.WaitFor("the sign-in form", signInOpen+" && !!document.getElementById('sq')")
			observeSignInRefusals(page)
			page.Eval(runSearch)
			page.WaitFor("the unsigned search", "window.refusals[0] === "+strconv.Itoa(status))
			if page.Eval("window.unauthorized === 1 && "+signInOpen) != true || page.Eval(signInRejected) == true {
				t.Fatal("expected the sign-in prompt without a rejected credential")
			}
			submitSignIn(page, wrongSignIn)
			page.WaitFor("the refused sign-in", "window.refusals[1] === "+strconv.Itoa(status))
			if page.Eval(signInRejected) != true {
				t.Fatal("the gate did not show the refused sign-in")
			}
			submitSignIn(page, muxAPITestSecret)
			page.WaitFor("the successful sign-in", "!"+signInOpen+" && "+hasText("Example hit"))
			expired.Store(true)
			page.Eval(runSearch)
			page.WaitFor("the expired sign-in", "window.refusals[2] === "+strconv.Itoa(status))
			if page.Eval(signInRejected) != true {
				t.Fatal("the gate did not show the loss of access")
			}
			page.NoProblems("current sign-in refusals")
		})
	}
}
