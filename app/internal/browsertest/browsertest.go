// Package browsertest runs PDW's pages in a real headless Chromium, so a test
// sees what only a browser decides: whether a Content-Security-Policy lets a
// page work, and whether a page may be framed.
//
// It speaks the DevTools protocol over --remote-debugging-pipe, so it needs no
// port, driver or module. The test's own handlers answer every request over that
// pipe. The browser opens no connection at all: it drops one it is opening when
// the machine's network interfaces change, as they do when a container starts, and
// a page does not ask again for what it lost.
package browsertest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// RequireEnv, when set, makes a missing browser a failure instead of a skip.
// The full suite sets it (tests/test_go_suite.py); the CLI release job, which
// builds nothing a browser shows, does not.
const RequireEnv = "PDW_REQUIRE_BROWSER"

// waitLimit bounds one wait. It is long because the suite shares a busy host;
// a passing wait returns as soon as its condition holds.
const waitLimit = 30 * time.Second

// Page is one browser tab.
type Page struct {
	t         *testing.T
	out       io.Writer
	session   string
	hosts     map[string]http.Handler
	downloads string // the directory files are saved in

	mu       sync.Mutex
	nextID   int
	replies  map[int]pending
	contexts []jsContext
	problems []string
	asking   map[string]context.CancelFunc // ends each request being answered, by the browser's id for it
	saving   map[string]string             // the name of each download, by the browser's id for it
	saved    map[string]string             // the id of each whole download not yet taken, by name
	readErr  error
}

type reply struct {
	Result json.RawMessage
	Error  *struct{ Message string }
}

// pending is a command whose reply has not come, and the session it was sent to.
type pending struct {
	session string
	reply   chan reply
}

// jsContext is one frame's page script world.
type jsContext struct{ session, id string }

// Open starts a browser in which https://<host>/ is served by hosts[host]. Any
// other host answers 404.
func Open(t *testing.T, hosts map[string]http.Handler) *Page {
	t.Helper()
	return open(t, hosts, false)
}

// OpenBlockingThirdPartyCookies is Open in a browser set, as in its settings
// page, to block third-party cookies, and which does not give a framed page
// storage of its own instead (storage partitioning, which newer Chromiums have
// on). There a framed page of another site gets a SecurityError for touching
// localStorage. The setting is the full browser's: the headless shell has none.
func OpenBlockingThirdPartyCookies(t *testing.T, hosts map[string]http.Handler) *Page {
	t.Helper()
	return open(t, hosts, true)
}

func open(t *testing.T, hosts map[string]http.Handler, blockThirdPartyCookies bool) *Page {
	t.Helper()
	binary := findBrowser(blockThirdPartyCookies)
	if binary == "" {
		const missing = "no Chromium found; install one with: npx playwright install --with-deps chromium"
		if os.Getenv(RequireEnv) != "" {
			t.Fatal(missing)
		}
		t.Skip(missing)
	}
	profile, err := os.MkdirTemp("", "pdw-browsertest-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(profile) })
	if blockThirdPartyCookies {
		settings := filepath.Join(profile, "Default")
		if err := os.Mkdir(settings, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(settings, "Preferences"), []byte(`{"profile":{"cookie_controls_mode":1,"block_third_party_cookies":true}}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	childIn, in, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	out, childOut, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	args := []string{
		"--headless", "--remote-debugging-pipe", "--user-data-dir=" + profile,
		"--no-first-run", "--no-default-browser-check", "--disable-background-networking",
		// Whatever the handlers were not asked for fails instead of leaving the machine.
		"--host-resolver-rules=MAP * ~NOTFOUND",
		// The host may not let an unprivileged user start Chromium's sandbox,
		// and only the test's own pages are ever loaded.
		"--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage",
	}
	if blockThirdPartyCookies {
		args = append(args, "--disable-features=ThirdPartyStoragePartitioning")
	}
	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), binary, append(args, "about:blank")...)
	// Headless Chromium takes its proxy from the environment whatever its flags say,
	// and a proxy would resolve hostnames itself.
	cmd.Env = slices.DeleteFunc(os.Environ(), func(entry string) bool {
		name, _, _ := strings.Cut(entry, "=")
		return strings.HasSuffix(strings.ToLower(name), "_proxy")
	})
	cmd.ExtraFiles = []*os.File{childIn, childOut} // fds 3 and 4
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = childIn.Close()
	_ = childOut.Close()

	p := &Page{t: t, out: in, hosts: hosts, downloads: t.TempDir(), replies: map[int]pending{}, asking: map[string]context.CancelFunc{}, saving: map[string]string{}, saved: map[string]string{}}
	go p.read(out)
	t.Cleanup(func() {
		exited := make(chan struct{})
		go func() { _ = cmd.Wait(); close(exited) }()
		p.send("", "Browser.close", nil)
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-exited
		}
		_ = in.Close()
		_ = out.Close()
	})

	p.call("", "Fetch.enable", nil, nil)
	p.call("", "Browser.setDownloadBehavior", map[string]any{"behavior": "allowAndName", "downloadPath": p.downloads, "eventsEnabled": true}, nil)
	var target struct{ TargetID string }
	p.call("", "Target.createTarget", map[string]any{"url": "about:blank"}, &target)
	var attached struct{ SessionID string }
	p.call("", "Target.attachToTarget", map[string]any{"targetId": target.TargetID, "flatten": true}, &attached)
	p.session = attached.SessionID
	for _, step := range watchFrames {
		p.call(p.session, step.method, step.params, nil)
	}
	p.call(p.session, "Page.enable", nil, nil)
	return p
}

// watchFrames starts reporting a target's console and script worlds, and does
// the same for every frame Chromium puts in a process of its own, before that
// frame loads anything.
var watchFrames = []struct {
	method string
	params map[string]any
}{
	{"Runtime.enable", nil},
	{"Log.enable", nil},
	{"Network.enable", nil},
	{"Target.setAutoAttach", map[string]any{"autoAttach": true, "waitForDebuggerOnStart": true, "flatten": true}},
	{"Runtime.runIfWaitingForDebugger", nil},
}

func findBrowser(full bool) string {
	for _, name := range []string{"google-chrome", "chromium", "chromium-browser"} {
		if found, err := exec.LookPath(name); err == nil {
			return found
		}
	}
	home, _ := os.UserHomeDir()
	found, _ := filepath.Glob(filepath.Join(home, ".cache/ms-playwright/chromium_headless_shell-*/*/chrome-headless-shell"))
	if full || len(found) == 0 {
		found, _ = filepath.Glob(filepath.Join(home, ".cache/ms-playwright/chromium-*/*/chrome"))
	}
	if len(found) == 0 {
		return ""
	}
	return slices.Max(found)
}

// send writes one command and returns where its reply will arrive.
func (p *Page) send(session, method string, params map[string]any) <-chan reply {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.nextID++
	message := map[string]any{"id": p.nextID, "method": method}
	if params != nil {
		message["params"] = params
	}
	if session != "" {
		message["sessionId"] = session
	}
	ch := make(chan reply, 1)
	p.replies[p.nextID] = pending{session, ch}
	raw, err := json.Marshal(message)
	if err == nil {
		_, err = p.out.Write(append(raw, 0))
	}
	if err != nil {
		ch <- reply{Error: &struct{ Message string }{err.Error()}}
	}
	return ch
}

func (p *Page) try(session, method string, params map[string]any, into any) error {
	select {
	case r := <-p.send(session, method, params):
		if r.Error != nil {
			return errors.New(r.Error.Message)
		}
		if into == nil {
			return nil
		}
		return json.Unmarshal(r.Result, into)
	case <-time.After(waitLimit):
		p.mu.Lock()
		defer p.mu.Unlock()
		return fmt.Errorf("no answer from the browser (%v)", p.readErr)
	}
}

func (p *Page) call(session, method string, params map[string]any, into any) {
	p.t.Helper()
	if err := p.try(session, method, params, into); err != nil {
		p.t.Fatalf("%s: %v", method, err)
	}
}

type event struct {
	ID        int
	Method    string
	SessionID string
	Result    json.RawMessage
	Error     *struct{ Message string }
	Params    struct {
		SessionID string // Target.attachedToTarget, detachedFromTarget
		Context   struct {
			UniqueID string
			AuxData  struct{ IsDefault bool }
		}
		ExecutionContextUniqueID string
		GUID, SuggestedFilename  string // Browser.downloadWillBegin
		State                    string // Browser.downloadProgress
		RequestID                string // Fetch.requestPaused, Network.loadingFailed
		NetworkID                string // Fetch.requestPaused: its RequestID in Network events
		Request                  struct {
			URL, Method     string
			Headers         map[string]string
			PostDataEntries []struct{ Bytes []byte }
		}
		Entry            struct{ Source, Level, Text, URL string }
		ExceptionDetails struct {
			Text      string
			Exception struct{ Description string }
		}
	}
}

func (p *Page) read(from io.Reader) {
	reader := bufio.NewReader(from)
	for {
		raw, err := reader.ReadBytes(0)
		if err != nil {
			p.mu.Lock()
			p.readErr = err
			p.mu.Unlock()
			return
		}
		var ev event
		if json.Unmarshal(raw[:len(raw)-1], &ev) != nil {
			continue
		}
		if ev.Method == "Target.attachedToTarget" && ev.SessionID != "" {
			for _, step := range watchFrames {
				p.send(ev.Params.SessionID, step.method, step.params)
			}
			continue
		}
		if ev.Method == "Fetch.requestPaused" {
			ctx, cancel := context.WithCancel(p.t.Context())
			p.mu.Lock()
			p.asking[ev.Params.NetworkID] = cancel
			p.mu.Unlock()
			go func() {
				defer cancel()
				p.answer(ctx, ev)
			}()
			continue
		}
		p.note(ev)
	}
}

// answer serves one request of the browser's from the handler of its host. ctx
// ends when the browser gives the request up, as a closed connection ends it.
func (p *Page) answer(ctx context.Context, ev event) {
	asked := ev.Params.Request
	var body bytes.Buffer
	for _, part := range asked.PostDataEntries {
		body.Write(part.Bytes)
	}
	rec := httptest.NewRecorder()
	if req, err := http.NewRequestWithContext(ctx, asked.Method, asked.URL, &body); err != nil {
		http.Error(rec, err.Error(), http.StatusBadRequest)
	} else {
		for name, value := range asked.Headers {
			req.Header.Set(name, value)
		}
		handler, ok := p.hosts[req.Host]
		if !ok || req.URL.Path == "/favicon.ico" {
			handler = http.NotFoundHandler()
		}
		handler.ServeHTTP(rec, req)
	}
	headers := []map[string]string{}
	for name, values := range rec.Result().Header {
		for _, value := range values {
			headers = append(headers, map[string]string{"name": name, "value": value})
		}
	}
	p.send(ev.SessionID, "Fetch.fulfillRequest", map[string]any{
		"requestId": ev.Params.RequestID, "responseCode": rec.Code, "responseHeaders": headers,
		"body": base64.StdEncoding.EncodeToString(rec.Body.Bytes()),
	})
}

func (p *Page) note(ev event) {
	p.mu.Lock()
	defer p.mu.Unlock()
	drop := func(gone func(jsContext) bool) { p.contexts = slices.DeleteFunc(p.contexts, gone) }
	switch ev.Method {
	case "":
		if sent, ok := p.replies[ev.ID]; ok {
			delete(p.replies, ev.ID)
			sent.reply <- reply{Result: ev.Result, Error: ev.Error}
		}
	case "Runtime.executionContextCreated":
		if ev.Params.Context.AuxData.IsDefault {
			p.contexts = append(p.contexts, jsContext{ev.SessionID, ev.Params.Context.UniqueID})
		}
	case "Runtime.executionContextDestroyed":
		drop(func(c jsContext) bool { return c.id == ev.Params.ExecutionContextUniqueID })
	case "Runtime.executionContextsCleared":
		drop(func(c jsContext) bool { return c.session == ev.SessionID })
	case "Target.detachedFromTarget":
		drop(func(c jsContext) bool { return c.session == ev.Params.SessionID })
		// A frame that is gone never answers what it was asked.
		for id, sent := range p.replies {
			if sent.session == ev.Params.SessionID {
				delete(p.replies, id)
				sent.reply <- reply{Error: &struct{ Message string }{"the frame is gone"}}
			}
		}
	case "Network.loadingFailed":
		if cancel, ok := p.asking[ev.Params.RequestID]; ok {
			cancel()
		}
	case "Browser.downloadWillBegin":
		p.saving[ev.Params.GUID] = ev.Params.SuggestedFilename
	case "Browser.downloadProgress":
		// The file is there, empty, before this says it is whole.
		if ev.Params.State == "completed" {
			p.saved[p.saving[ev.Params.GUID]] = ev.Params.GUID
		}
	case "Log.entryAdded":
		// Everything the browser refuses. A failed request alone ("network") is
		// the page's business: a refused sign-in is one.
		if entry := ev.Params.Entry; entry.Level == "error" && entry.Source != "network" {
			p.problems = append(p.problems, strings.TrimSpace(entry.Source+": "+entry.Text+" "+entry.URL))
		}
	case "Runtime.exceptionThrown":
		d := ev.Params.ExceptionDetails
		p.problems = append(p.problems, "exception: "+d.Text+" "+d.Exception.Description)
	}
}

// Goto loads url and waits for its load event.
func (p *Page) Goto(url string) {
	p.t.Helper()
	var nav struct{ ErrorText string }
	p.call(p.session, "Page.navigate", map[string]any{"url": url}, &nav)
	if nav.ErrorText != "" {
		p.t.Fatalf("%s: %s", url, nav.ErrorText)
	}
	p.WaitFor("load of "+url, "document.readyState === 'complete' && location.href !== 'about:blank'")
}

// Resize makes the tab a phone-sized (or any other) screen.
func (p *Page) Resize(width, height int) {
	p.t.Helper()
	p.call(p.session, "Emulation.setDeviceMetricsOverride", map[string]any{"width": width, "height": height, "deviceScaleFactor": 1, "mobile": width < 600}, nil)
}

type evaluated struct {
	Result           struct{ Value any }
	ExceptionDetails *struct {
		Text      string
		Exception struct{ Description string }
	}
}

// Eval runs expression in the page itself and returns its JSON value; a
// promise is awaited.
func (p *Page) Eval(expression string) any {
	p.t.Helper()
	var got evaluated
	p.call(p.session, "Runtime.evaluate", map[string]any{"expression": expression, "returnByValue": true, "awaitPromise": true}, &got)
	if got.ExceptionDetails != nil {
		p.t.Fatalf("%s: %s %s", expression, got.ExceptionDetails.Text, got.ExceptionDetails.Exception.Description)
	}
	return got.Result.Value
}

// WaitFor waits until expression is true in the page.
func (p *Page) WaitFor(what, expression string) {
	p.t.Helper()
	p.wait(what, func() bool {
		var got evaluated
		err := p.try(p.session, "Runtime.evaluate", map[string]any{"expression": expression, "returnByValue": true}, &got)
		return err == nil && got.Result.Value == true
	})
}

// WaitForFrame waits until expression is true in any frame of the page, however
// deep, sandboxed or cross-origin.
func (p *Page) WaitForFrame(what, expression string) {
	p.t.Helper()
	p.wait(what, func() bool { return p.inFrames(expression, false) == true })
}

// ActInFrame is WaitForFrame for an expression that does what a person would:
// the browser counts it as their click, which a cross-origin frame needs before
// it may take the focus.
func (p *Page) ActInFrame(what, expression string) {
	p.t.Helper()
	p.wait(what, func() bool { return p.inFrames(expression, true) == true })
}

// FrameValue waits until some frame has a value for expression that is not
// null, and returns it.
func (p *Page) FrameValue(what, expression string) any {
	p.t.Helper()
	var value any
	p.wait(what, func() bool { value = p.inFrames(expression, false); return value != nil })
	return value
}

// inFrames returns the first value any frame has for expression that is neither
// null nor false.
func (p *Page) inFrames(expression string, gesture bool) any {
	p.mu.Lock()
	contexts := slices.Clone(p.contexts)
	p.mu.Unlock()
	for _, c := range contexts {
		var got evaluated
		err := p.try(c.session, "Runtime.evaluate", map[string]any{"expression": expression, "returnByValue": true, "userGesture": gesture, "uniqueContextId": c.id}, &got)
		if err == nil && got.Result.Value != nil && got.Result.Value != false {
			return got.Result.Value
		}
	}
	return nil
}

// Click presses the mouse at a point of the tab, in whatever frame is there.
func (p *Page) Click(x, y float64) {
	p.t.Helper()
	for _, kind := range []string{"mouseMoved", "mousePressed", "mouseReleased"} {
		event := map[string]any{"type": kind, "x": x, "y": y}
		if kind != "mouseMoved" {
			event["button"], event["clickCount"] = "left", 1
		}
		p.call(p.session, "Input.dispatchMouseEvent", event, nil)
	}
}

func (p *Page) wait(what string, done func() bool) {
	p.t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !done() {
		if time.Now().After(deadline) {
			p.t.Fatalf("timed out waiting for %s; page text %q; browser problems %q", what, p.Eval("document.body ? document.body.innerText.slice(0, 600) : ''"), p.Problems())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Downloaded waits for the page to save a file called name, and takes it.
func (p *Page) Downloaded(name string) string {
	p.t.Helper()
	var id string
	p.wait("the download of "+name, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		id = p.saved[name]
		delete(p.saved, name)
		return id != ""
	})
	content, err := os.ReadFile(filepath.Join(p.downloads, id))
	if err != nil {
		p.t.Fatal(err)
	}
	return string(content)
}

// Problems returns, and forgets, what the browser refused so far in any
// frame: policy violations, refused frames, uncaught exceptions.
func (p *Page) Problems() []string {
	// A round trip, so everything logged before now has arrived.
	_ = p.try(p.session, "Runtime.evaluate", map[string]any{"expression": "0"}, nil)
	p.mu.Lock()
	defer p.mu.Unlock()
	found := p.problems
	p.problems = nil
	return found
}

// NoProblems fails the test if the browser refused anything on the way here.
func (p *Page) NoProblems(where string) {
	p.t.Helper()
	if found := p.Problems(); len(found) != 0 {
		p.t.Errorf("%s: the browser refused:\n%s", where, strings.Join(found, "\n"))
	}
}

// Until waits for something outside the page, such as a request a test's
// handler has seen.
func (p *Page) Until(what string, done func() bool) {
	p.t.Helper()
	p.wait(what, done)
}
