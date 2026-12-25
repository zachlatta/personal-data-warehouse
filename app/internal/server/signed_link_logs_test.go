package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/api"
	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/feed"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// signedLinkFields are the tool output fields that hold a link PDW signed:
// whoever has the link needs no other credential to open it. A tool whose
// output has one must not set LogOutputField.
//
// To add a field, name it here as "<package>.<Go type>.<json name>". A field whose name
// says it is a link (linkFieldName) fails the test until it is here or in
// plainLinkFields. A signed link under any other name, or inside a map or an
// `any`, is invisible to the test: name such a field so that it says so.
var signedLinkFields = []string{
	"mutations.ApprovalTokenView.embed_url", // the approval token frame
	"mutations.ReviewStatus.inline_url",     // the mutation review frame
	"server.getObjectOutput.download_url",   // a stored file's bytes
	"server.notifyOutput.image_url",         // signed when the image is a stored file
}

// plainLinkFields are links PDW does not sign: they open nothing by themselves.
var plainLinkFields = []string{
	// PDW pages, which ask for a sign-in.
	"mutations.ApprovalTokenView.review_url",
	"mutations.ProposalResponse.approval_url",
	"mutations.ReviewStatus.review_url",
	"mutations.WithdrawResponse.review_url",
	// The storage provider's own address, which asks for its account.
	"server.getObjectOutput.storage_url",
	// Pages and images on the web that an agent put on a Feed card.
	"feed.Item.image_url",
	"feed.Item.links",
	"feed.Item.url",
	"feed.Link.url",
	"feed.Media.thumbnail_url",
	"feed.Media.url",
	"feed.Post.author_avatar_url",
	"feed.Post.url",
}

var linkFieldName = regexp.MustCompile(`(?i)(^|_)(url|uri|href|link|sig|signature)s?$`)

// outputLinkFields lists the link fields anywhere in t, a tool's output type.
func outputLinkFields(t reflect.Type) []string {
	var found []string
	seen := map[reflect.Type]bool{}
	var walk func(reflect.Type)
	walk = func(t reflect.Type) {
		switch t.Kind() { // every other kind holds no field
		case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
			walk(t.Elem())
		case reflect.Struct:
			if seen[t] {
				return
			}
			seen[t] = true
			for i := range t.NumField() {
				field := t.Field(i)
				name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
				if name == "-" || !field.IsExported() && !field.Anonymous {
					continue
				}
				if name == "" {
					name = field.Name
				}
				id := t.String() + "." + name
				if linkFieldName.MatchString(name) || slices.Contains(signedLinkFields, id) {
					found = append(found, id)
				}
				walk(field.Type)
			}
		}
	}
	walk(t)
	return found
}

// signedLinkLogProblems says what is wrong with how tl logs its output. A link
// field on neither list is a problem whether or not tl logs its output, so the
// lists stay whole for the day it does.
func signedLinkLogProblems(tl tool.Tool) []string {
	typed, ok := tl.(interface{ OutputType() reflect.Type })
	if !ok {
		if tool.LogsOutput(tl) {
			return []string{"logs its output and does not say what type that is"}
		}
		return nil
	}
	var problems []string
	for _, field := range outputLinkFields(typed.OutputType()) {
		switch {
		case slices.Contains(plainLinkFields, field):
		case !slices.Contains(signedLinkFields, field):
			problems = append(problems, "returns the link "+field+": add it to signedLinkFields or plainLinkFields")
		case tool.LogsOutput(tl):
			problems = append(problems, "logs the signed link "+field+": leave LogOutputField unset")
		}
	}
	return problems
}

// everyTool is each tool PDW itself defines. Two kinds are not here, because
// they never opt in to having their output logged: 1Password's (onepassword's own tests
// check it) and an upstream connection's (mcpproxy's proxyTool). An upstream
// tool called through connection_call logs none either: its result is an
// interface the walk cannot see into, so
// TestAnUpstreamResultStaysOutOfTheLogs checks that one.
func everyTool(authSvc *pdwauth.Service) []tool.Tool {
	mutationSvc := mutations.NewService(nil, mutations.Config{BaseURL: "https://pdw.example.test"})
	extra := append([]tool.Tool{
		notifyTool(push.NewNotifier(push.NewMemoryStore(), nil, time.Now, slog.Default()), authSvc, "https://pdw.example.test", time.Minute, true, time.Now),
		cliAuthorizeTool(nil, "https://pdw.example.test"),
		getObjectTool(nil, nil, authSvc, "https://pdw.example.test", time.Minute, time.Now),
	}, feed.Tools(nil)...)
	// What a review sign-in is served, on an MCP server of its own.
	review := mutations.ReviewSignInTools(mutationSvc)
	registry, _ := buildRegistry(fakeRunner{}, query.Options{}, mutationSvc, slog.Default(), extra...)
	return slices.Concat(registry.All(), review, connectionTools(nil, nil))
}

func TestNoToolLogsASignedLink(t *testing.T) {
	authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
	walked := map[string]bool{}
	var returned []string
	for _, tl := range everyTool(authSvc) {
		walked[tl.Name()] = true
		for _, problem := range signedLinkLogProblems(tl) {
			t.Errorf("%s %s", tl.Name(), problem)
		}
		if typed, ok := tl.(interface{ OutputType() reflect.Type }); ok {
			returned = append(returned, outputLinkFields(typed.OutputType())...)
		}
	}
	for _, field := range slices.Concat(signedLinkFields, plainLinkFields) {
		if !slices.Contains(returned, field) {
			t.Errorf("no tool returns %s: a renamed field must be renamed here too", field)
		}
	}

	// The walk covers what the app serves: a tool added to the mux alone fails.
	// OAuth, and so /mcp, needs a database that answers; the Feed's tools and
	// the API need only an address. So each surface is listed by its own mux.
	cfg := config.Config{
		BaseURL: "https://pdw.example.test", SecretToken: muxAPITestSecret,
		ObjectStoreBackend:                "google_drive",
		ObjectStoreGoogleDriveFolderID:    "folder",
		ObjectStoreGoogleDriveDisableAuth: true,
	}
	mutationSvc := mutations.NewService(nil, mutations.Config{BaseURL: "https://pdw.example.test"})
	srv := httptest.NewServer(NewMux(cfg, authSvc, fakeRunner{}, mutationSvc))
	t.Cleanup(srv.Close)
	var onMCP struct{ Tools []struct{ Name string } }
	if err := json.Unmarshal(mcpRPC(t, srv, oauthAccessToken(t, srv), "tools/list", map[string]any{}), &onMCP); err != nil {
		t.Fatal(err)
	}
	cfg.PostgresDatabaseURL = "postgres://nobody@127.0.0.1:1/none"
	var onAPI struct{ Data []struct{ Name string } }
	if code, body := callAPI(t, NewMux(cfg, authSvc, fakeRunner{}, mutationSvc), http.MethodGet, "/api/tools", ""); code != http.StatusOK || json.Unmarshal([]byte(body), &onAPI) != nil {
		t.Fatalf("list: %d %s", code, body)
	}
	served := map[string]bool{}
	for _, tl := range append(onMCP.Tools, onAPI.Data...) {
		served[tl.Name] = true
		if !walked[tl.Name] {
			t.Errorf("%s is served but not walked: add it to everyTool", tl.Name)
		}
	}
	for _, name := range []string{mutations.ReviewStatusToolName, mutations.ShowApprovalTokenToolName, mutations.ApprovalTokenReviewStatusToolName, "get_object", "notify", "sql", "feed_get"} {
		if !served[name] {
			t.Errorf("%s is not served, so this test sees too little", name)
		}
	}
}

// The check above sees a tool that opts in although its output has a signed link.
func TestASignedLinkMayNotBeOptedInToTheLogs(t *testing.T) {
	tl := &tool.Typed[struct{}, getObjectOutput]{NameStr: "sample"}
	if problems := signedLinkLogProblems(tl); len(problems) != 0 {
		t.Fatalf("problems = %q", problems)
	}
	tl.LogOutputField = true
	if problems := signedLinkLogProblems(tl); len(problems) != 1 || !strings.Contains(problems[0], "server.getObjectOutput.download_url") {
		t.Fatalf("problems = %q", problems)
	}
}

func callAPI(t *testing.T, handler http.Handler, method, path, body string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test:"+muxAPITestSecret)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	raw, _ := io.ReadAll(rec.Body)
	return rec.Code, string(raw)
}

// pendingApprovalTokenStore holds one pending approval token request, asked by
// whoever reads it. Every other method panics on the nil store.
type pendingApprovalTokenStore struct{ *mutations.PostgresStore }

const pendingApprovalTokenID = "abcdefgh234567ab"

func (pendingApprovalTokenStore) ApprovalTokenIDsWithPrefix(context.Context, string, mutations.ApprovalTokenOwner) ([]string, error) {
	return []string{pendingApprovalTokenID}, nil
}

func (pendingApprovalTokenStore) GetApprovalToken(ctx context.Context, id string) (mutations.ApprovalToken, error) {
	caller, _ := pdwauth.PrincipalFromContext(ctx)
	return mutations.ApprovalToken{
		ID: id, Status: mutations.ApprovalTokenPending, RequestedByTokenID: caller.TokenID,
		RequestExpiresAt: time.Now().Add(time.Hour), Reason: "an example",
	}, nil
}

// An approval token request's signed link reaches the caller and no log line,
// at any level, on MCP and on the HTTP API the CLI calls.
func TestSignedApprovalTokenLinksStayOutOfTheLogs(t *testing.T) {
	for _, name := range []string{mutations.ShowApprovalTokenToolName, mutations.ApprovalTokenReviewStatusToolName} {
		for _, surface := range []string{"mcp", "api"} {
			t.Run(name+"/"+surface, func(t *testing.T) {
				logs := &lockedBuffer{}
				before := slog.Default()
				slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
				t.Cleanup(func() { slog.SetDefault(before) })

				authSvc := pdwauth.NewService([]byte(muxAPITestSecret), time.Now)
				mutationSvc := mutations.NewService(pendingApprovalTokenStore{}, mutations.Config{BaseURL: "https://pdw.example.test"})
				mux := NewMux(config.Config{BaseURL: "https://pdw.example.test", SecretToken: muxAPITestSecret}, authSvc, fakeRunner{}, mutationSvc)
				var answer struct {
					Data     mutations.ApprovalTokenView `json:"data"`
					EmbedURL string                      `json:"embed_url"`
				}
				if surface == "mcp" {
					srv := httptest.NewServer(mux)
					t.Cleanup(srv.Close)
					text, isError := toolResultText(t, mcpRPC(t, srv, oauthAccessToken(t, srv), "tools/call", map[string]any{"name": name, "arguments": map[string]any{"id": pendingApprovalTokenID}}))
					if isError || json.Unmarshal([]byte(text), &answer) != nil {
						t.Fatal(text)
					}
				} else {
					handler := mux
					if name == mutations.ApprovalTokenReviewStatusToolName {
						// MCP only, so the app's API has no such tool. Were it
						// ever served there, it must log no more than on MCP.
						if code, body := callAPI(t, mux, http.MethodPost, "/api/tools/"+name, `{"id":"`+pendingApprovalTokenID+`"}`); code != http.StatusNotFound {
							t.Fatalf("%d %s", code, body)
						}
						handler = authSvc.RequireStaticBearer()(api.NewHandler(tool.NewRegistry(mutations.Tools(mutationSvc)), nil))
					}
					code, body := callAPI(t, handler, http.MethodPost, "/api/tools/"+name, `{"id":"`+pendingApprovalTokenID+`"}`)
					if code != http.StatusOK || json.Unmarshal([]byte(body), &answer) != nil {
						t.Fatalf("%d %s", code, body)
					}
					answer.EmbedURL = answer.Data.EmbedURL
				}
				link, err := url.Parse(answer.EmbedURL)
				if err != nil {
					t.Fatal(err)
				}
				logged, sig := logs.String(), link.Query().Get("sig")
				if err := authSvc.VerifyInlineApprovalToken(pendingApprovalTokenID, link.Query().Get("exp"), sig); err != nil {
					t.Fatalf("the link is not live: %v", err)
				}
				if !strings.Contains(logged, `"tool":"`+name+`"`) || !strings.Contains(logged, "tool result") {
					t.Fatal("the call itself is not in the logs, so this test sees nothing")
				}
				if strings.Contains(logged, sig) || strings.Contains(logged, url.QueryEscape(sig)) || strings.Contains(logged, "sig=") {
					t.Error("a log line carries the signed link")
				}
			})
		}
	}
}
