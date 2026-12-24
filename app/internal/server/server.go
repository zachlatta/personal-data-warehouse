package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/accesstokens"
	"github.com/zachlatta/personal-data-warehouse/app/internal/api"
	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/buildinfo"
	"github.com/zachlatta/personal-data-warehouse/app/internal/chatgptsession"
	"github.com/zachlatta/personal-data-warehouse/app/internal/clirelease"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/externalfeeds"
	"github.com/zachlatta/personal-data-warehouse/app/internal/feed"
	"github.com/zachlatta/personal-data-warehouse/app/internal/hackernewssession"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpproxy"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/notifications"
	"github.com/zachlatta/personal-data-warehouse/app/internal/objectstore"
	"github.com/zachlatta/personal-data-warehouse/app/internal/onepassword"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pageheaders"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
	"github.com/zachlatta/personal-data-warehouse/app/internal/screenguard"
	"github.com/zachlatta/personal-data-warehouse/app/internal/scripts"
	"github.com/zachlatta/personal-data-warehouse/app/internal/slacksession"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
	"github.com/zachlatta/personal-data-warehouse/app/internal/webapp"
	"github.com/zachlatta/personal-data-warehouse/app/internal/whoopsession"
)

func mcpToolHooks(logger *slog.Logger) tool.Hooks {
	return tool.Hooks{
		OnCall: func(ctx context.Context, name string) {
			logger.InfoContext(ctx, "MCP tool called", "tool", name, "client", pdwauth.ClientNameFromContext(ctx))
		},
		OnResult: func(ctx context.Context, name string, output any, isError bool, err error) {
			if err != nil {
				logger.InfoContext(ctx, "MCP tool result", "tool", name, "client", pdwauth.ClientNameFromContext(ctx), "is_error", true, "error", err.Error())
				return
			}
			logged := marshalToolOutput(output)
			if name == "run" {
				logged = "<not logged>"
			}
			if redactedResultTools[name] && !isError {
				logged = "[redacted: the result is a credential]"
			}
			logger.InfoContext(ctx, "MCP tool result", "tool", name, "client", pdwauth.ClientNameFromContext(ctx), "is_error", isError, "output", logged)
		},
	}
}

// redactedResultTools return a credential, which must not reach the logs: Loki
// keeps them far longer than the credential lives, and anyone who can read
// logs could redeem it first.
var redactedResultTools = map[string]bool{cliAuthorizeToolName: true}

func marshalToolOutput(output any) string {
	data, err := json.Marshal(output)
	if err != nil {
		return "<encode error: " + err.Error() + ">"
	}
	return string(data)
}

type queryInput struct {
	Queries []queryStatementInput `json:"queries" jsonschema:"array of query objects; each must include question and sql"`
	Format  string                `json:"format,omitempty" jsonschema:"result format: csv, json, or ndjson; default csv"`
}

type queryStatementInput struct {
	Question string `json:"question" jsonschema:"concise plain-English question this SQL statement is trying to answer"`
	SQL      string `json:"sql" jsonschema:"read-only Postgres SQL string to run"`
}

type schemaOverviewInput struct {
	Schema string `json:"schema,omitempty" jsonschema:"optional schema name or prefix to list (marts_finance, marts, base_); omit for every schema plus the conventions preamble"`
}

type describeTableInput struct {
	Relation string `json:"relation" jsonschema:"schema-qualified relation to describe, e.g. base_gmail.messages; a bare table name resolves when only one schema has it"`
}

type contextInput struct {
	Ref    string `json:"ref" jsonschema:"a search hit's ref, e.g. gmail_email:<account>|<message_id> or slack_message:<account>|<team>|<conversation>|<ts>"`
	Before *int   `json:"before,omitempty" jsonschema:"events before the hit, 0-50, default 5"`
	After  *int   `json:"after,omitempty" jsonschema:"events after the hit, 0-50, default 5"`
	Full   bool   `json:"full,omitempty" jsonschema:"return each event's whole text (up to 12,000 characters, with a drill_sql for the rest) instead of its short preview"`
}

type searchInput struct {
	Query      string   `json:"query" jsonschema:"search text to run against the cross-source timeline corpus"`
	MaxResults int      `json:"max_results,omitempty" jsonschema:"maximum hits to return, default 20; request more only for recall work"`
	Sources    []string `json:"sources,omitempty" jsonschema:"optional source tokens or aliases (slack, gmail, apple_messages, drive, ...); an unknown token errors listing the valid set"`
	Since      string   `json:"since,omitempty" jsonschema:"optional lower bound on event time: a date or timestamp (2026-03-01) or a trailing window (7d, 12h, 2w)"`
	Mode       string   `json:"mode,omitempty" jsonschema:"hybrid (default: semantic+keyword; falls back to keyword when embeddings are unavailable), keyword (BM25 ranked), or exact (literal substring/phrase/id match)"`
	Priorities []string `json:"priorities,omitempty" jsonschema:"optional values from the timeline priority contract; omit to search every tier; an unknown token errors listing the valid set"`
}

type sqlInput struct {
	Question string `json:"question" jsonschema:"concise plain-English question this SQL statement is trying to answer"`
	SQL      string `json:"sql" jsonschema:"read-only Postgres SQL string to run"`
	Format   string `json:"format,omitempty" jsonschema:"output format: csv (default), json, or ndjson"`
	// AllowCorrections is set by a CLI that prints the response's corrections.
	AllowCorrections bool `json:"allow_corrections,omitempty" jsonschema:"run a corrected statement when one is refused for a name with exactly one meaning; set it only if you show the response's corrections beside the rows"`
}

// serverInstructions is the only place MCP-side keyword discovery needs to
// happen (clients searching for "Slack" or "Gmail" hit this paragraph), and it
// is also where an agent learns the shape of this warehouse
// before it has spent a single tool call. Measured over 60 days it was not
// doing the second job: only 7.4% of sessions began at search or the timeline,
// 43% opened with schema_overview, 18% opened by guessing a relation that does
// not exist, the search tool was called zero times, and 7 sessions total used
// a priority tier. So it now says the three things that change what an agent
// does first: start at the timeline, here are the attention tiers, and here is
// the layer order to walk when SQL really is needed. Since 2026-09-09 the full
// agent guide is the `readme` tool, so this paragraph opens by naming it: the
// instructions are the one thing an MCP client shows before the first call.
var serverInstructions = "Call the readme tool first: it is the brief agent guide to this warehouse (workflow, tool map, priority tiers, SQL traps, where each domain lives), with topic full for the long form and topics for search, sql, sources, agent-sessions, finance, health, slack, mutations, ops and connections. Connected upstream MCP servers (skills, tasks, other warehouses) are reached through the connections tool (list, then a tool's schema) and connection_call; they are live upstream calls with the connected account, not warehouse queries, and they may write. If you can run shell commands, cli_authorize returns a one-line command that sets up the pdw CLI there. " +
	"Personal data warehouse for Zach's synced Slack, Gmail, Google Calendar, Google Contacts, Google Drive, Apple Notes, Apple Messages (iMessage/SMS/RCS), Apple Voice Memo transcripts, WhatsApp, AI conversation logs, photos, health, and Plaid-backed finance data. " +
	"START AT THE TIMELINE. timeline.events is one row per real-world event from every source; the search tool queries it and needs no schema discovery, so call search FIRST for any text, topic, person, phrase, or identifier. Search with the FEWEST, most distinctive words the answering record would contain -- a name, an id, a product, an amount, a subject-line phrase -- not the question and not a long bag of generic terms: measured on the labeled benchmark, \"Zorbin Hall\" ranks first and \"Casey Zorbin Hall cancelled postponed weather\" is not in the top 50. Search an identifier alone. Prefer several short searches over one long one, and on a miss drop words rather than add them. " +
	"Every event carries a priority tier, and scoping to it is usually the difference between an answer and the whole corpus: " + warehouse.TimelinePriorityEqualsDefinitions() + ". \"What needs my attention\" means priorities " + strings.Join(warehouse.TimelineAttentionPriorities(), "/") + ", not everything. Pass priorities on the first search, not only after a noisy result: [\"" + strings.Join(warehouse.TimelineAttentionPriorities(), "\",\"") + "\"] for attention or correspondence, [\"" + strings.Join(warehouse.TimelineAgentWorkPriorities(), "\",\"") + "\"] for prior agent work; omit them only when every tier matters. " +
	"For an email, chat/channel, or agent-turn hit, read the conversation around it with the context tool (the hit's ref) — a Gmail hit returns its thread, a Slack hit its thread or channel, a message its chat; each hit's source_table/source_pk drill straight to the authoritative row. " +
	"Only for structured predicates, aggregates, joins, or drill-down after a hit, write SQL — and walk the layers in order: timeline (the event stream) -> marts_* (stable per-domain read views) or derived_* (the modelled facts behind them) -> base_* (raw provider detail). Call describe_table on every relation you reference; call schema_overview only to find a relation you do not know. Do not guess relation or column names."

const schemaFirstReminder = "Call describe_table for each relation before SQL that references it; call schema_overview only to find a relation you do not know. The conversation around a search hit is the context tool, not SQL."

// searchBeforeSQLReminder is contract C3's opener: a session whose
// first need is an aggregate goes to SQL first; anything else starts with
// search. Most graded sessions that opened on SQL in the fortnight to
// 2026-12-02 were not aggregates.
const searchBeforeSQLReminder = " Open with search for a person, topic, phrase or identifier; SQL goes first only for an aggregate (a count, sum or GROUP BY)."

const queryDescription = "The single MCP SQL entry point. Run read-only Postgres SQL and return each bounded result in full, without cursor helper tools or field truncation." + searchBeforeSQLReminder + " " + schemaFirstReminder + timelinePrioritySQLReminder + " A name with exactly one meaning here (ts for base_slack.messages.message_datetime) is corrected and run: `corrections` and `corrected_sql` then say what the rows answer. Each SQL statement must be paired with question, a concise plain-English question this SQL statement is trying to answer."

var searchDescription = "FIRST tool for any text, topic, person, phrase, or identifier lookup across all synced sources; it searches the cross-source timeline and needs no schema discovery. " +
	"Query with the FEWEST distinctive words the answering record would contain (\"runway burn rate months cash remaining\", not \"how long our money lasts\"); on a miss drop words. " +
	"hybrid (default) fuses semantic, keyword and literal retrieval; exact when every hit must contain an identifier, path, amount or literal phrase; keyword is BM25-only. " +
	"Scope with priorities for attention questions — " + warehouse.TimelinePriorityParentheticalDefinitions() + "; attention or correspondence is " + strings.Join(warehouse.TimelineAttentionPriorities(), ",") + ". Default max_results 10. " +
	"Every hit carries priority, ref, source_table and source_pk: the context tool reads the conversation around a hit by its ref; source_table/source_pk reach the raw row."

const contextDescription = "The conversation around one search hit, by the hit's ref: a Gmail hit returns its thread, a Slack hit its thread (or its channel when it is not in one), an iMessage/WhatsApp hit the rest of that chat, an agent-session turn its neighbouring turns, and anything else the neighbouring events of its stream. " +
	"before/after are events either side (0-50, default 5). Each row carries adapter, event_id (adapter:event_id is that event's own ref, for a further hop), priority, occurred_at, actor, title and snippet, oldest first. full=true returns each event's whole text instead of the snippet (up to 12,000 characters, with text_chars and a drill_sql that reads the source row) -- use it rather than writing SQL to read an email body or an agent turn."

const timelinePrioritySQLReminder = " For timeline.events attention or correspondence reads, add `priority IN ('self','direct','cc')`; use `priority = 'self'` for Zach's own acts, and omit the priority filter only for broad recall or when the relevant tier is unknown."

const schemaOverviewDescription = "For finding a relation you do not know: not before the search tool, and not before SQL over a relation you can already name (call describe_table for that). Lists every relation in the warehouse with its row estimate, primary key, and primary time column, plus the search and layer conventions needed to write correct SQL; pass schema (a name or prefix such as marts_finance or marts) to list one domain instead of the ~36 KB whole." + timelinePrioritySQLReminder + " It deliberately does NOT list every column — call describe_table for that. Row estimates come from planner statistics, formatted as `(~N rows, estimated)`; use them for sizing decisions instead of running SELECT COUNT(*) over large tables."

const describeTableDescription = "Return one relation's exact columns with their Postgres types, plus its indexes and row estimate. This is the authoritative column list: schema_overview intentionally omits columns, so call this for each relation you are about to reference instead of guessing column names. Accepts a schema-qualified name (base_gmail.messages) or a bare table name when only one schema has it, and names concrete candidates when the relation does not exist."

const sqlDescription = "The single CLI SQL entry point. Run a read-only Postgres SQL statement and return its full result, like a psql session." + searchBeforeSQLReminder + timelinePrioritySQLReminder + " Refuses write SQL and caps the response at 1,000,000 rows. Each call must include question, a concise plain-English question this SQL statement is trying to answer, so server logs capture the caller's intent."

func NewMCPServer(runner query.Runner, opts query.Options) *mcp.Server {
	return NewMCPServerWithMutations(runner, opts, nil)
}

func NewMCPServerWithMutations(runner query.Runner, opts query.Options, mutationSvc *mutations.Service) *mcp.Server {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	registry, _ := buildRegistry(runner, opts, mutationSvc, logger)
	return newMCPServerFromRegistry(registry, logger, nativeAppResources(mutationSvc)...)
}

// nativeAppResources are PDW's own MCP Apps views: the mutation review view
// propose_mutation names and the approval token view show_approval_token
// names, when the mutation service is configured.
func nativeAppResources(mutationSvc *mutations.Service) []mcpapps.Resource {
	if mutationSvc == nil {
		return nil
	}
	return []mcpapps.Resource{mutationSvc.ReviewAppResource(), mutationSvc.ApprovalTokenAppResource()}
}

// buildRegistry constructs the shared query.Service and assembles the
// tool.Registry that both surfaces (MCP and HTTP) consume.
func buildRegistry(runner query.Runner, opts query.Options, mutationSvc *mutations.Service, _ *slog.Logger, extra ...tool.Tool) (*tool.Registry, *query.Service) {
	svc := query.NewService(runner, opts)
	tools := readOnlyTools(svc)
	tools = append(tools, scriptTool(runner, opts))
	tools = append(tools, extra...)
	return tool.NewRegistry(tools, mutations.Tools(mutationSvc)), svc
}

// newMCPServerFromRegistry builds the MCP server for one request: the
// registry's tools, plus resources, which are the MCP Apps views (ui://) the
// caller may read -- PDW's own and those of the connections it is allowed.
func newMCPServerFromRegistry(registry *tool.Registry, logger *slog.Logger, resources ...mcpapps.Resource) *mcp.Server {
	serverLogger := logger.With("component", "server")
	server := mcp.NewServer(&mcp.Implementation{
		Name:    "personal-data-warehouse",
		Version: "0.1.0",
	}, &mcp.ServerOptions{Instructions: serverInstructions, Capabilities: mcpapps.ServerCapabilities()})
	serverLogger.Debug("registering MCP tools")
	hooks := mcpToolHooks(serverLogger)
	var proxied []tool.Tool
	for _, t := range registry.Filter(toolShowsOnMCP).All() {
		if isConnectionTool(t) {
			proxied = append(proxied, t)
			if hasAppUI(t) {
				t.RegisterMCP(server, hooks)
			}
			continue
		}
		t.RegisterMCP(server, hooks)
	}
	if toolless := registry.Toolless(); len(proxied)+len(toolless) > 0 {
		for _, t := range connectionTools(proxied, toolless) {
			t.RegisterMCP(server, hooks)
		}
	}
	mcpapps.Register(server, resources)
	return server
}

func toolShowsOnMCP(t tool.Tool) bool { return t.Surfaces().ShowsOnMCP() }
func toolShowsOnCLI(t tool.Tool) bool { return t.Surfaces().ShowsOnCLI() }

func NewMux(cfg config.Config, authSvc *pdwauth.Service, runner query.Runner, mutationSvcs ...*mutations.Service) http.Handler {
	return NewMuxWithNotifications(cfg, authSvc, runner, nil, mutationSvcs...)
}

func NewMuxWithNotifications(cfg config.Config, authSvc *pdwauth.Service, runner query.Runner, notificationSvc *notifications.Service, mutationSvcs ...*mutations.Service) http.Handler {
	// A nil context builds the request-only mux: no background loop starts,
	// so discarding the cleanup function leaks nothing.
	handler, _ := NewMuxWithBackground(nil, cfg, authSvc, runner, notificationSvc, mutationSvcs...) //nolint:staticcheck // SA1012, see above
	return handler
}

// NewMuxWithBackground attaches periodic proxy discovery to the app lifecycle.
// A nil context builds a request-only mux for tests and embedded callers.
// The caller must invoke cleanup after HTTP shutdown has finished draining
// requests. Cancelling ctx stops discovery but does not close the shared store.
func NewMuxWithBackground(ctx context.Context, cfg config.Config, authSvc *pdwauth.Service, runner query.Runner, notificationSvc *notifications.Service, mutationSvcs ...*mutations.Service) (http.Handler, func()) {
	cleanup := func() {}
	logger := slog.Default().With("component", "http")
	mux := http.NewServeMux()
	if notificationSvc != nil {
		notificationSvc.Register(mux, authSvc.RequireStaticBearer())
		if authSvc != nil {
			mux.Handle(notificationAvatarPath, newAvatarProxy(notificationSvc.DB, authSvc, slog.Default()))
		}
	}
	baseURL := cfg.BaseURL
	if baseURL == "" {
		baseURL = "http://localhost" + cfg.Addr
	}
	var mutationSvc *mutations.Service
	if len(mutationSvcs) > 0 {
		mutationSvc = mutationSvcs[0]
	}
	logger.Info("registering HTTP handlers", "base_url", baseURL, "git_sha", buildinfo.GitSHA())
	authSvc.RegisterHandlers(mux, baseURL)
	if mutationSvc != nil {
		if authSvc != nil {
			mutationSvc.SetPrintDocumentSigner(authSvc)
			mutationSvc.SetInlineReviewSigner(authSvc)
			mutationSvc.SetApprovalTokenInlineSigner(authSvc)
		}
		// The review surface: one JSON API behind the static bearer, read by
		// the web SPA (below) and the iOS app alike.
		mutationSvc.RegisterAPI(mux, authSvc.RequireStaticBearer())
		// Temporary approval tokens: an agent asks and claims behind the
		// static bearer; the token decides only on its own surface, which
		// the static bearer never authenticates (mutations/approval_tokens.go).
		mutationSvc.RegisterApprovalTokenRoutes(mux, authSvc.RequireStaticBearer())
		// Inline approve/reject inside the MCP App view: a PDW-origin frame
		// authenticated by a short-lived HMAC-signed URL (mutations/review_inline.go).
		mutationSvc.RegisterInlineReview(mux)
		// An approval token request's inline frame: a presigned URL shows it;
		// deciding needs Zach's own credential (mutations/approval_token_inline.go).
		mutationSvc.RegisterApprovalTokenInline(mux)
	}
	// The browser UI is a static single-page app over the JSON API. It is
	// mounted unconditionally: the shell is inert without a token, and a view
	// whose backend is not configured reports the API's own error.
	if spa, err := webapp.New(); err != nil {
		logger.Error("web app failed to initialize; browser UI disabled", "error", err.Error())
	} else {
		webapp.Register(mux, spa)
		logger.Info("web app enabled", "routes", strings.Join(webapp.Routes, ","))
	}
	// Push notifications for the iOS app. Devices register through
	// /api/push/register; a new pending mutation request fans out to every
	// active device. The registry lives in Postgres when the app has it and
	// in memory otherwise (tests, and local runs without a database).
	var notifier *push.Notifier
	{
		var pushStore push.Store
		if cfg.PostgresDatabaseURL != "" {
			store, perr := push.NewPostgresStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
			if perr != nil {
				logger.Error("push device store failed to initialize; falling back to in-memory registry", "error", perr.Error())
			} else {
				pushStore = store
			}
		}
		if pushStore == nil {
			pushStore = push.NewMemoryStore()
		}
		notifier = push.NewNotifier(pushStore, push.NewExpoClient(cfg.ExpoAccessToken), time.Now, logger)
		push.NewHandler(pushStore, notifier, time.Now, logger).Register(mux, authSvc.RequireStaticBearer())
		if mutationSvc != nil {
			mutationSvc.SetRequestCreated(func(_ context.Context, request mutations.Request) {
				// A request a policy approved is not waiting on Zach: it gets
				// the quiet alert after it runs, through the notification outbox
				// (mutations.ClaimPolicyOutcomes queues it).
				if request.Status != mutations.StatusPendingReview {
					return
				}
				notifier.NotifyAsync(mutationNotification(request, mutationSvc.RequestJSON))
			})
			// A request-only mux (nil ctx) has no lifecycle to stop the loop.
			if ctx != nil {
				go mutationSvc.RunPolicyOutcomes(ctx, policyOutcomeInterval)
			}
			mutationSvc.SetRequestWithdrawn(func(_ context.Context, request mutations.Request) {
				notifier.NotifyAsync(mutationWithdrawnNotification(request))
			})
			mutationSvc.SetApprovalTokenHooks(mutations.ApprovalTokenHooks{
				Requested: func(_ context.Context, ask mutations.ApprovalTokenAsk) {
					notifier.NotifyAsync(approvalTokenRequestedNotification(ask))
				},
				Withdrawn: func(_ context.Context, token mutations.ApprovalToken) {
					notifier.NotifyAsync(approvalTokenWithdrawnNotification(token))
				},
				Approved: func(_ context.Context, token mutations.ApprovalToken, request mutations.Request) {
					notifier.NotifyAsync(approvalTokenApprovedNotification(token, request))
				},
			})
		}
		logger.Info("push notification endpoints enabled", "register", push.RegisterPath, "expo_access_token", cfg.ExpoAccessToken != "")
	}
	// Issued access tokens beside the master secret, and the single-use
	// cli_authorize codes (docs/agents/access-tokens.md). The static bearer
	// consults the store per request, so registering it here also covers the
	// routes mounted above.
	tokenSvc := newAccessTokenService(cfg, logger)
	authSvc.SetTokenAuthenticator(tokenSvc)
	authSvc.SetOAuthGrants(tokenSvc)
	accesstokens.Register(mux, tokenSvc, authSvc.RequireStaticBearer(), baseURL)
	var feedStore externalfeeds.Store = externalfeeds.NewMemoryStore()
	if cfg.PostgresDatabaseURL != "" {
		store, err := externalfeeds.NewPostgresStore(cfg.PostgresDatabaseURL)
		if err != nil {
			logger.Error("external feed store initialization failed", "error", err)
			feedStore = externalfeeds.UnavailableStore{}
		} else {
			feedStore = store
		}
	}
	mux.Handle("/api/external-feeds", authSvc.RequireStaticBearer()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"feeds": externalfeeds.All()})
	})))
	for _, feed := range externalfeeds.All() {
		handler := feed.Handler(feed, feedStore)
		mux.Handle(feed.Path, authSvc.RequireStaticBearer()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, _ := pdwauth.PrincipalFromContext(r.Context())
			if string(p.Scope) != feed.Scope {
				http.Error(w, "use a dedicated key for this feed", http.StatusForbidden)
				return
			}
			if r.Method == http.MethodGet {
				if err := tokenSvc.RecordFeedUse(r.Context(), p.TokenID); err != nil {
					http.Error(w, "usage store unavailable", http.StatusServiceUnavailable)
					return
				}
			}
			handler.ServeHTTP(w, r)
		})))
	}
	// The pdw installer and its release, proxied from GitHub so a sandbox
	// whose egress GitHub refuses can still install the CLI.
	clirelease.Register(mux, clirelease.New(clirelease.Options{Logger: logger.With("component", "cli_release")}), baseURL)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			logger.WarnContext(r.Context(), "unknown route", "method", r.Method, "path", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		pageheaders.Set(w, "img-src 'self'") // the favicon
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		body := "Personal Data Warehouse app\nMCP endpoint: /mcp\nHTTP API: /api/tools\nWeb app: /timeline, /search, " + webapp.ReviewPath + "\nPipeline freshness: " + pipelinesPagePath + "\nGit SHA: " + buildinfo.GitSHA() + "\n"
		_, _ = w.Write([]byte(body))
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	if !pageheaders.Enabled() {
		logger.Warn("page security headers are off", "env", pageheaders.EnabledEnv)
	}
	for _, deprecated := range cfg.DeprecatedEnvVars {
		logger.Warn("ignoring deprecated environment variable", "variable", deprecated)
	}
	queryOpts := query.Options{MaxRows: cfg.MaxRows, MaxFieldChars: cfg.MaxFieldChars, Logger: slog.Default()}
	var closeScriptStore func()
	if cfg.PostgresDatabaseURL != "" {
		if scriptStore, err := scripts.NewStore(cfg.PostgresDatabaseURL); err == nil {
			queryOpts.ScriptRecorder = scripts.Recorder(scriptStore.Record)
			closeScriptStore = func() { _ = scriptStore.Close() }
		} else {
			logger.Error("script telemetry initialization failed", "error", err)
		}
	}
	if embedder := query.NewEmbeddingsClient(query.EmbeddingsOptions{
		BaseURL:     cfg.SearchEmbeddingsBaseURL,
		APIKey:      cfg.SearchEmbeddingsAPIKey,
		Model:       cfg.SearchEmbeddingsModel,
		Dimensions:  cfg.SearchEmbeddingsDimensions,
		QueryPrefix: cfg.SearchEmbeddingsQueryPrefix,
	}); embedder != nil {
		queryOpts.SearchEmbedder = embedder
		logger.Info("search embeddings enabled", "model", embedder.Model())
	} else {
		logger.Info("search embeddings not configured; search tool falls back to keyword mode")
	}
	// Every search's timings into ops.search_request_timings (contract C6), off
	// the request path: the writer queues, samples host pressure, inserts, and
	// beats every ten minutes so a dead writer reads on /pipelines.
	if cfg.PostgresDatabaseURL != "" {
		if store, err := newSearchTimingStore(cfg.PostgresDatabaseURL); err != nil {
			logger.Error("search timing store failed to initialize; search timings disabled", "error", err.Error())
		} else {
			timingWriter := newSearchTimingWriter(store, logger)
			timingWriter.start(searchTimingHeartbeat)
			queryOpts.TimingRecorder = timingWriter
		}
	}
	var extra []tool.Tool
	store, storeEnabled, err := objectStoreFromConfig(cfg)
	if err != nil {
		logger.Error("object storage configured but failed to initialize; stored-object reads disabled", "error", err.Error())
		store, storeEnabled = nil, false
	} else if storeEnabled {
		logger.Info("object storage enabled", "backend", cfg.ObjectStoreBackend, "folder", cfg.ObjectStoreGoogleDriveFolderID, "url_ttl", cfg.ObjectStoreURLTTL)
	}
	// The notify tool needs the object store only to sign image links; the
	// notifier itself is always there. A storage id is refused, not
	// guessed, when there is no /objects/ route to serve it.
	extra = append(extra, notifyTool(notifier, authSvc, baseURL, cfg.ObjectStoreURLTTL, storeEnabled, time.Now))
	extra = append(extra, cliAuthorizeTool(tokenSvc, baseURL))
	if tokens := cfg.SlackTokens(); len(tokens) > 0 {
		if !cfg.SlackFileFetchEnabled {
			logger.Warn("slack file fetching disabled by SLACK_FILE_FETCH_ENABLED", "accounts", len(cfg.SlackAccounts))
		} else {
			slackStore := objectstore.NewSlackFileStore(objectstore.SlackFileStoreOptions{Tokens: tokens})
			if storeEnabled {
				store = objectstore.WithSlackFiles(store, slackStore)
			} else {
				store, storeEnabled = slackStore, true
			}
			logger.Info("slack file fetching enabled", "accounts", len(cfg.SlackAccounts))
		}
	}
	driveStores, err := driveSourceStoresFromConfig(cfg)
	if err != nil {
		logger.Error("google drive source stores failed to initialize; drive-source downloads disabled", "error", err.Error())
		driveStores = nil
	} else if len(driveStores) > 0 {
		logger.Info("google drive source downloads enabled", "accounts", len(driveStores))
	}
	if storeEnabled || len(driveStores) > 0 {
		extra = append(extra, getObjectTool(store, driveStores, authSvc, baseURL, cfg.ObjectStoreURLTTL, time.Now))
		mux.Handle(objectsPathPrefix, objectDownloadHandler(store, driveStores, authSvc, cfg.ObjectStoreMaxObjectBytes, logger))
	}
	ingestSvc, err := newIngestService(cfg, authSvc, time.Now, logger)
	if err != nil {
		logger.Error("ingestion configured but failed to initialize; client uploads disabled", "error", err.Error())
	} else if ingestSvc != nil {
		if cfg.PostgresDatabaseURL != "" {
			notify, nerr := postgresNotifier(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
			if nerr != nil {
				logger.Warn("ingest notifications disabled", "error", nerr.Error())
			} else {
				ingestSvc.notify = notify
			}
		}
		screenGuard := screenguard.NewGuard(screenGuardParallel)
		go func() {
			if gerr := screenguard.Available(ctx); gerr != nil && ctx.Err() == nil {
				// Fail closed: every screen image is refused until this is fixed.
				logger.Error("screen images will be refused", "error", gerr.Error())
			}
		}()
		ingestSvc.guard = screenGuard
		mux.Handle(ingestPathPrefix, ingestSvc.handler())
		logger.Info("client upload ingestion enabled", "endpoints", len(ingestSvc.artifacts))
		// The screen timelapse writes its row with its bytes, so it needs both
		// the Drive store and Postgres. The exact path wins over the subtree.
		if store, ok := ingestSvc.stores[screenTimelapseSource]; ok && cfg.PostgresDatabaseURL != "" {
			rows, rerr := newScreenTimelapseRowStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
			if rerr != nil {
				logger.Error("screen timelapse row store failed to initialize; screen timelapse ingestion disabled", "error", rerr.Error())
			} else {
				mux.Handle(screenTimelapseFileEndpoint, (&screenTimelapseIngestService{
					store:    store,
					rows:     rows,
					guard:    screenGuard,
					signer:   authSvc,
					maxBytes: cfg.IngestMaxObjectBytes,
					timeout:  cfg.QueryTimeout,
					now:      time.Now,
					logger:   logger,
				}).handler())
				logger.Info("screen timelapse ingestion enabled", "endpoint", screenTimelapseFileEndpoint)
			}
		}
	}
	// The ChatGPT session-publish endpoint writes to Postgres (not object
	// storage), so it is independent of Drive ingestion. The exact path wins
	// over the "/ingest/" subtree handler above.
	if cfg.PostgresDatabaseURL != "" {
		sessionStore, serr := chatgptsession.NewPostgresStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
		if serr != nil {
			logger.Error("chatgpt session store failed to initialize; session publishing disabled", "error", serr.Error())
		} else {
			mux.Handle(chatgptsession.Endpoint, chatgptsession.NewService(sessionStore, authSvc, time.Now, logger).Handler())
			logger.Info("chatgpt session publishing enabled", "endpoint", chatgptsession.Endpoint)
		}

		// Hacker News: the login-only lists (upvoted, hidden) need the
		// browser's `user` cookie. Same signed-publish shape.
		hnStore, herr := hackernewssession.NewPostgresStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
		if herr != nil {
			logger.Error("hacker news session store failed to initialize; session publishing disabled", "error", herr.Error())
		} else {
			mux.Handle(hackernewssession.Endpoint, hackernewssession.NewService(hnStore, authSvc, time.Now, logger).Handler())
			logger.Info("hacker news session publishing enabled", "endpoint", hackernewssession.Endpoint)
		}

		// WHOOP's private API enforces MFA, so the credential is a captured
		// browser session rather than an OAuth grant. Same signed-publish shape.
		whoopStore, werr := whoopsession.NewPostgresStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
		if werr != nil {
			logger.Error("whoop session store failed to initialize; session publishing disabled", "error", werr.Error())
		} else {
			mux.Handle(whoopsession.Endpoint, whoopsession.NewService(whoopStore, authSvc, time.Now, logger).Handler())
			logger.Info("whoop private session publishing enabled", "endpoint", whoopsession.Endpoint)
		}

		// Slack polling and reviewed writes use a real client session, pasted by
		// Zach. Same signed-publish shape.
		slackStore, sderr := slacksession.NewPostgresStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
		if sderr != nil {
			logger.Error("slack session store failed to initialize; session publishing disabled", "error", sderr.Error())
		} else {
			mux.Handle(slacksession.Endpoint, slacksession.NewService(slackStore, authSvc, time.Now, logger).Handler())
			logger.Info("slack client session publishing enabled", "endpoint", slacksession.Endpoint)
		}

		// The Claude Desktop credential endpoint persists a secret in Postgres
		// instead of writing a Drive object, so it is independent of the object-store
		// ingest service: it needs only Postgres + the HMAC signer. The exact path
		// takes precedence over the "/ingest/" subtree handler above.
		credStore, credErr := newClaudeDesktopCredentialStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
		if credErr != nil {
			logger.Error("claude desktop credential store failed to initialize; credential push disabled", "error", credErr.Error())
		} else {
			credSvc := &credentialIngestService{
				store:    credStore,
				signer:   authSvc,
				maxBytes: cfg.IngestMaxObjectBytes,
				timeout:  cfg.QueryTimeout,
				now:      time.Now,
				logger:   logger,
			}
			mux.Handle(claudeDesktopCredentialEndpoint, credSvc.handler())
			logger.Info("claude desktop credential ingestion enabled", "endpoint", claudeDesktopCredentialEndpoint)
		}

		// Uploader run heartbeats: the only way a laptop uploader's run health
		// reaches marts_ops.pipeline_health. Same signer, Postgres only.
		hbStore, hbErr := newUploaderHeartbeatStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
		if hbErr != nil {
			logger.Error("uploader heartbeat store failed to initialize; heartbeats disabled", "error", hbErr.Error())
		} else {
			hbSvc := &heartbeatIngestService{
				store:    hbStore,
				signer:   authSvc,
				maxBytes: cfg.IngestMaxObjectBytes,
				timeout:  cfg.QueryTimeout,
				logger:   logger,
				notify:   notifier.NotifyAsync,
			}
			mux.Handle(uploaderHeartbeatEndpoint, hbSvc.handler())
			logger.Info("uploader heartbeat ingestion enabled", "endpoint", uploaderHeartbeatEndpoint)
		}

		// C11: a device's own newest item, posted by the uploader that read it,
		// so marts_ops.source_upstream_health can compare it with base_*.
		obsStore, obsErr := newSourceObservationStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
		if obsErr != nil {
			logger.Error("source observation store failed to initialize; source observations disabled", "error", obsErr.Error())
		} else {
			obsSvc := &sourceObservationIngestService{
				store:    obsStore,
				signer:   authSvc,
				maxBytes: cfg.IngestMaxObjectBytes,
				timeout:  cfg.QueryTimeout,
				logger:   logger,
			}
			mux.Handle(sourceObservationEndpoint, obsSvc.handler())
			logger.Info("source observation ingestion enabled", "endpoint", sourceObservationEndpoint)
		}
	}
	// The Feed tab (docs/feed.md): an optional module, off with PDW_FEED_ENABLED=0.
	extra = append(extra, feed.Register(mux, feed.Options{DatabaseURL: cfg.PostgresDatabaseURL, Timeout: cfg.QueryTimeout, Auth: authSvc.RequireStaticBearer(), Getenv: os.Getenv, Logger: logger})...)
	registry, _ := buildRegistry(runner, queryOpts, mutationSvc, slog.Default(), extra...)
	nativeResources := nativeAppResources(mutationSvc)
	mcpServer := newMCPServerFromRegistry(registry, slog.Default(), nativeResources...)
	var proxy *mcpproxy.Service
	var opSvc *onepassword.Service
	if cfg.PostgresDatabaseURL != "" {
		store, err := mcpproxy.NewPostgresStore(cfg.PostgresDatabaseURL, cfg.SecretToken, cfg.PreviousSecretToken)
		if err != nil {
			logger.Error("MCP connection store could not initialize")
		} else {
			if cfg.PreviousSecretToken != "" {
				go func() {
					resealed, err := store.ResealUnderCurrentSecret(context.Background())
					if err != nil {
						logger.Error("MCP connections could not be re-encrypted under the current secret", "error", err)
						return
					}
					logger.Info("MCP connections re-encrypted under the current secret", "connections", resealed)
				}()
			}
			if ctx != nil {
				go func() {
					filled, err := store.BackfillPlainStatus(ctx)
					if err != nil {
						logger.Error("MCP connection statuses could not be backfilled", "error", err)
						return
					}
					logger.Info("MCP connection statuses backfilled", "connections", filled)
				}()
			}
			proxy = mcpproxy.New(store, baseURL, nil)
			proxy.OnAuthorizationFailed(func(connection, cause string) {
				logger.Warn("MCP connection authorization failed", "connection", connection, "cause", cause)
				notifier.NotifyAsync(mcpAuthorizationFailedNotification(connection, cause))
			})
			proxy.Register(mux, authSvc.RequireStaticBearer())

			if opStore, opErr := onepassword.NewPostgresStoreWithDB(store.DB(), cfg.SecretToken, cfg.PreviousSecretToken); opErr != nil {
				logger.Error("1Password connection store could not initialize")
			} else {
				if cfg.PreviousSecretToken != "" {
					go func() {
						resealed, err := opStore.ResealUnderCurrentSecret(context.Background())
						if err != nil {
							logger.Error("1Password connections could not be re-encrypted under the current secret", "error", err)
							return
						}
						logger.Info("1Password connections re-encrypted under the current secret", "connections", resealed)
					}()
				}
				opSvc = onepassword.New(opStore, mutationSvc, onepassword.Options{HasReviewUI: baseURL != ""})
				opSvc.Register(mux, authSvc.RequireStaticBearer())
			}

			cleanup = func() { _ = store.Close() }
			if ctx != nil {
				refreshDone := make(chan struct{})
				cleanup = func() { <-refreshDone; _ = store.Close() }
				go func() {
					defer close(refreshDone)
					var hb *uploaderHeartbeatStore
					defer func() {
						if hb != nil {
							_ = hb.Close()
						}
					}()
					proxy.RunRefreshLoop(ctx, func(refreshErr error) {
						if hb == nil {
							var err error
							hb, err = newUploaderHeartbeatStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
							if err != nil {
								logger.Error("MCP refresh heartbeat store unavailable")
								return
							}
						}
						if err := recordMCPRefreshHeartbeat(ctx, hb, cfg.QueryTimeout, refreshErr); err != nil {
							logger.Error("MCP refresh heartbeat could not be recorded")
						}
					})
				}()
			}
		}
	}
	if proxy == nil {
		unavailable := authSvc.RequireStaticBearer()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "MCP connections require the application database", http.StatusServiceUnavailable)
		}))
		mux.Handle("/api/connections", unavailable)
		mux.Handle("/api/connections/", unavailable)
	}
	if opSvc == nil {
		unavailable := authSvc.RequireStaticBearer()(pdwauth.RequireRoot(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "1Password connections require the application database", http.StatusServiceUnavailable)
		})))
		mux.Handle(onepassword.APIPath, unavailable)
		mux.Handle(onepassword.APIPath+"/", unavailable)
	}
	// snapshot is the registry plus the connections the caller is allowed,
	// and the MCP Apps views (PDW's own and those connections') it may read.
	snapshot := func(ctx context.Context) (*tool.Registry, []mcpapps.Resource) {
		var proxied []tool.Tool
		var views []mcpapps.Resource
		var toolless []tool.ToollessConnection
		if proxy != nil {
			var err error
			proxied, views, toolless, err = proxy.Snapshot(ctx)
			if err != nil {
				// Core warehouse tools remain usable during a connection-store outage.
				logger.WarnContext(ctx, "MCP connections unavailable; serving warehouse tools only")
			}
		}
		var opTools []tool.Tool
		if opSvc != nil {
			var err error
			opTools, err = opSvc.Tools(ctx)
			if err != nil {
				logger.WarnContext(ctx, "1Password connections unavailable; serving warehouse tools only")
			}
		}
		if len(proxied) == 0 && len(opTools) == 0 && len(views) == 0 && len(toolless) == 0 {
			return registry, nativeResources
		}
		return tool.NewRegistry(registry.All(), proxied, opTools).WithToolless(toolless), append(slices.Clone(nativeResources), views...)
	}
	// Stateless: every tool here is a self-contained request/response, and
	// clients (notably the Claude connector) reuse their Mcp-Session-Id across
	// redeploys and long idle gaps. A stateful handler answered those with
	// "session not found" 404s, which the connector treated as the server
	// being down, so its tools never loaded for that conversation.
	mcpHandler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		if proxy == nil && opSvc == nil {
			return mcpServer
		}
		current, resources := snapshot(r.Context())
		return newMCPServerFromRegistry(current, slog.Default(), resources...)
	}, &mcp.StreamableHTTPOptions{
		JSONResponse: true,
		Stateless:    true,
		Logger:       slog.Default().With("component", "mcp_streamable"),
	})
	// The SDK stopped checking Origin by default in v1.6.0, so a browser page on
	// another origin is refused here instead (CSRF on a bearer-authenticated
	// endpoint the OAuth connectors reach from their own servers, never a page).
	protected := authSvc.RequireBearer(strings.TrimRight(baseURL, "/") + "/.well-known/oauth-protected-resource")(http.NewCrossOriginProtection().Handler(mcpHandler))
	mux.Handle("/mcp", withSearchSurface("mcp", mcpproxy.TraceMiddleware(protected)))

	apiHandler := api.NewDynamicHandler(func(ctx context.Context) (*tool.Registry, error) {
		current, _ := snapshot(ctx)
		return current.Filter(toolShowsOnCLI), nil
	}, slog.Default())
	apiProtected := authSvc.RequireStaticBearer()(withScriptExclusions(apiHandler))
	apiTraced := withSearchSurface("api", mcpproxy.TraceMiddleware(apiProtected))
	mux.Handle("/api/tools", apiTraced)
	mux.Handle("/api/tools/", apiTraced)

	// Unified timeline: JSON API + browser page. The endpoints need
	// parameterized queries, so they register only when the runner supports
	// them (the real Postgres runner does; bare test fakes may not).
	timelineRunner, timelineEnabled := runner.(timelineQuerier)
	if cfg.TimelineDatabaseURL != "" && cfg.TimelineDatabaseURL != cfg.PostgresDatabaseURL {
		dedicated, terr := query.NewPostgresRunnerWithSpec(cfg.TimelineDatabaseURL, cfg.QueryTimeout, cfg.QueryPostgresRole, pgpool.PoolTimeline)
		if terr != nil {
			logger.Error("timeline database configured but failed to initialize; timeline disabled", "error", terr.Error())
			timelineEnabled = false
		} else {
			timelineRunner, timelineEnabled = dedicated, true
		}
	}
	if timelineEnabled {
		sourceRunner, ok := runner.(timelineQuerier)
		if !ok {
			sourceRunner = timelineRunner
		}
		// Inline media links are signed for (and served by) this app unless a
		// media override points at another app that holds the object-store
		// credential (local dev signing for the production /objects endpoint).
		// That signer derives its download subkey and key id from the key the
		// same way, so its links verify there while the key is in that app's
		// keyring.
		mediaSigner := authSvc
		if cfg.TimelineMediaSigningKey != "" {
			mediaSigner = pdwauth.NewService([]byte(cfg.TimelineMediaSigningKey), time.Now)
		}
		mediaBase := cfg.TimelineMediaBaseURL
		if mediaBase == "" {
			mediaBase = strings.TrimRight(baseURL, "/")
		}
		media := &timelineMediaSigner{baseURL: mediaBase, signer: mediaSigner, ttl: cfg.ObjectStoreURLTTL, now: time.Now}
		timelineSvc := newTimelineService(timelineRunner, sourceRunner, media, logger)
		timelineSvc.baseURL = strings.TrimRight(baseURL, "/")
		timelineSvc.registerRoutes(mux, authSvc.RequireStaticBearer())
		logger.Info("timeline endpoints enabled",
			"dedicated_database", cfg.TimelineDatabaseURL != "",
			"media_base_url", mediaBase)

		// Pipeline freshness reads the marts_ops views in the warehouse itself
		// (not the timeline copy), so it follows the source runner.
		pipelineSvc := newPipelineService(sourceRunner, logger)
		pipelineSvc.registerRoutes(mux, authSvc.RequireStaticBearer())
		logger.Info("pipeline freshness endpoints enabled", "page", pipelinesPagePath)
	}

	closeProxy := cleanup
	return logRequests(logger, mux), func() {
		closeProxy()
		if closeScriptStore != nil {
			closeScriptStore()
		}
	}
}

// newAccessTokenService keeps tokens in Postgres when the app has it. Without
// a database (tests, a bare local run) they live in memory and die with the
// process, which is said loudly rather than silently.
func newAccessTokenService(cfg config.Config, logger *slog.Logger) *accesstokens.Service {
	if cfg.PostgresDatabaseURL != "" {
		store, err := accesstokens.NewPostgresStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
		if err == nil {
			return accesstokens.NewService(store, time.Now, logger)
		}
		logger.Error("access token store failed to initialize; issued tokens are in memory only and OAuth connectors get a temporary error until the app restarts with a working store", "error", err.Error())
		svc := accesstokens.NewService(accesstokens.NewMemoryStore(), time.Now, logger)
		// Every grant would be unknown here, and "unknown" logs a connector
		// out for good; "unavailable" makes it retry.
		svc.DisableOAuthGrants(accesstokens.ErrGrantStoreUnavailable)
		return svc
	} else {
		logger.Warn("no application database; issued access tokens are in memory only and die with the process")
	}
	return accesstokens.NewService(accesstokens.NewMemoryStore(), time.Now, logger)
}

// mutationNotification is the alert sent when a request lands in
// pending_review. data.route is what the app navigates to on tap.
// mutationNotificationDataBudget leaves room under push.MaxMessageBytes for
// the envelope Expo wraps around the message before APNs sees it.
const mutationNotificationDataBudget = push.MaxMessageBytes - 512

// mutationNotification is the alert a request landing in review sends. It
// carries the request itself under data.request — the same JSON the review
// API returns — so the phone can render the review the moment the alert is
// tapped, before it has a network round trip, and on a bad connection at
// all. APNs caps a payload at 4 KB, so a request that does not fit ships
// without its mutations (data.request.partial = true) and the phone loads
// those; the header still renders instantly. encode is Service.RequestJSON.
func mutationNotification(request mutations.Request, encode func(mutations.Request, bool) map[string]any) push.Notification {
	body := request.Reason
	if body == "" {
		body = "Open the app to review it."
	}
	const maxBody = 180
	if len(body) > maxBody {
		body = body[:maxBody-1] + "…"
	}
	count := request.MutationCount
	if count == 0 {
		count = len(request.Mutations)
	}
	title := "Mutation to review: " + request.Title
	if count > 1 {
		title = fmt.Sprintf("%d mutations to review: %s", count, request.Title)
	}
	n := push.Notification{
		Title:    title,
		Body:     body,
		Category: push.CategoryMutationReview,
		Route:    "/mutations/" + request.ID,
		ThreadID: "mutations",
		// One alert per request: a withdrawal later replaces this alert in
		// place instead of leaving an Approve button on a request that no
		// longer exists to approve.
		CollapseID: push.MutationCollapseID(request.ID),
		// A request waits on a human, so it may break through a Focus
		// that allows time-sensitive alerts; it is not critical (which
		// would bypass silent mode).
		InterruptionLevel: push.InterruptionTimeSensitive,
		Data: map[string]any{
			"request_id": request.ID,
			"kind":       "mutation_request",
		},
	}
	if encode == nil {
		return n
	}
	for _, candidate := range []map[string]any{encode(request, true), partialRequestJSON(encode(request, false))} {
		n.Data["request"] = candidate
		if size, err := push.MessageSize(n); err == nil && size <= mutationNotificationDataBudget {
			return n
		}
	}
	delete(n.Data, "request")
	return n
}

// policyOutcomeInterval is how often the app queues what policy-approved
// requests did into the notification outbox; the worker applies a change
// within seconds of approval.
const policyOutcomeInterval = 10 * time.Second

// partialRequestJSON marks a list-shaped request as one whose mutations the
// phone still has to fetch, so it renders a loading row rather than "no
// mutations".
func partialRequestJSON(item map[string]any) map[string]any {
	out := make(map[string]any, len(item)+1)
	for k, v := range item {
		out[k] = v
	}
	out["partial"] = true
	return out
}

func queryResponseHasError(resp query.FullQueryBatchResponse) bool {
	for _, result := range resp.Results {
		if result.Error != "" {
			return true
		}
	}
	return false
}

func queryStatementsFromInput(inputs []queryStatementInput) []query.Statement {
	statements := make([]query.Statement, 0, len(inputs))
	for _, input := range inputs {
		statements = append(statements, query.Statement{
			Question: input.Question,
			SQL:      input.SQL,
			// The MCP response carries the corrections before the rows.
			AllowCorrections: true,
		})
	}
	return statements
}

type statusResponseWriter struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (w *statusResponseWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusResponseWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(data)
	w.bytes += n
	return n, err
}

func (w *statusResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *statusResponseWriter) Flush() {
	flusher, ok := w.ResponseWriter.(http.Flusher)
	if ok {
		flusher.Flush()
	}
}

func logRequests(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := pdwauth.WithClientNameHolder(r.Context())
		r = r.WithContext(ctx)
		started := time.Now()
		rec := &statusResponseWriter{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		logger.InfoContext(r.Context(), "HTTP request completed", "method", r.Method, "path", r.URL.Path, "status", status, "bytes", rec.bytes, "duration", time.Since(started), "client", pdwauth.ClientNameFromContext(r.Context()))
	})
}

// approvalTokenRequestedNotification asks Zach to review an agent's request
// for a temporary approval token. It carries no action category: granting
// one is decided on the review screen, never from a lock-screen button.
// The body opens with the authenticated requester (never the agent's free
// text alone), and is cut on a rune boundary so it stays valid UTF-8. A
// request-scoped ask is high risk when its target request's mutations are,
// judged by payload.
func approvalTokenRequestedNotification(ask mutations.ApprovalTokenAsk) push.Notification {
	token := ask.Token
	const maxBody = 180
	// Who or what it reaches comes before the agent's own words, unlimited
	// operations first, so a cut never hides an "ANY recipient".
	parts := []string{ask.Requester}
	for _, line := range mutations.ApprovalTargetLines(token.RequestedSpec) {
		parts = append(parts, line.Text+".")
	}
	body := []rune(strings.Join(append(parts, token.Reason), " "))
	if len(body) > maxBody {
		body = append(body[:maxBody-1], '…')
	}
	title := "Approval token requested (" + token.RequestedSpec.Scope + ")"
	if len(ask.HighRisk) > 0 {
		title = "High-risk approval token requested (" + token.RequestedSpec.Scope + ")"
	}
	return push.Notification{
		Title:             title,
		Body:              string(body),
		Route:             mutations.ApprovalTokenReviewRoute + token.ID,
		ThreadID:          "approval-tokens",
		CollapseID:        push.ApprovalTokenCollapseID(token.ID),
		InterruptionLevel: push.InterruptionTimeSensitive,
		Data:              map[string]any{"approval_token_id": token.ID, "kind": "approval_token_request"},
	}
}

// approvalTokenWithdrawnNotification replaces the review alert for an
// approval token request an agent withdrew or replaced. It is passive —
// nothing is waiting on the reader — and carries no action category.
func approvalTokenWithdrawnNotification(token mutations.ApprovalToken) push.Notification {
	body := strings.TrimSpace(token.WithdrawReason)
	if body == "" {
		body = "The agent withdrew this approval token request."
	}
	if token.SupersededByTokenID != "" {
		body += " Replaced by " + token.SupersededByTokenID + "."
	}
	const maxBody = 180
	runes := []rune(body)
	if len(runes) > maxBody {
		body = string(append(runes[:maxBody-1], '…'))
	}
	return push.Notification{
		Title:             "Withdrawn: approval token request (" + token.RequestedSpec.Scope + ")",
		Body:              body,
		Route:             mutations.ApprovalTokenReviewRoute + token.ID,
		ThreadID:          "approval-tokens",
		CollapseID:        push.ApprovalTokenCollapseID(token.ID),
		InterruptionLevel: push.InterruptionPassive,
		Data: map[string]any{
			"approval_token_id": token.ID,
			"kind":              "approval_token_withdrawn",
		},
	}
}

// approvalTokenApprovedNotification is the quiet alert that an approval
// token approved a request on Zach's behalf.
func approvalTokenApprovedNotification(token mutations.ApprovalToken, request mutations.Request) push.Notification {
	return push.Notification{
		Title:             "Approved by " + token.TokenPrefix + ": " + request.Title,
		Body:              "An approval token approved this request for you.",
		Route:             "/mutations/" + request.ID,
		ThreadID:          "mutations",
		InterruptionLevel: push.InterruptionPassive,
		Data:              map[string]any{"request_id": request.ID, "approval_token_id": token.ID, "kind": "approval_token_approved"},
	}
}

// mutationWithdrawnNotification replaces the review alert for a request an
// agent withdrew. It is passive — nothing is waiting on the reader — and it
// carries no action category, so a stale Approve cannot be tapped; the
// server refuses that anyway, but the phone should not offer it.
func mutationWithdrawnNotification(request mutations.Request) push.Notification {
	body := strings.TrimSpace(request.Error)
	if body == "" {
		body = "The agent withdrew this request."
	}
	if request.SupersededBy != "" {
		body += " Replaced by " + request.SupersededBy + "."
	}
	const maxBody = 180
	if len(body) > maxBody {
		body = body[:maxBody-1] + "…"
	}
	return push.Notification{
		Title:             "Withdrawn: " + request.Title,
		Body:              body,
		Route:             "/mutations/" + request.ID,
		ThreadID:          "mutations",
		CollapseID:        push.MutationCollapseID(request.ID),
		InterruptionLevel: push.InterruptionPassive,
		Data: map[string]any{
			"request_id": request.ID,
			"kind":       "mutation_request_withdrawn",
		},
	}
}
