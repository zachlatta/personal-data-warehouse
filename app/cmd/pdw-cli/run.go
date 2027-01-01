package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/cliclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/cliconfig"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

var usage = `pdw — talk to the personal data warehouse /api/tools surface.

USAGE
  pdw [--base-url URL] [--token TOKEN] [--client NAME] [<command> [args]]

With no command, pdw prints the agent guide (the same as "pdw readme"):
how to use the warehouse well, starting at the timeline. Read it once per
session; read a topic when a question enters that domain.

COMMANDS
  run FILE|-                 Compose warehouse reads in server-side JavaScript.
                             --args @file.json; --timeout-ms N (max 60000).
                             Read ` + "`pdw readme scripts`" + ` for examples and limits.
  readme [full|topic]        Print the brief agent guide (bare "pdw" too), the
                             full guide ("full"), or one topic (connections, search,
                             sql, sources, agent-sessions, finance, health, slack,
                             mutations, ops, ingest). Needs no URL or token.
  login                      Save warehouse URL + token to a per-user config file
                             so future runs need no env vars or flags.
                               --base-url URL  Warehouse URL (else prompted; defaults
                                               to https://personal-data-warehouse.zachlatta.com/).
                               --token TOKEN   Bearer token (else prompted).
                               --client NAME   Client identifier (else prompted; default pdw).
                               --bootstrap CODE  Redeem a cli_authorize code (what that MCP
                                               tool's one-line command runs) for a
                                               short-lived token; refuses to replace a
                                               long-lived login without --force.
  logout                     Remove the saved configuration.
  token list|create|revoke   Manage issued access tokens beside the master secret
                             (needs the master secret). "create --name CLIENT
                             [--idle 30d] [--ttl D]" prints a token once; an
                             unused token dies after its idle limit. See
                             "pdw token" for flags.
  approval-token request|withdraw|claim|status|list|show|approve|reject|revoke|...
                             Ask Zach for a temporary, scoped mutation approval
                             token, claim it, and decide requests within its
                             grant. Secrets stay in files, never on screen. See
                             "pdw approval-token --help".
  notifications mute|unmute|mutes
                             Mute one source's phone alerts until a set time
                             ("mute slack --until 2027-01-04T09:00:00-05:00"
                             or "--for 7d"); the mute ends by itself. See
                             "pdw notifications --help".
  config show                Print the resolved configuration with the token redacted.
  list [PREFIX]              List every tool the server exposes (or filter by connection/prefix, e.g. acme_crm or acme_crm__*).
                               --json   Emit the raw tool list as a JSON array.
  describe <name>            Print one tool's schema, or a connection's tools and argument summary (e.g. acme_crm or acme_crm__*).
  call <name> [--data JSON]  Invoke a NON-SQL tool. With --data, send that JSON
                             as the request body (--data @file.json reads a file,
                             --data @- reads stdin). Without --data, read JSON from
                             stdin. To run SQL, use the "sql" command below, not
                             "call sql" / "call query".
                               --output FORMAT  json (default), text, or structured.
                               --data JSON   Inline JSON, @file.json, or @- (stdin)
                                             (aliases: --args, --input, --json).
  search [flags] QUERY...    Hybrid search across every synced source. This is
                             the normal CLI search path; no JSON or SQL required.
                             Run "pdw search --help" for the full flag list.
                               --mode MODE       hybrid (default), keyword, or exact
                               -n, --max-results N  Maximum hits (default 10; alias --limit)
                               --full            Long previews instead of one line per hit
                               --source NAMES    Source aliases, comma-separated; repeatable
                               --priority TIERS  Timeline priority tiers, comma-separated.
` + warehouse.TimelinePriorityHelpLines("                                                 ") + `
                                                 Run "pdw search --help" for the generated
                                                 scope-selection guide.
                               --since TIME      Lower event-time bound (2026-08-01, or 7d / 12h / 2w)
                               --output FMT      text (default) or json
  context REF [--before N] [--after N]
                             The conversation around a search hit's ref: a Gmail
                             hit's thread, a Slack hit's thread or channel, a chat
                             hit's chat, an agent turn's neighbours (5 each way by
                             default). One line per event; --refs adds each event's
                             own ref; --output json for the rows.
  sql [--output FMT] [-q QUESTION] [--file PATH] [--no-timeout] [SQL]
                             The one way to run read-only SQL. The SQL is the
                             single positional argument; it may instead be read
                             from --file or piped on stdin (which avoids
                             shell-quoting multi-line SQL). The server stops a
                             statement after its 60s budget; the client waits
                             75s so that error (with its hint) is what you see.
                               -q, --question TEXT  Concise plain-English
                                             description of what the SQL answers.
                                             Optional; when omitted a generic
                                             "no intent given" marker is sent.
                               --output FMT  csv (default; "text" is an alias),
                                             json, or nd-json. Shape hints go to
                                             stderr only for csv, so json stays
                                             parseable through 2>&1.
                               --file PATH   Read the SQL statement from a file.
                               --no-timeout  Wait indefinitely for the response (the server still bounds statement execution).
  columns <table>            Describe one relation: every column with its exact
                             Postgres type, plus indexes and row estimate. Takes
                             base_gmail.messages or a bare table name. Run this for each
                             relation before writing SQL — schema_overview lists
                             relations and keys but NOT columns, so this is the only
                             authoritative column list. Guessing column names is the
                             single largest source of failed queries.
  schema [SCHEMA|PREFIX]     Run schema_overview and print every relation with
                             its row estimate, or only one schema / layer
                             (marts_finance, marts, base_). For finding a
                             relation you do not know, not a first step:
                             search needs none of it.
  feed push|list|update|remove|rank|save|stats|events
                             Push cards into the PDW app's Feed tab (one from
                             flags, many as JSON on stdin) and read how they
                             land: impressions, dwell, opens, read time, saves,
                             dismissals. See "pdw feed --help".
  ingest <source> [flags]    Run a local data-warehouse uploader (built into
                             this binary). Sources: agent-sessions,
                             apple-contacts, apple-messages, apple-notes,
                             apple-photos, claude-desktop, claude-duet, manual-finance,
                             muse, plaid, voice-memos. Flags after <source> are
                             forwarded to the uploader (e.g. --mode
                             incremental|full, --limit N). See "pdw ingest --help".
  heartbeat [flags]          Record one uploader run's verdict in
                             ops.uploader_heartbeats (what the uploader wrappers
                             post after every run). See "pdw heartbeat --help".
                               --pipeline NAMES      comma-separated pipeline ids (required)
                               --exit-code N         the run's exit status (required)
                               --duration-seconds F  run duration (default 0)
                               --device HOST         default: short hostname
                               --ran-at ISO          default: now
                               --error TEXT          failure summary, if any
  mutations <provider> [--once]
                             Apply approved Apple Notes / Apple Contacts
                             mutations through this Mac's apps: resident worker
                             by default, one batch with --once. Providers:
                             apple-notes, apple-contacts. See "pdw mutations --help".
  slack publish-session      Publish a Slack web session pasted from a browser,
                             for reviewed Slack writes (sends, mark-reads).
                             Talks to nothing but the warehouse. See
                             "pdw slack --help".
  chatgpt publish-session    Publish this Mac's chatgpt.com browser session so
                             the server-side poller can keep syncing ChatGPT
                             conversations. See "pdw chatgpt --help".
  whoop publish-session      Publish this Mac's app.whoop.com browser session so
                             the private-API WHOOP sync (heart rate, hypnogram,
                             journal) keeps running. See "pdw whoop --help".
  hn publish-session         Publish this Mac's news.ycombinator.com login so
                             the Hacker News sync can read your upvoted and
                             hidden lists. See "pdw hn --help".
  version                    Print the build version.
  update                     Replace this binary with the latest release, fetched
                             through the warehouse app (never GitHub directly).
                               --check  Only report whether an update is available.
                               --force  Reinstall even if already on the latest version.
  help                       Show this message.

AUTO-UPDATE
  Every invocation also kicks off a throttled background self-update (at most
  once every 5 minutes) so the binary stays current without running "update"
  by hand. It runs detached and never blocks or fails the command; the new
  binary is picked up on the next invocation. A release that does not start on
  this machine is refused and the working binary stays; "update --check" says
  why. Set PDW_NO_AUTO_UPDATE=1 to disable it.

CONFIGURATION
  Values resolve in this order: --flag > environment > config file > default.
  Run "pdw login" once to write $XDG_CONFIG_HOME/pdw/config.json
  (defaults to ~/.config/pdw/config.json) with mode 0600.

ENVIRONMENT
  PDW_API_URL        Base URL of the warehouse app (e.g. http://localhost:8080).
  PDW_SECRET_TOKEN   Shared secret matching the server's PDW_SECRET_TOKEN.
  PDW_CLIENT_NAME    Client identifier sent on every request. Default: pdw.
  PDW_NO_AUTO_UPDATE Set to 1/true to disable the background auto-update.
  XDG_CONFIG_HOME    Overrides the config directory root.

EXAMPLES
  pdw readme                         # the agent guide; bare "pdw" prints it too
  pdw readme finance                 # one topic in depth
  pdw login                          # one-time setup; persists URL + token
  pdw list
  pdw describe sql
  pdw search 'runway burn rate months cash remaining'
  pdw search --priority self,direct 'budget approval'
  pdw context 'gmail_email:zach@example.com|1111aaaa2222bbbb'   # the thread around a hit
  pdw search --source gmail,slack --since 2026-08-01 'budget approval'
  pdw search --mode exact --output json 'admin/api-keys'
  pdw columns base_gmail.messages         # every column + type, before writing SQL
  pdw sql -q 'Search for an offer letter' \
    "SELECT * FROM timeline.search_text('offer letter', 20)"
  pdw sql -q 'Find every literal API-key path' \
    "SELECT * FROM timeline.search_text_exact('admin/api-keys', 20)"
  pdw sql 'SELECT 1'
  pdw sql -q 'How many rows?' 'SELECT count(*) FROM base_gmail.messages'
  pdw sql --output json -q 'What time is it?' 'SELECT now()'
  pdw sql -q 'Read a Gmail thread' "SELECT occurred_at, actor, snippet FROM timeline.context('<ref>', 5, 5)"
  pdw sql --no-timeout -q 'Run a long query' 'SELECT ...'
  pdw sql -q 'Find calendar transcripts mentioning Vercel' --file query.sql
  pdw sql -q 'Recent Slack messages in a channel' < query.sql
  pdw config show
  pdw version
  pdw update --check
  pdw update
  pdw logout
`

// version is overridden at build time via -ldflags "-X main.version=v1.2.3".
var version = "dev"

// defaultBaseURL is the warehouse URL the login prompt offers when the user
// has no saved config and doesn't type one in.
const defaultBaseURL = "https://personal-data-warehouse.zachlatta.com/"

// run is the testable entry point. It returns the process exit code rather
// than calling os.Exit so it can be driven from tests.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string) int {
	rootFlags := flag.NewFlagSet("pdw", flag.ContinueOnError)
	rootFlags.SetOutput(io.Discard)
	baseURL := rootFlags.String("base-url", "", "base URL of the warehouse app (overrides PDW_API_URL)")
	token := rootFlags.String("token", "", "PDW_SECRET_TOKEN value (overrides PDW_SECRET_TOKEN)")
	clientName := rootFlags.String("client", "", "client name reported in server logs (overrides PDW_CLIENT_NAME)")
	if err := rootFlags.Parse(args); err != nil {
		// `pdw --help` / `-h` surfaces as flag.ErrHelp; treat it as the
		// help command (stdout, exit 0) rather than a usage error.
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usage)
			return 0
		}
		// `pdw --version` is the flag every CLI has, and refusing it was the
		// single largest "invented command" in agent sessions (302 of 623 in
		// the fortnight to 2026-09-09). The flag spellings ARE `pdw version`.
		if isVersionFlag(args) {
			return runVersion(nil, stdout, stderr)
		}
		fmt.Fprintln(stderr, err)
		fmt.Fprint(stderr, usage)
		return 2
	}
	rest := rootFlags.Args()
	var cmd string
	if len(rest) == 0 {
		// No command: print the agent guide. It used to run schema_overview,
		// which taught every session to open with schema discovery -- the
		// exact habit C3 measures against. The guide says search first.
		cmd = "readme"
	} else {
		cmd, rest = rest[0], rest[1:]
	}

	// The hidden background worker performs the throttled self-update and
	// exits. Dispatch it before maybeAutoUpdate so it never spawns another.
	if cmd == autoUpdateCommand {
		return runAutoUpdateWorker(rest, getenv, *baseURL)
	}
	// Best-effort, non-blocking: kick a debounced background self-update so
	// the binary keeps itself current without a manual `pdw update`.
	maybeAutoUpdate(cmd, getenv)

	if cmd == "help" || cmd == "-h" || cmd == "--help" {
		fmt.Fprint(stdout, usage)
		return 0
	}
	// readme is rendered from the binary: no URL, no token, no network. It is
	// dispatched before config resolution so the guide (which says to run
	// `pdw login`) is readable on a machine that has not logged in yet.
	if cmd == "readme" {
		return runReadme(rest, stdout, stderr)
	}
	// ingest runs local uploaders and never talks to /api/tools, so dispatch
	// it here: before the generic help check (so `pdw ingest <src> --help`
	// forwards --help to the uploader) and before the API-config resolution
	// (so it needs no warehouse URL/token).
	if cmd == "ingest" {
		return runIngestWithConfig(rest, stdin, stdout, stderr, getenv, *baseURL, *token)
	}
	// chatgpt runs a local setup helper (read browser cookie, publish session)
	// and posts to the app's signed endpoint, like ingest. Dispatch it here so
	// it forwards --help to the uploader and needs no /api/tools client.
	if cmd == "chatgpt" {
		return runChatGPT(rest, stdin, stdout, stderr, getenv, *baseURL, *token)
	}
	// whoop publish-session is the same shape: a local browser-cookie capture
	// posted to the app's signed endpoint, with no /api/tools client needed.
	if cmd == "hn" {
		return runHackerNews(rest, stdin, stdout, stderr, getenv, *baseURL, *token)
	}
	// hn publish-session: same shape as whoop.
	if cmd == "whoop" {
		return runWhoop(rest, stdin, stdout, stderr, getenv, *baseURL, *token)
	}
	// slack publish-session reads a Slack web session pasted from a browser and
	// posts it to the app's signed endpoint -- same shape again.
	if cmd == "slack" {
		return runSlack(rest, stdin, stdout, stderr, getenv, *baseURL, *token)
	}
	// heartbeat is what the uploader wrappers run after every uploader run; it
	// posts to the app's signed ingest endpoint with the same resolved config.
	if cmd == "heartbeat" {
		return runHeartbeat(rest, stdout, stderr, getenv, *baseURL, *token)
	}
	// mutations runs the local Apple Notes / Contacts mutation workers, which
	// talk to Postgres and need no /api/tools client.
	if cmd == "mutations" {
		return runMutations(rest, stdin, stdout, stderr, getenv, *baseURL, *token)
	}
	if listArgs, note, ok := toolsMeansList(cmd, rest); ok {
		fmt.Fprintf(stderr, "pdw: there is no %q command; %s\n", cmd, note)
		cmd, rest = "list", listArgs
	}
	// A tool name typed as a command, or `pdw call` of a tool with a
	// first-class command, is redirected before any --help handling: `pdw
	// query --help` printed the global usage and exited 0 (28 calls in the
	// fortnight to 2026-10-27), and the next call was `pdw query "<sql>"`.
	// It is also before the config check: the caller's mistake is the command,
	// and reporting a missing token instead sends them to fix the wrong thing.
	if redirect, ok := commandRedirectMessage(cmd); ok {
		fmt.Fprintf(stderr, "pdw: there is no %q command; %s\n", cmd, redirect)
		return 2
	}
	// Any other unknown command gets one line naming the real ones, before the
	// help and config checks: the full usage text (~200 lines) after an
	// invented command was the top agent stumble in the week to 2026-11-30.
	if !slices.Contains(knownCommands, cmd) {
		return unknownCommand(stderr, cmd)
	}
	if cmd == "call" {
		if name, _, err := extractToolName(rest); err == nil && callFenceRedirect(name, stderr) {
			return 2
		}
	}
	// `pdw search --help` must print the search FlagSet's own help, not the
	// global usage: the flags this command accepts (notably --priority) are
	// otherwise undiscoverable from the command itself.
	if help, ok := commandHelp[cmd]; ok && hasHelpArg(rest) {
		fmt.Fprint(stdout, help)
		return 0
	}
	if hasHelpArg(rest) {
		fmt.Fprint(stdout, usage)
		return 0
	}
	// These commands don't talk to /api/tools, so they must not require
	// PDW_API_URL / PDW_SECRET_TOKEN.
	if cmd == "version" {
		return runVersion(rest, stdout, stderr)
	}
	if cmd == "update" {
		return runUpdate(rest, stdout, stderr, getenv, *baseURL)
	}
	if cmd == "login" {
		return runLogin(rest, stdin, stdout, stderr, getenv)
	}
	if cmd == "logout" {
		return runLogout(rest, stdout, stderr, getenv)
	}
	if cmd == "config" {
		return runConfig(rest, stdout, stderr, getenv)
	}
	// approval-token resolves its own credential: the token surface takes
	// "<client>:pdwat_..." and needs no master secret, while request, claim
	// and admin use the login's.
	if cmd == "approval-token" {
		return runApprovalToken(rest, stdin, stdout, stderr, getenv, *baseURL, *clientName, *token)
	}

	resolved, err := resolveConfig(*baseURL, *clientName, *token, getenv)
	if err != nil {
		fmt.Fprintln(stderr, "pdw:", err)
		return 2
	}
	client, err := cliclient.New(resolved.baseURL, resolved.clientName, resolved.token)
	if err != nil {
		fmt.Fprintln(stderr, "pdw:", err)
		return 2
	}
	client.SetTraceID(resolveTraceID(getenv))

	switch cmd {
	case "run":
		return runScript(client, rest, stdin, stdout, stderr)
	case "list":
		return runList(client, rest, stdout, stderr)
	case "describe":
		return runDescribe(client, rest, stdout, stderr)
	case "call":
		return runCall(client, rest, stdin, stdout, stderr)
	case "search":
		return runSearch(client, rest, stdout, stderr)
	case "sql":
		return runSQL(client, rest, stdin, stdout, stderr)
	case "columns":
		return runColumns(client, rest, stdout, stderr)
	case "context":
		return runContext(client, rest, stdout, stderr)
	case "schema":
		return runSchema(client, rest, stdout, stderr)
	case "token":
		return runToken(client, rest, stdout, stderr)
	case "notifications":
		return runNotifications(client, rest, stdout, stderr)
	case "feed":
		return runFeed(client, rest, stdin, stdout, stderr, getenv)
	default:
		return unknownCommand(stderr, cmd)
	}
}

// knownCommands are the commands run() dispatches, in the order an agent
// needs them. TestKnownCommandsAreExactlyTheDispatchedCommands reads run.go's
// dispatcher and fails when this list and it disagree, so the list an
// unknown command prints cannot drift from what the binary accepts.
var knownCommands = []string{
	"search", "context", "sql", "columns", "schema", "readme", "run", "list", "describe", "call",
	"feed", "notifications", "token", "approval-token", "login", "logout", "config", "version", "update",
	"ingest", "mutations", "heartbeat", "chatgpt", "whoop", "hn", "slack",
}

// unknownCommand answers a command the dispatcher does not have in one line.
func unknownCommand(stderr io.Writer, cmd string) int {
	fmt.Fprintf(stderr, "pdw: unknown command %q; commands: %s; pdw --help for usage\n", cmd, strings.Join(knownCommands, ", "))
	return 2
}

// schemaSearchFirstNudge is printed to stderr before every schema dump.
var schemaSearchFirstNudge = "pdw schema: this is the relation list for writing SQL. For any text, topic, person or identifier question, start with `pdw search '<terms>'` (add --priority " + strings.Join(warehouse.TimelineAttentionPriorities(), ",") + " for attention questions) — it needs no schema. `pdw readme` is the guide."

// runSchema calls schema_overview and prints its CSV result blocks as plain
// text so the no-args invocation is human-readable. Any extra args are
// rejected to keep the command's contract narrow.
func runSchema(client *cliclient.Client, args []string, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		fmt.Fprintln(stderr, "pdw schema: pass at most one schema name or prefix (e.g. marts_finance, marts, base_)")
		return 2
	}
	var input json.RawMessage
	if len(args) == 1 {
		filter := strings.TrimSpace(args[0])
		if !validIdentifier(filter) {
			fmt.Fprintln(stderr, "pdw schema: the filter must be a schema name or prefix such as marts_finance, marts or base_")
			return 2
		}
		input, _ = json.Marshal(map[string]string{"schema": filter})
	}
	// Schema discovery is step 2's prerequisite, not step 1: measured over
	// 14 days to 2026-08-28, 31% of PDW sessions opened with this command and
	// 21% with a search, against a 60% search-first target -- and until
	// 2026-09-09 a bare `pdw` ran it, so the first thing every session saw was
	// the relation list. The nudge goes to stderr so scripted consumers keep
	// clean rows on stdout.
	if input == nil {
		fmt.Fprintln(stderr, schemaSearchFirstNudge)
	}
	out, err := client.CallTool(context.Background(), "schema_overview", input)
	if err != nil {
		var apiErr *cliclient.APIError
		if errors.As(err, &apiErr) {
			fmt.Fprintf(stderr, "pdw schema: %s (http %d): %s\n", apiErr.Code, apiErr.Status, apiErr.Message)
			return 1
		}
		fmt.Fprintln(stderr, "pdw schema:", err)
		return 1
	}
	var payload struct {
		Results []struct {
			SQL   string `json:"sql"`
			CSV   string `json:"csv"`
			Error string `json:"error"`
		} `json:"results"`
	}
	if err := json.Unmarshal(out, &payload); err != nil {
		// Server gave us something we can't parse; surface the raw payload.
		fmt.Fprintln(stdout, string(out))
		return 0
	}
	for _, r := range payload.Results {
		if r.Error != "" {
			fmt.Fprintln(stderr, "pdw schema:", r.Error)
			return 1
		}
		if r.CSV != "" {
			fmt.Fprintln(stdout, r.CSV)
		}
	}
	return 0
}

// Slightly above the server's 60s statement budget (config.QueryTimeout), so a
// slow query surfaces the server's SQL timeout error — which carries a rewrite
// hint — instead of a client-side abort that leaves the statement burning
// server-side and invites a blind retry.
const defaultSQLTimeout = 75 * time.Second

type sqlCommandInput struct {
	Question string `json:"question"`
	SQL      string `json:"sql"`
	Format   string `json:"format"`
	// AllowCorrections lets the server run a corrected statement in place of
	// one refused for a name with exactly one meaning; set only when the note
	// that says so will be seen.
	AllowCorrections bool `json:"allow_corrections,omitempty"`
}

type sqlCommandResponse struct {
	Corrections  []string        `json:"corrections"`
	CorrectedSQL string          `json:"corrected_sql"`
	Rows         json.RawMessage `json:"rows"`
	Error        string          `json:"error"`
	Hint         string          `json:"hint"`
}

func runSQL(client *cliclient.Client, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sql", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	output := fs.String("output", "", "output format: csv, json, or nd-json")
	// --format is the spelling agents type for --output (10 refusals in 9
	// sessions over 2026-10-10..13 after it was answered with a hint).
	fs.StringVar(output, "format", "", "alias for --output")
	file := fs.String("file", "", "read the SQL statement from this file instead of an argument")
	questionFlag := fs.String("question", "", "plain-English description of what the SQL answers")
	questionShort := fs.String("q", "", "alias for --question")
	noTimeout := fs.Bool("no-timeout", false, "wait indefinitely for the query")
	ordered, err := flagsFirst(fs, args, "sql")
	if err != nil {
		fmt.Fprintln(stderr, "pdw sql:", err)
		return 2
	}
	if err := fs.Parse(ordered); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usage)
			return 0
		}
		fmt.Fprintln(stderr, "pdw sql:", err)
		return 2
	}
	formatSpecified := strings.TrimSpace(*output) != ""
	format, err := normalizeSQLOutputFormat(*output)
	if err != nil {
		fmt.Fprintln(stderr, "pdw sql:", err)
		return 2
	}
	question, sql, code := resolveSQLInput(fs.Args(), firstNonEmpty(*questionFlag, *questionShort), *file, stdin, stderr)
	if code != 0 {
		return code
	}
	request := sqlCommandInput{
		Question: question, SQL: sql, Format: format,
		AllowCorrections: format == "csv" && !writesToNull(stderr),
	}
	ctx := context.Background()
	cancel := func() {}
	if !*noTimeout {
		ctx, cancel = context.WithTimeout(ctx, defaultSQLTimeout)
	}
	defer cancel()

	out, err := callSQL(ctx, client, request)
	if request.AllowCorrections && rejectsField(err, "allow_corrections") {
		// A server older than this CLI refuses the field before running
		// anything, so the statement is asked again as it always was.
		request.AllowCorrections = false
		out, err = callSQL(ctx, client, request)
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			fmt.Fprintf(stderr, "pdw sql: no response after %s (the server itself stops statements after its own budget); narrow the query, or rerun with --no-timeout if you are waiting on a large result download\n", defaultSQLTimeout)
			return 1
		}
		var apiErr *cliclient.APIError
		if errors.As(err, &apiErr) {
			fmt.Fprintf(stderr, "pdw sql: %s (http %d): %s\n", apiErr.Code, apiErr.Status, apiErr.Message)
			return 1
		}
		fmt.Fprintln(stderr, "pdw sql:", err)
		return 1
	}
	var payload sqlCommandResponse
	if err := json.Unmarshal(out, &payload); err != nil {
		fmt.Fprintln(stdout, string(out))
		return 0
	}
	if payload.Error != "" {
		fmt.Fprintln(stderr, "pdw sql:", payload.Error)
		return 1
	}
	_ = formatSpecified
	if len(payload.Corrections) > 0 {
		fmt.Fprintf(stderr, "pdw sql: NOTE: your statement was corrected and run: %s. The rows answer this SQL:\n%s\n", strings.Join(payload.Corrections, "; "), payload.CorrectedSQL)
	}
	code = printSQLRows(payload.Rows, format, stdout)
	if payload.Hint != "" && format == "csv" {
		// Advice about the statement's shape. Only for CSV, and only after the
		// rows: agents run `--output json ... 2>&1 | python3 -c json.load`,
		// and a hint on stderr before the rows crashed exactly that parser in
		// a real session (the query was then re-run at full cost).
		fmt.Fprintln(stderr, "pdw sql:", payload.Hint)
	}
	if len(payload.Corrections) > 0 {
		// Again after the rows: a caller piping `2>&1 | tail` never sees the first.
		fmt.Fprintf(stderr, "pdw sql: NOTE: the rows above answer a corrected statement: %s.\n", strings.Join(payload.Corrections, "; "))
	}
	return code
}

func callSQL(ctx context.Context, client *cliclient.Client, request sqlCommandInput) (json.RawMessage, error) {
	input, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	return client.CallTool(ctx, "sql", input)
}

// rejectsField reports whether the server refused a call for an input field it
// does not have.
func rejectsField(err error, field string) bool {
	var apiErr *cliclient.APIError
	return errors.As(err, &apiErr) && apiErr.Code == "invalid_input" && strings.Contains(apiErr.Message, fmt.Sprintf("unknown field %q", field))
}

// writesToNull reports whether w is /dev/null, where a note would be lost.
func writesToNull(w any) bool {
	file, ok := w.(*os.File)
	if !ok {
		return false
	}
	have, err := file.Stat()
	if err != nil {
		return false
	}
	null, err := os.Stat(os.DevNull)
	return err == nil && os.SameFile(have, null)
}

// Copy-pasteable examples embedded in sql error messages so a failed call
// recovers in one line instead of sending the caller back to `pdw --help`.
const (
	sqlExample      = `pdw sql -q "why you're asking" "SELECT 1"`
	sqlStdinExample = `pdw sql -q "why you're asking" < query.sql`
	sqlFileExample  = `pdw sql -q "why you're asking" --file query.sql`
)

// defaultSQLQuestion is the question sent when -q/--question is omitted. The
// server rejects an empty one, and this says honestly that none was stated.
const defaultSQLQuestion = "(ad-hoc pdw CLI query; no -q intent given)"

// resolveSQLInput determines the question and SQL for the sql command. The SQL
// is the single positional argument, but may instead come from --file or
// stdin so callers can avoid wrapping multi-line, quote-heavy SQL in shell
// quotes. The question is the optional -q/--question flag; when blank it falls
// back to defaultSQLQuestion.
func resolveSQLInput(positional []string, questionFlag, file string, stdin io.Reader, stderr io.Writer) (question, sql string, code int) {
	question = strings.TrimSpace(questionFlag)
	if question == "" {
		question = defaultSQLQuestion
	}
	file = strings.TrimSpace(file)
	switch {
	case file != "":
		if len(positional) > 0 {
			fmt.Fprintf(stderr, "pdw sql: SQL came from --file, so don't also pass it as an argument. Example: %s\n", sqlFileExample)
			return "", "", 2
		}
		b, err := os.ReadFile(file)
		if err != nil {
			fmt.Fprintln(stderr, "pdw sql: read --file:", err)
			return "", "", 2
		}
		sql = strings.TrimSpace(string(b))
	case len(positional) == 2 && looksLikeSQL(positional[1]) && !looksLikeSQL(positional[0]):
		// The pre-2026-09 form, `pdw sql "<question>" "<sql>"`, is still in
		// agents' habits (14 dead calls in one fortnight, three in one
		// session). Accept it and say so, rather than charging a round trip.
		if questionFlag == "" {
			question = strings.TrimSpace(positional[0])
		}
		sql = strings.TrimSpace(positional[1])
		fmt.Fprintf(stderr, "pdw sql: the question is -q now (accepted this time): %s\n", sqlExample)
	case len(positional) > 1:
		fmt.Fprintf(stderr, "pdw sql: too many arguments; SQL is the single positional arg now and the question moved to -q. Example: %s\n", sqlExample)
		return "", "", 2
	case len(positional) == 1:
		sql = strings.TrimSpace(positional[0])
	default:
		b, err := io.ReadAll(stdin)
		if err != nil {
			fmt.Fprintln(stderr, "pdw sql: read stdin:", err)
			return "", "", 2
		}
		sql = strings.TrimSpace(string(b))
	}
	if sql == "" {
		fmt.Fprintf(stderr, "pdw sql: no SQL given; pass it as an argument, via --file, or on stdin. Example: %s  (or pipe it: %s)\n", sqlExample, sqlStdinExample)
		return "", "", 2
	}
	return question, sql, 0
}

// sqlLeadingKeyword matches the start of a read-only statement.
var sqlLeadingKeyword = regexp.MustCompile(`(?is)^\s*(select|with|explain|show|values|table)\b`)

func looksLikeSQL(s string) bool { return sqlLeadingKeyword.MatchString(s) }

// runColumns describes one relation so callers can confirm exact column names
// before writing SQL instead of guessing them. It calls the server's
// describe_table tool rather than hand-rolling an information_schema query, so
// the CLI and MCP surfaces return the identical catalog — same exact
// format_type() types (text[] and bigint, not information_schema's "ARRAY"),
// same indexes, same row estimate, and the same actionable error naming real
// candidates when the relation does not exist.
func runColumns(client *cliclient.Client, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "pdw columns: table name is required (usage: pdw columns <table>)")
		return 2
	}
	if len(args) > 1 {
		fmt.Fprintln(stderr, "pdw columns: unexpected extra arguments; pass a single table name")
		return 2
	}
	relation := strings.TrimSpace(args[0])
	if !isRelationIdentifier(relation) {
		fmt.Fprintln(stderr, "pdw columns: table name must be an identifier like base_gmail.messages (or a bare table name)")
		return 2
	}
	input, err := json.Marshal(map[string]string{"relation": relation})
	if err != nil {
		fmt.Fprintln(stderr, "pdw columns:", err)
		return 1
	}
	out, err := client.CallTool(context.Background(), "describe_table", input)
	if err != nil {
		var apiErr *cliclient.APIError
		if errors.As(err, &apiErr) {
			fmt.Fprintf(stderr, "pdw columns: %s (http %d): %s\n", apiErr.Code, apiErr.Status, apiErr.Message)
			return 1
		}
		fmt.Fprintln(stderr, "pdw columns:", err)
		return 1
	}
	return printCatalogResults(out, "pdw columns", stdout, stderr)
}

// isRelationIdentifier accepts `table` and `schema.table`. The server validates
// too; this keeps an obviously malformed name from making a round trip.
func isRelationIdentifier(s string) bool {
	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return false
	}
	for _, part := range parts {
		if !validIdentifier(part) {
			return false
		}
	}
	return true
}

// printCatalogResults renders the {results:[{csv,error}]} payload shared by the
// schema_overview and describe_table tools.
func printCatalogResults(out []byte, prefix string, stdout, stderr io.Writer) int {
	var payload struct {
		Results []struct {
			CSV   string `json:"csv"`
			Error string `json:"error"`
		} `json:"results"`
	}
	if err := json.Unmarshal(out, &payload); err != nil {
		fmt.Fprintln(stdout, string(out))
		return 0
	}
	for _, r := range payload.Results {
		if r.Error != "" {
			fmt.Fprintln(stderr, prefix+":", r.Error)
			return 1
		}
		if r.CSV != "" {
			fmt.Fprintln(stdout, r.CSV)
		}
	}
	return 0
}

func validIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '_':
		case r >= '0' && r <= '9':
			if i == 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func normalizeSQLOutputFormat(output string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(output)) {
	case "", "csv", "text":
		return "csv", nil
	case "json":
		return "json", nil
	case "nd-json", "ndjson":
		return "ndjson", nil
	default:
		return "", fmt.Errorf("invalid --output %q; use csv, json, or nd-json", output)
	}
}

func printSQLRows(rows json.RawMessage, format string, stdout io.Writer) int {
	if len(rows) == 0 || string(rows) == "null" {
		return 0
	}
	if format == "json" {
		if pretty, err := prettyJSON(rows); err == nil {
			fmt.Fprintln(stdout, pretty)
			return 0
		}
		fmt.Fprintln(stdout, string(rows))
		return 0
	}
	var text string
	if err := json.Unmarshal(rows, &text); err != nil {
		fmt.Fprintln(stdout, string(rows))
		return 0
	}
	fmt.Fprintln(stdout, text)
	return 0
}

type resolvedConfig struct {
	baseURL    string
	clientName string
	token      string
}

func resolveConfig(flagBase, flagClient, flagToken string, getenv func(string) string) (resolvedConfig, error) {
	// Config file lookup is best-effort — a missing or corrupt file should
	// not stop a fully-flagged or fully-env'd invocation from working.
	// Resolve transparently falls back to the legacy pdw-cli config path.
	var fileCfg cliconfig.Config
	if loaded, _, rerr := cliconfig.Resolve(getenv); rerr == nil {
		fileCfg = loaded
	}
	rc := resolvedConfig{
		baseURL:    firstNonEmpty(flagBase, getenv("PDW_API_URL"), fileCfg.BaseURL),
		clientName: firstNonEmpty(flagClient, getenv("PDW_CLIENT_NAME"), fileCfg.ClientName, "pdw"),
		token:      firstNonEmpty(flagToken, getenv("PDW_SECRET_TOKEN"), fileCfg.Token),
	}
	var missing []string
	if rc.baseURL == "" {
		missing = append(missing, "warehouse URL (--base-url, PDW_API_URL, or `pdw login`)")
	}
	if rc.token == "" {
		missing = append(missing, "bearer token (--token, PDW_SECRET_TOKEN, or `pdw login`)")
	}
	if len(missing) > 0 {
		return rc, fmt.Errorf("not configured: %s", strings.Join(missing, "; "))
	}
	return rc, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func runList(client *cliclient.Client, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	asJSON := fs.Bool("json", false, "emit the tool list as a JSON array")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usage)
			return 0
		}
		fmt.Fprintln(stderr, "pdw list:", err)
		return 2
	}
	if fs.NArg() > 1 {
		fmt.Fprintln(stderr, "pdw list: unexpected positional arguments")
		return 2
	}
	filter := ""
	if fs.NArg() == 1 {
		filter = strings.TrimSpace(fs.Arg(0))
	}
	catalog, err := client.Catalog(context.Background())
	if err != nil {
		fmt.Fprintln(stderr, "pdw list:", err)
		return 1
	}
	tools := catalog.Tools
	if filter != "" {
		tools = filterToolsByPrefix(tools, filter)
	}
	var toolless []cliclient.ToollessConnection
	for _, c := range catalog.Toolless {
		if strings.HasPrefix(c.Name+"__", strings.TrimSuffix(strings.ToLower(filter), "*")) {
			toolless = append(toolless, c)
		}
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(tools); err != nil {
			fmt.Fprintln(stderr, "pdw list:", err)
			return 1
		}
		for _, c := range toolless {
			fmt.Fprintln(stderr, "pdw list:", c.Message)
		}
		return 0
	}
	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tTITLE\tDESCRIPTION")
	for _, t := range tools {
		fmt.Fprintf(tw, "%s\t%s\t%s\n", t.Name, t.Title, firstLine(t.Description))
	}
	for _, c := range toolless {
		fmt.Fprintf(tw, "%s\t(no tools)\t%s\n", c.Name, firstLine(c.Message))
	}
	tw.Flush()
	return 0
}

func runDescribe(client *cliclient.Client, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "pdw describe: tool name is required")
		return 2
	}
	if len(args) > 1 {
		fmt.Fprintln(stderr, "pdw describe: unexpected extra arguments")
		return 2
	}
	name := args[0]
	if name == "query" {
		fmt.Fprintln(stdout, "query is MCP-only; use `pdw sql [-q QUESTION] SQL` on the CLI.")
		return 0
	}
	if name == "readme" {
		fmt.Fprintln(stdout, "readme is MCP-only; the CLI renders the same guide with `pdw readme [topic]`.")
		return 0
	}
	if name == "connections" {
		fmt.Fprintln(stdout, "connections is MCP-only; use `pdw list [connection]` to list connected tools and `pdw describe <connection>` or `pdw describe <connection>__<tool>` for arguments.")
		return 0
	}
	catalog, err := client.Catalog(context.Background())
	if err != nil {
		fmt.Fprintln(stderr, "pdw describe:", err)
		return 1
	}
	tools := catalog.Tools
	for _, t := range tools {
		if t.Name == name {
			fmt.Fprintf(stdout, "name: %s\ntitle: %s\n\ndescription:\n%s\n\ninput_schema:\n", t.Name, t.Title, t.Description)
			pretty, perr := prettyJSON(t.InputSchema)
			if perr != nil {
				fmt.Fprintln(stdout, string(t.InputSchema))
			} else {
				fmt.Fprintln(stdout, pretty)
			}
			if !strings.Contains(t.Name, "__") {
				fmt.Fprintln(stdout, "\nOutput: a plain JSON object (no MCP content array); --output text prints it")
			}
			return 0
		}
	}
	if connTools := connectionToolsForDescribe(tools, name); len(connTools) > 0 {
		tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "TOOL\tARGS\tDESCRIPTION")
		for _, t := range connTools {
			fmt.Fprintf(tw, "%s\t%s\t%s\n", t.Name, formatToolArgSummary(t.InputSchema), firstLine(t.Description))
		}
		tw.Flush()
		fmt.Fprintln(stdout, "\nRun `pdw describe <tool>` for full input_schema.")
		return 0
	}
	fmt.Fprintf(stderr, "pdw describe: no tool named %q; %s\n", name, unknownToolHint(name, catalog))
	return 1
}

// filterToolsByPrefix filters tools by a connection name, prefix, or
// `<prefix>__*` glob. When an exact `<filter>__` connection namespace exists
// and the caller gave a bare name, only that connection's tools are returned.
func filterToolsByPrefix(tools []cliclient.ToolInfo, raw string) []cliclient.ToolInfo {
	lowered := strings.ToLower(strings.TrimSpace(raw))
	prefix := strings.TrimSuffix(lowered, "*")
	if !strings.Contains(lowered, "*") && !strings.Contains(lowered, "__") {
		connPrefix := lowered + "__"
		var exact []cliclient.ToolInfo
		for _, t := range tools {
			name := strings.ToLower(t.Name)
			if name == lowered || strings.HasPrefix(name, connPrefix) {
				exact = append(exact, t)
			}
		}
		if len(exact) > 0 {
			return exact
		}
	}
	var matched []cliclient.ToolInfo
	for _, t := range tools {
		if strings.HasPrefix(strings.ToLower(t.Name), prefix) {
			matched = append(matched, t)
		}
	}
	return matched
}

// connectionToolsForDescribe returns all tools belonging to a connection when
// the caller passed `<connection>`, `<connection>__`, or `<connection>__*`.
func connectionToolsForDescribe(tools []cliclient.ToolInfo, raw string) []cliclient.ToolInfo {
	conn := strings.ToLower(strings.TrimSpace(raw))
	conn = strings.TrimSuffix(conn, "*")
	conn = strings.TrimSuffix(conn, "__")
	if conn == "" || strings.Contains(conn, "__") {
		return nil
	}
	prefix := conn + "__"
	var matched []cliclient.ToolInfo
	for _, t := range tools {
		if strings.HasPrefix(strings.ToLower(t.Name), prefix) {
			matched = append(matched, t)
		}
	}
	return matched
}

func formatToolArgSummary(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "(no args)"
	}
	var schema struct {
		Properties map[string]json.RawMessage `json:"properties"`
		Required   []string                   `json:"required"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil || len(schema.Properties) == 0 {
		return "(no args)"
	}
	reqSet := make(map[string]bool, len(schema.Required))
	var req, opt []string
	for _, r := range schema.Required {
		reqSet[r] = true
		req = append(req, r)
	}
	slices.Sort(req)
	for name := range schema.Properties {
		if !reqSet[name] {
			opt = append(opt, name)
		}
	}
	slices.Sort(opt)
	var parts []string
	if len(req) > 0 {
		parts = append(parts, "req: "+strings.Join(req, ","))
	}
	if len(opt) > 0 {
		parts = append(parts, "opt: "+strings.Join(opt, ","))
	}
	if len(parts) == 0 {
		return "(no args)"
	}
	return strings.Join(parts, "; ")
}

// unknownToolHint answers a tool name that does not exist with the names that
// do. A warehouse relation or timeline function is pointed at the command that
// describes it; a name under a known connection lists that connection's tools
// nearest first, because the guessed verb (skill_create, run_query,
// list_records) is rarely within a typo of the real one; anything else gets
// the closest tool overall. A connection that has no tools says so and why:
// naming the others would read as if it did not exist.
func unknownToolHint(name string, catalog cliclient.Catalog) string {
	tools := catalog.Tools
	lowered := strings.ToLower(strings.TrimSpace(name))
	for _, c := range catalog.Toolless {
		if lowered == c.Name || strings.HasPrefix(lowered, c.Name+"__") {
			return c.Message
		}
	}
	switch lowered {
	case "timeline.context", "timeline_context", "context":
		return "a search hit's conversation is `pdw context '<ref>'`"
	}
	connection, verb, namespaced := strings.Cut(lowered, "__")
	if !namespaced && (strings.Contains(lowered, ".") || isWarehouseSchemaName(lowered)) {
		return "describe is for tools; a relation's columns are `pdw columns <schema.table>` and the relation list is `pdw schema`"
	}
	if namespaced {
		if hint := connectionToolsHint(connection, verb, tools); hint != "" {
			return hint
		}
		if real := nearestConnection(connection, tools); real != "" {
			return "there is no " + connection + " connection; " + connectionToolsHint(real, verb, tools)
		}
		if names := connectionNames(tools); len(names) > 0 {
			return "there is no " + connection + " connection; the connections are " + strings.Join(names, ", ") + " (`pdw list` lists every tool)"
		}
	}
	best, bestDistance := "", 4
	for _, t := range tools {
		if d := levenshtein(lowered, strings.ToLower(t.Name)); d < bestDistance {
			best, bestDistance = t.Name, d
		}
	}
	if best != "" {
		return fmt.Sprintf("did you mean %q? (`pdw list` lists every tool)", best)
	}
	return "`pdw list` lists every tool"
}

// connectionToolsHint lists one connection's tools nearest verb first, or ""
// when the connection has none.
func connectionToolsHint(connection, verb string, tools []cliclient.ToolInfo) string {
	type candidate struct {
		name     string
		distance int
	}
	var siblings []candidate
	for _, t := range tools {
		tc, tv, ok := strings.Cut(strings.ToLower(t.Name), "__")
		if ok && tc == connection {
			distance := levenshtein(verb, tv)
			if strings.Contains(tv, verb) || strings.Contains(verb, tv) {
				distance = 0
			}
			siblings = append(siblings, candidate{t.Name, distance})
		}
	}
	if len(siblings) == 0 {
		return ""
	}
	sort.SliceStable(siblings, func(i, j int) bool {
		if siblings[i].distance != siblings[j].distance {
			return siblings[i].distance < siblings[j].distance
		}
		return siblings[i].name < siblings[j].name
	})
	names := make([]string, 0, len(siblings))
	for _, c := range siblings {
		names = append(names, c.name)
	}
	return "the " + connection + " connection's tools, nearest first: " + strings.Join(names, ", ")
}

// connectionNames is the sorted set of connection prefixes in the listing.
func connectionNames(tools []cliclient.ToolInfo) []string {
	seen := map[string]bool{}
	var names []string
	for _, t := range tools {
		if c, _, ok := strings.Cut(strings.ToLower(t.Name), "__"); ok && !seen[c] {
			seen[c] = true
			names = append(names, c)
		}
	}
	sort.Strings(names)
	return names
}

// nearestConnection resolves a misremembered connection name (zrl-bot,
// hcdw, hack_club_warehouse) to the one real connection it most plausibly
// means: a prefix or substring of it, its initials, or a near-typo. It
// answers "" when no connection, or more than one, fits.
func nearestConnection(guess string, tools []cliclient.ToolInfo) string {
	guess = strings.ReplaceAll(guess, "-", "_")
	var matches []string
	for _, c := range connectionNames(tools) {
		initials := ""
		for _, part := range strings.Split(c, "_") {
			if part != "" {
				initials += part[:1]
			}
		}
		if strings.Contains(c, guess) || guess == initials || levenshtein(guess, c) <= 2 {
			matches = append(matches, c)
		}
	}
	if len(matches) != 1 {
		return ""
	}
	return matches[0]
}

// isWarehouseSchemaName reports whether name is a warehouse schema or layer
// prefix rather than a tool: base_gmail, marts_finance, timeline, gmail.
func isWarehouseSchemaName(name string) bool {
	for _, prefix := range []string{"base_", "derived_", "marts_"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	if name == "timeline" || name == "ops" {
		return true
	}
	for _, schema := range warehouse.QueryableSchemas() {
		for _, prefix := range []string{"base_", "derived_", "marts_"} {
			if strings.TrimPrefix(schema, prefix) == name {
				return true
			}
		}
	}
	return false
}

// callFenceRedirect answers `pdw call <tool>` for a tool that has a
// first-class command (C9: one way to do each thing) and reports whether it
// did. It runs before any --help handling, in run and in runCall, so
// `pdw call query --help` gets the redirect rather than the global usage.
func callFenceRedirect(name string, stderr io.Writer) bool {
	if name == "run" {
		fmt.Fprintln(stderr, "pdw call: compose reads with `pdw run script.js` or `pdw run -` instead")
		return true
	}
	// There is exactly one supported way to run SQL: the `sql` command. The
	// CLI/HTTP tool is named sql and the MCP tool is named query, so callers
	// arrive here under either name. Redirect both to the single path instead
	// of accepting a second, quoting-prone JSON route through `call`.
	if name == "sql" || name == "query" {
		fmt.Fprintln(stderr, "pdw call: run SQL with the dedicated `sql` command, not `call`:")
		fmt.Fprintln(stderr, "  pdw sql -q '<question>' '<sql>'")
		fmt.Fprintln(stderr, "  pdw sql -q '<question>' --file query.sql   # SQL from a file")
		fmt.Fprintln(stderr, "  pdw sql -q '<question>' < query.sql        # SQL from stdin")
		fmt.Fprintln(stderr, "This avoids JSON/shell quoting; `call` is only for non-SQL tools.")
		return true
	}
	// schema_overview and describe_table have first-class commands that render
	// their CSV as readable text; reaching them through `call` returns the same
	// answer as raw JSON, so it is a second path to a worse result.
	if redirect, ok := callToolRedirects[name]; ok {
		fmt.Fprintf(stderr, "pdw call: %s does not go through `call`:\n", name)
		fmt.Fprintf(stderr, "  %s\n", redirect)
		return true
	}
	if name == "search" {
		fmt.Fprintln(stderr, "pdw call: use the first-class search command instead of JSON:")
		fmt.Fprintln(stderr, "  pdw search '<terms>'")
		fmt.Fprintln(stderr, "  pdw search --source gmail,slack --since 2026-08-01 '<terms>'")
		fmt.Fprintln(stderr, "  pdw search --mode exact --output json '<literal>'")
		return true
	}
	return false
}

func runCall(client *cliclient.Client, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if hasHelpArg(args) {
		fmt.Fprint(stdout, usage)
		return 0
	}
	name, rest, err := extractToolName(args)
	if err != nil {
		fmt.Fprintln(stderr, "pdw call:", err)
		return 2
	}
	if callFenceRedirect(name, stderr) {
		return 2
	}
	fs := flag.NewFlagSet("call", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	data := fs.String("data", "", "inline JSON request body")
	output := fs.String("output", "json", "json, text, or structured")
	save := fs.String("save", "", "get_object only: download to PATH, verify sha256, and convert HEIC to .png/.jpg")
	// Accept the flag names agents commonly reach for as aliases instead of
	// failing hard at parse time.
	dataArgs := fs.String("args", "", "alias for --data")
	dataInput := fs.String("input", "", "alias for --data")
	dataJSON := fs.String("json", "", "alias for --data")
	if err := fs.Parse(rest); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usage)
			return 0
		}
		fmt.Fprintln(stderr, "pdw call:", err)
		return 2
	}
	if extra := fs.Args(); len(extra) > 0 {
		if looksLikeKeyValue(extra) {
			fmt.Fprintln(stderr, "pdw call: pass tool input as JSON via --data '{\"key\":\"value\"}' or on stdin, not key=value arguments")
			return 2
		}
		fmt.Fprintln(stderr, "pdw call: unexpected extra arguments")
		return 2
	}

	if *output != "json" && *output != "text" && *output != "structured" {
		fmt.Fprintln(stderr, "pdw call: --output must be json, text, or structured")
		return 2
	}
	inline := firstNonEmpty(*data, *dataArgs, *dataInput, *dataJSON)
	inline, err = resolveAtData(inline, stdin)
	if err != nil {
		fmt.Fprintln(stderr, "pdw call:", err)
		return 2
	}
	input, err := loadCallInput(inline, stdin)
	if err != nil {
		fmt.Fprintln(stderr, "pdw call:", err)
		return 2
	}
	if *save != "" && name != "get_object" {
		fmt.Fprintln(stderr, "pdw call: --save is only supported with get_object")
		return 2
	}
	if name == "get_object" && hasJSONField(input, "ref") {
		fmt.Fprintln(stderr, "pdw call: get_object takes a stored file's storage_file_id (a row's storage_* column, or a Slack F… file id), not a search hit's ref. To "+readHitRedirect)
		return 2
	}
	out, err := client.CallTool(context.Background(), name, input)
	if err != nil {
		var apiErr *cliclient.APIError
		if errors.As(err, &apiErr) {
			if apiErr.Code == "tool_not_found" {
				if catalog, listErr := client.Catalog(context.Background()); listErr == nil {
					fmt.Fprintf(stderr, "pdw call: %s (http %d): %s; %s\n", apiErr.Code, apiErr.Status, apiErr.Message, unknownToolHint(name, catalog))
					return 1
				}
			}
			fmt.Fprintf(stderr, "pdw call: %s (http %d): %s\n", apiErr.Code, apiErr.Status, apiErr.Message)
			if apiErr.Code == "invalid_input" {
				fmt.Fprintf(stderr, "Check the exact input schema with: pdw describe %s\n", name)
			}
			return 1
		}
		fmt.Fprintln(stderr, "pdw call:", err)
		return 1
	}
	var result struct {
		IsError bool `json:"isError"`
	}
	_ = json.Unmarshal(out, &result)
	if result.IsError {
		// Keep the complete error envelope even when a projection was requested.
		// Upstream errors can carry non-text content and structured diagnostics.
		destination := stderr
		if *output == "json" {
			destination = stdout
		}
		printCallJSON(destination, out)
		if *output == "json" {
			return 1
		}
		fmt.Fprintf(stderr, "pdw call: upstream tool reported isError=true.\n")
		// An argument error is answered with the schema here and now: in two
		// real sessions `'schema_name' is a required property` came back
		// seven times while the agent guessed `schema`, then `table`, then
		// `schema_name` with `table`, each guess a round trip.
		if looksLikeArgumentError(string(out)) {
			if schema := toolInputSchema(client, name); schema != "" {
				fmt.Fprintf(stderr, "Input schema for %s:\n%s\n", name, schema)
				return 1
			}
			fmt.Fprintf(stderr, "For argument errors, check the exact input schema with: pdw describe %s\n", name)
		}
		return 1
	}
	// The HTTP tool API returns domain-level errors as 200 with data so it can
	// preserve partial-result semantics and match MCP. A top-level error string,
	// however, means this individual call failed. Reflect that in the process
	// exit status instead of making shell agents treat an error-shaped response
	// as success (notably search statement timeouts).
	if message := topLevelToolError(out); message != "" {
		fmt.Fprintln(stderr, "pdw call:", message)
		return 1
	}
	if *save != "" {
		return saveGetObjectResponse(out, *save, stdout, stderr)
	}
	if err := renderCallOutput(out, *output, stdout, stderr); err != nil {
		fmt.Fprintf(stderr, "pdw call: %s. The upstream call already executed; do not repeat a write just to change output format. Raw result follows:\n", err)
		printCallJSON(stderr, out)
		return 1
	}
	if *output != "json" {
		printCallReminder(out, *output, stdout, stderr)
	}
	return 0
}

// argumentErrorRe recognises the validation wording MCP servers use.
var argumentErrorRe = regexp.MustCompile(`(?i)required property|validation error|invalid (argument|input|param)|unknown (argument|field|param)|missing (argument|field|param)|must be (a|an) `)

func looksLikeArgumentError(envelope string) bool { return argumentErrorRe.MatchString(envelope) }

// toolInputSchema returns a tool's input schema, compact, or "" when the
// listing is unavailable.
func toolInputSchema(client *cliclient.Client, name string) string {
	tools, err := client.ListTools(context.Background())
	if err != nil {
		return ""
	}
	for _, t := range tools {
		if t.Name == name {
			var buf bytes.Buffer
			if json.Compact(&buf, t.InputSchema) != nil {
				return string(t.InputSchema)
			}
			return buf.String()
		}
	}
	return ""
}

func printCallJSON(w io.Writer, raw json.RawMessage) {
	pretty, err := prettyJSON(raw)
	if err != nil {
		pretty = string(raw)
	}
	fmt.Fprintln(w, pretty)
}

func renderCallOutput(raw json.RawMessage, format string, stdout, stderr io.Writer) error {
	if format == "json" {
		printCallJSON(stdout, raw)
		return nil
	}
	var result map[string]json.RawMessage
	if err := json.Unmarshal(raw, &result); err != nil {
		return fmt.Errorf("--output %s requires an MCP result object", format)
	}
	if format == "structured" {
		value, ok := result["structuredContent"]
		if _, isMCP := result["content"]; !ok && !isMCP {
			// A built-in tool answers with a plain object rather than an MCP
			// result; that object is already the structured answer.
			printCallJSON(stdout, raw)
			return nil
		}
		if !ok || string(value) == "null" {
			return fmt.Errorf("result has no structuredContent; use --output json")
		}
		printCallJSON(stdout, value)
		return nil
	}
	var content []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		Resource *struct {
			Text *string `json:"text"`
		} `json:"resource"`
	}
	value, ok := result["content"]
	if !ok || string(value) == "null" || json.Unmarshal(value, &content) != nil {
		// A built-in tool answers with a plain object, not an MCP content
		// array. The text projection of that is the object itself, compact;
		// erroring here used to print an error AND the raw pretty JSON.
		var buf bytes.Buffer
		if err := json.Compact(&buf, raw); err != nil {
			return fmt.Errorf("result has no valid MCP content array; use --output json")
		}
		fmt.Fprintln(stdout, buf.String())
		return nil
	}
	skipped := 0
	for _, block := range content {
		switch {
		case block.Type == "text":
			fmt.Fprintln(stdout, block.Text)
		case block.Type == "resource" && block.Resource != nil && block.Resource.Text != nil:
			// An embedded text resource (the skills connection's skill_file
			// answers this way) is text; only a blob resource is not.
			fmt.Fprintln(stdout, *block.Resource.Text)
		default:
			skipped++
		}
	}
	if skipped > 0 {
		fmt.Fprintf(stderr, "pdw call: --output text omitted %d non-text content block(s); use --output json to retain all content. Do not repeat a write just to change output format.\n", skipped)
	}
	return nil
}

func topLevelToolError(raw json.RawMessage) string {
	var envelope struct {
		Error json.RawMessage `json:"error"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &envelope) != nil || len(envelope.Error) == 0 {
		return ""
	}
	var message string
	if json.Unmarshal(envelope.Error, &message) == nil {
		return strings.TrimSpace(message)
	}
	return ""
}

// hasJSONField reports whether input is a JSON object carrying key.
func hasJSONField(input json.RawMessage, key string) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(input, &fields) != nil {
		return false
	}
	_, ok := fields[key]
	return ok
}

// resolveAtData expands curl-style `--data @path` (read the file) and
// `--data @-` (read stdin). Inline JSON never starts with "@", so the forms
// cannot be confused. Agents reach for this shorthand first; rejecting it
// cost 17 retries in the week to 2026-10-12, and Zach approved it 2026-10-13.
func resolveAtData(data string, stdin io.Reader) (string, error) {
	trimmed := strings.TrimSpace(data)
	if !strings.HasPrefix(trimmed, "@") {
		return data, nil
	}
	path := strings.TrimPrefix(trimmed, "@")
	var buf []byte
	var err error
	switch path {
	case "":
		return "", fmt.Errorf("--data @ needs a file path (--data @input.json) or @- for stdin")
	case "-":
		buf, err = io.ReadAll(stdin)
		if err != nil {
			return "", fmt.Errorf("read stdin: %w", err)
		}
	default:
		buf, err = os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read --data file: %w", err)
		}
	}
	if strings.TrimSpace(string(buf)) == "" {
		return "", fmt.Errorf("--data %s is empty", trimmed)
	}
	return string(buf), nil
}

func loadCallInput(data string, stdin io.Reader) (json.RawMessage, error) {
	raw := strings.TrimSpace(data)
	if raw == "" {
		buf, err := io.ReadAll(stdin)
		if err != nil {
			return nil, fmt.Errorf("read stdin: %w", err)
		}
		raw = strings.TrimSpace(string(buf))
	}
	if raw == "" {
		return nil, nil
	}
	if !json.Valid([]byte(raw)) {
		return nil, fmt.Errorf("invalid JSON input")
	}
	return json.RawMessage(raw), nil
}

func prettyJSON(raw json.RawMessage) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}
	var buf bytes.Buffer
	if err := json.Indent(&buf, raw, "", "  "); err != nil {
		return "", err
	}
	return buf.String(), nil
}

// extractToolName pulls the tool name out of the call args while leaving
// flag arguments (which may appear before or after it) intact. This lets
// `call query --data '{}'` and `call --data '{}' query` both work.
func extractToolName(args []string) (string, []string, error) {
	for i, a := range args {
		if a == "--" {
			break
		}
		if strings.HasPrefix(a, "-") {
			continue
		}
		// Skip the value of the previous flag if it was the separated form
		// (e.g. --data {json}). The flag pkg accepts both --flag=val and
		// --flag val, so detect the latter by looking back.
		if i > 0 && strings.HasPrefix(args[i-1], "-") && !strings.Contains(args[i-1], "=") {
			continue
		}
		rest := append([]string{}, args[:i]...)
		rest = append(rest, args[i+1:]...)
		return a, rest, nil
	}
	return "", nil, fmt.Errorf("tool name is required")
}

func firstLine(s string) string {
	if i := strings.IndexAny(s, "\r\n"); i >= 0 {
		return s[:i]
	}
	return s
}

// commandRedirects answer a command name that does not exist with the one that
// does, in a single line. A key is spelled with underscores and matches the
// hyphenated form too. Most are server-side TOOL names an agent typed as a
// command: `pdw query` and `pdw schema_overview` were both observed in
// real sessions, and both got "unknown command" plus a ~100-line help dump.
var commandRedirects = map[string]string{
	"guide":           "read the agent guide with `pdw readme [topic]`",
	"docs":            "read the agent guide with `pdw readme [topic]`",
	"manual":          "read the agent guide with `pdw readme [topic]`",
	"query":           "run SQL with `pdw sql -q '<question>' '<sql>'`",
	"sql_query":       "run SQL with `pdw sql -q '<question>' '<sql>'`",
	"schema_overview": "print the warehouse schema with `pdw schema`",
	"describe_table":  "list one relation's columns with `pdw columns <table>`",
	"tools":           "list the server's tools with `pdw list [connection]` and inspect one with `pdw describe <connection>__<tool>`",
	// `pdw info <conn>__<tool>` / `pdw tool <conn>__<tool>`: a connected
	// tool's arguments, in the week to 2026-12-02.
	"info": describeToolRedirect,
	"tool": describeToolRedirect,
	// Skills are a connection's tools, not a command.
	"skills": skillsRedirect,
	"skill":  skillsRedirect,
	"status": checkSetupRedirect,
	"doctor": checkSetupRedirect,
	"whoami": checkSetupRedirect,
	// `pdw tables` / `pdw schemas` / `pdw ls`: the top invented commands in the
	// week to 2026-11-30, each answered with the whole usage text.
	"tables":  listRelationsRedirect,
	"schemas": listRelationsRedirect,
	"ls":      listRelationsRedirect,
	"auth":    "save the warehouse URL and token with `pdw login`; `pdw config show` prints the resolved configuration",
	"start":   "read the agent guide with `pdw readme` (a bare `pdw` prints it too)",
	// `pdw connections` (the MCP tool's name): four sessions in the week to
	// 2026-10-12, each followed by a ~100-line usage dump.
	"connections":     "the CLI lists every connected upstream tool with `pdw list` (`pdw describe <connection>__<tool>` for its arguments) and calls one with `pdw call <connection>__<tool> --data '<json>'`",
	"connection_call": "call a connected upstream tool with `pdw call <connection>__<tool> --data '<json>'`",
	// `pdw mutation`: reviewed writes are proposed through the server tools.
	"mutation": mutationRedirect,
	"mutate":   mutationRedirect,
	// `pdw get <ref>` and `pdw get-object <ref>`: five sessions in the fortnight
	// to 2026-10-10 wanted a hit's whole record and got the global usage.
	"get":        readHitRedirect,
	"get_object": readHitRedirect,
	"show":       readHitRedirect,
	"fetch":      readHitRedirect,
}

// toolsFilter is the one name a guessed `pdw tools` may carry: a connection,
// one of its tools, or a prefix of either (`acme`, `acme__get`, `acme__*`).
var toolsFilter = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*\*?$`)

// toolsMeansList reports whether a guessed `pdw tools` can only mean `pdw
// list`: no argument, one name or prefix, or --json. It returns the arguments
// to run `pdw list` with and the note that names the real commands. It is the
// one guess that runs, because agents hide or filter stderr on it and never
// saw the redirect.
func toolsMeansList(name string, rest []string) (listArgs []string, note string, ok bool) {
	if name != "tools" {
		return nil, "", false
	}
	var filter string
	for _, arg := range rest {
		switch {
		case arg == "--json":
			// `pdw list` takes its flag before the name.
			listArgs = []string{"--json"}
		case filter == "" && toolsFilter.MatchString(arg):
			filter = arg
		default:
			return nil, "", false
		}
	}
	describe := "<connection>__<tool>"
	if filter != "" {
		listArgs = append(listArgs, filter)
		// A bare prefix (`acme*`) or a built-in tool (`search`) names no connection.
		connection, _, inside := strings.Cut(filter, "__")
		if inside || (!strings.HasSuffix(filter, "*") && !slices.Contains(knownCommands, filter)) {
			describe = connection + "__<tool>"
		}
	}
	command := strings.Join(append([]string{"pdw list"}, listArgs...), " ")
	return listArgs, fmt.Sprintf("ran `%s` (`pdw describe %s` shows one tool's arguments)", command, describe), true
}

func commandRedirectMessage(name string) (string, bool) {
	redirect, ok := commandRedirects[strings.ReplaceAll(name, "-", "_")]
	return redirect, ok
}

const (
	describeToolRedirect  = "a tool's arguments are `pdw describe <tool>` (`pdw list` names every tool), a relation's columns `pdw columns <schema.relation>`"
	listRelationsRedirect = "list relations with `pdw schema [schema|layer prefix]` (e.g. `pdw schema marts_`) and one relation's columns with `pdw columns <schema.table>`"
	skillsRedirect        = "find a skill with `pdw call skills__skill_search --output text --data '{\"query\":\"<2-4 keywords>\"}'` and read it with `pdw call skills__skill_read --output text --data '{\"name\":\"<name>\",\"format\":\"markdown\"}'`"
	checkSetupRedirect    = "`pdw config show` prints the URL and login in use, `pdw version` the build; for each source's freshness read `pdw columns marts_ops.pipeline_health`, then `pdw sql 'SELECT pipeline, status FROM marts_ops.pipeline_health'`"
	mutationRedirect      = "reviewed writes go through `pdw call propose_mutation_help --data '{\"type\":\"<provider.op>\"}'` then `pdw call propose_mutation`; `pdw readme mutations` is the guide (`pdw mutations` runs the local Apple workers)"
)

const readHitRedirect = "read a search hit's conversation with `pdw context '<ref>'`, and its whole text with " +
	"`pdw context '<ref>' --full -b 0 -a 0`. Its whole source row is the `sql:` line `pdw search` prints under the hit " +
	"(a ready statement built from the event's source_table + source_pk; source_table is a catalog id, not a relation). " +
	"A stored file's bytes (attachment, recording, Drive file, Slack F… id) are `pdw call get_object --data '{\"storage_file_id\":\"…\"}'`"

// callToolRedirects are the tools `call` refuses, because each already has a
// first-class command whose output is readable rather than raw JSON.
var callToolRedirects = map[string]string{
	"readme":          "pdw readme [topic]",
	"context":         "pdw context '<ref>' [--before N] [--after N]",
	"schema_overview": "pdw schema",
	"describe_table":  "pdw columns <table>",
	// MCP-only tools and timeline functions spelled as connection tools, each
	// tried in real sessions in the week to 2026-10-12.
	"connections":                 "pdw list (every connected upstream tool; `pdw describe <connection>__<tool>` for one)",
	"connection_call":             "pdw call <connection>__<tool> --data '<json>'",
	"timeline__search_text":       "pdw search '<terms>'",
	"timeline__search_text_exact": "pdw search --mode exact '<literal>'",
	"timeline__search_hybrid":     "pdw search '<terms>'",
	"timeline__context":           "pdw context '<ref>'",
}

// isVersionFlag reports whether a root-level version flag (--version,
// -version, -v) appears before a "--" terminator. The root FlagSet does not
// declare it, so it surfaces as a parse error; this is what turns that error
// into the version command instead of a refusal.
func isVersionFlag(args []string) bool {
	for _, arg := range args {
		if arg == "--" {
			return false
		}
		if !strings.HasPrefix(arg, "-") {
			continue
		}
		switch strings.ToLower(strings.TrimLeft(arg, "-")) {
		case "version", "v":
			return true
		}
	}
	return false
}

// commandHelp is the help of the API commands that carry their own; the rest
// are answered by the global usage. (The local commands -- ingest, chatgpt,
// slack, ... -- are dispatched before the help check and print their own.)
var commandHelp = map[string]string{
	"search":         searchUsage,
	"context":        contextUsage,
	"token":          tokenUsage,
	"approval-token": approvalTokenUsage,
	"notifications":  notificationsUsage,
	"feed":           feedUsage,
}

// hasHelpArg reports whether a help flag appears before a "--" terminator.
func hasHelpArg(args []string) bool {
	for _, a := range args {
		if a == "--" {
			return false
		}
		if a == "-h" || a == "--help" || a == "-help" {
			return true
		}
	}
	return false
}

// looksLikeKeyValue reports whether any leftover positional arg looks like a
// shell-style key=value pair, which agents sometimes pass to `call` instead of
// a JSON body.
func looksLikeKeyValue(args []string) bool {
	for _, a := range args {
		if i := strings.IndexByte(a, '='); i > 0 {
			return true
		}
	}
	return false
}

// suggestTool returns the closest existing tool name to want, or "" if none is
// close enough to be worth suggesting.
func levenshtein(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur := make([]int, len(rb)+1)
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = min3(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev = cur
	}
	return prev[len(rb)]
}

func min3(a, b, c int) int {
	if b < a {
		a = b
	}
	if c < a {
		a = c
	}
	return a
}
