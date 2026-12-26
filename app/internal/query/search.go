package query

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/zachlatta/personal-data-warehouse/app/internal/logsafe"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
	"golang.org/x/sync/errgroup"
)

// Search modes. Hybrid is the default: semantic+keyword retrieval through the
// timeline.search_hybrid_* helpers, falling back to the keyword path whenever
// embeddings or those SQL functions are unavailable so the tool always answers.
const (
	SearchModeHybrid  = "hybrid"
	SearchModeKeyword = "keyword"
	SearchModeExact   = "exact"
)

// Twenty keeps the default MCP response small enough for an agent to inspect
// in full. Callers doing recall work can still request up to the SQL-side cap.
// The earlier default of 50 routinely produced tens of thousands of output
// tokens, so agents piped the response through ad-hoc Python or `head` and lost
// the metadata and lower-ranked hits anyway.
// 10 since 2026-09-22: on MCP a 20-hit page ran 14-63 KB and one real
// search was refused by the client at 79,804 characters.
const searchDefaultMaxResults = 10

const (
	searchHitGuidance = "For an email, chat/channel, or agent-turn hit, read the conversation " +
		"around it with timeline.context(ref, 5, 5) — a Gmail hit returns its thread, a Slack hit " +
		"its thread or channel, a message its chat. For a hit's whole authoritative row run its drill_sql " +
		"verbatim (source_table is a catalog id, not a relation name, so do not build that query by hand); " +
		"raise max_results explicitly only when you need more recall."
	searchEmptyGuidance = "No hits is not proof of absence. Retry once with FEWER, more distinctive " +
		"words -- a name, an id, a product, an amount, a subject-line phrase -- rather than more of " +
		"them; use mode exact for an identifier or literal phrase, widen sources/since if scoped, " +
		"or raise max_results for more recall. Do not fall back to ILIKE over raw body columns."
)

// SearchUnscopedGuidance follows a search that ran without priorities and
// found something: the next call copies this one's shape, so the response
// names the scope C3 asks for. Exported so the CLI, which says the same thing
// on its Scope line, can drop exactly this sentence.
var SearchUnscopedGuidance = "This search ran over all tiers (no priorities). For the next one, pass " +
	"priorities [\"" + strings.Join(warehouse.TimelineAttentionPriorities(), "\",\"") + "\"] for attention or correspondence, or [\"" +
	strings.Join(warehouse.TimelineAgentWorkPriorities(), "\",\"") + "\"] " +
	"for prior agent work; omit them only when every tier matters."

// searchPhrasingHint is advice for the caller's NEXT search, not an error. The
// caller here is itself a language model, which is why query rewriting lives in
// guidance rather than in another model inside the search path: it costs
// nothing and needs no new dependency.
//
// It is worth saying. On the labeled benchmark (re-measured 2026-08-27, 68
// cases, hybrid), sentence-shaped queries score MRR 0.29 where term bags score
// 0.42 and bare identifiers 0.68, and rewording the nine questions that
// returned nothing useful -- as the words their ANSWERING RECORD would contain
// rather than the words of the question -- recovered five of them, from nothing
// in the top 50 to ranks 10, 10, 12, 15 and 48.
const searchPhrasingHint = "This query reads like a sentence. Retrieval here is measurably better " +
	"when a query is the FEW most distinctive words the ANSWERING RECORD would contain rather than " +
	"the words of the question: \"how long our money lasts\" finds nothing, \"runway burn rate months " +
	"of cash remaining\" finds it. If the results below miss, re-issue with a short anchor in the " +
	"record's own vocabulary (a name, an id, a product, an amount, an email's subject line, the " +
	"phrase a person would actually have typed)."

// searchLongBagHint fires on a long query that carries no anchor at all -- no
// capitalized name, no number, no identifier punctuation. Measured on the
// labeled set 2026-08-27, adding generic words to a distinctive anchor HURTS:
// "Zorbin Hall" ranks #1 and "Casey Zorbin Hall cancelled postponed weather" is
// not in the top 50; "Quorvel Tunic" #5 against "store credit issued for
// a returned shirt Quorvel" #41. Each generic term dilutes both the BM25
// score and the embedding neighbourhood, and rank fusion then averages the
// anchor away. The rule is deliberately crude (word count and a lexical anchor
// test) for the same reason the sentence test is: the alternative is a model
// call to classify a string.
const searchLongBagHint = "This is a long query with no distinctive anchor (no name, id, number or " +
	"identifier). Measured on the labeled benchmark, adding generic words to a distinctive term " +
	"makes retrieval WORSE, not better: \"Zorbin Hall\" ranks first while \"Casey Zorbin Hall cancelled " +
	"postponed weather\" is not in the top 50. If the results below miss, re-issue with the two to " +
	"four most distinctive words the record itself would contain, and prefer several short " +
	"searches over one long one."

// searchLongBagMinWords is the length at which an unanchored query starts to
// read as a generic bag: "vision insurance VSP EyeMed glasses member ID" is
// seven words and anchored, "startup founder venture capital book
// recommendations reading list" is eight and not.
const searchLongBagMinWords = 7

// searchAttentionHint fires when an UNSCOPED search came back mostly noise and
// background. `noise` alone is ~82% of the corpus, so leaving every tier in is
// the usual reason a search returns newsletters and orchestrator turns; the
// audit of 14 days of agent sessions found the priorities filter on 6% of
// search calls. Measured on this response, not asserted in general: the hint
// only appears when more than half of what came back is in those two tiers.
var searchAttentionHint = "Most of these hits are noise/background (bulk mail, bots, the warehouse's " +
	"own machinery). If the question is about attention or people rather than the whole corpus, " +
	"re-issue with priorities [\"" + strings.Join(warehouse.TimelineAttentionPriorities(), "\",\"") +
	"\"] to search only what a person sent or received."

// searchAttentionHintFor returns the attention hint when it applies to this
// result set, or "". A scoped call already chose its tiers; a tiny result set
// says nothing about the mix.
func searchAttentionHintFor(requested []string, rows []map[string]any) string {
	if len(requested) > 0 || len(rows) < searchAttentionHintMinRows {
		return ""
	}
	bulk := 0
	for _, row := range rows {
		switch fmt.Sprint(row["priority"]) {
		case "noise", "background":
			bulk++
		}
	}
	if bulk*2 <= len(rows) {
		return ""
	}
	return searchAttentionHint
}

const searchAttentionHintMinRows = 5

// searchSentenceWords are the function words that separate a question from a
// bag of search terms. Counting them is crude, and deliberately so: the
// alternative is another model call to classify a string. Two or more means the
// query is carrying grammar rather than search terms, which is exactly the
// shape the benchmark says retrieves worst.
var searchSentenceWords = map[string]bool{
	"a": true, "an": true, "the": true, "my": true, "our": true, "your": true, "their": true,
	"is": true, "are": true, "was": true, "were": true, "will": true, "would": true, "can": true,
	"of": true, "for": true, "with": true, "that": true, "this": true, "at": true, "on": true,
	"in": true, "to": true, "from": true, "and": true, "or": true, "by": true, "about": true,
	"how": true, "what": true, "when": true, "where": true, "why": true, "who": true, "which": true,
	"did": true, "does": true, "do": true, "should": true, "could": true, "me": true, "i": true,
}

func searchQueryIsSentence(query string) bool {
	fields := strings.Fields(strings.ToLower(query))
	if len(fields) < 5 {
		return false
	}
	sentenceWords := 0
	for _, field := range fields {
		if searchSentenceWords[strings.Trim(field, ".,!?;:'\"")] {
			sentenceWords++
		}
	}
	return sentenceWords >= 2
}

// searchHintFor returns advice for the caller, or "" when the query is already
// in the shape that retrieves well. Hinting every response is noise nobody
// reads, so the strong case gets nothing.
func searchHintFor(query string) string {
	if searchQueryIsSentence(query) {
		return searchPhrasingHint
	}
	if searchQueryIsLongUnanchoredBag(query) {
		return searchLongBagHint
	}
	return ""
}

func searchHintCodeFor(query string) string {
	if searchQueryIsSentence(query) {
		return "rephrase_sentence_query"
	}
	if searchQueryIsLongUnanchoredBag(query) {
		return "shorten_unanchored_query"
	}
	return ""
}

// searchQueryIsLongUnanchoredBag reports a query of searchLongBagMinWords or
// more words in which no word is an anchor. An anchor is a capitalized word
// past the first (a name), a word carrying a digit (an amount, a code, a
// date), or one carrying identifier punctuation (a path, a handle, a ticket).
func searchQueryIsLongUnanchoredBag(query string) bool {
	fields := strings.Fields(query)
	if len(fields) < searchLongBagMinWords {
		return false
	}
	for i, field := range fields {
		if searchWordIsAnchor(field, i == 0) {
			return false
		}
	}
	return true
}

func searchWordIsAnchor(word string, first bool) bool {
	trimmed := strings.Trim(word, ".,!?;:'\"")
	if trimmed == "" {
		return false
	}
	for _, r := range trimmed {
		if unicode.IsDigit(r) || strings.ContainsRune("#$@/_-", r) {
			return true
		}
	}
	if first {
		// A sentence-initial capital says nothing; only the acronym shape
		// ("DDP", "VSP") counts at position zero.
		return len(trimmed) > 1 && strings.ToUpper(trimmed) == trimmed
	}
	return unicode.IsUpper([]rune(trimmed)[0])
}

// ArgsRunner is the parameterized-query capability search needs: caller
// values (the query text, source tokens, since bound) ride as bind parameters
// instead of being spliced into SQL. *PostgresRunner implements it with the
// same read-only role and statement-timeout machinery every query gets.
type ArgsRunner interface {
	QueryArgs(ctx context.Context, statement string, args []any, maxRows int) (RawResult, error)
}

// searchResultColumns is the shared hit shape all three timeline search
// functions return; the explicit list keeps the tool's output stable even if
// the SQL functions grow trailing columns.
const searchResultColumns = "source, subsource, context, who, occurred_at, account, ref, text, score, title, source_table, source_pk, priority"

// The int/text[]/timestamptz casts are load-bearing: pgx binds a Go int as
// bigint and there is no implicit bigint→integer cast during function
// resolution, so an uncast $2 would fail to match the functions' integer
// max_results parameter.
const (
	searchTextSQL  = "SELECT " + searchResultColumns + " FROM timeline.search_text($1, $2::integer, $3::text[], $4::timestamptz, $5::text[])"
	searchExactSQL = "SELECT " + searchResultColumns + " FROM timeline.search_text_exact($1, $2::integer, $3::text[], $4::timestamptz, $5::text[])"
	// timeline.search_hybrid itself has no Go-side statement: the app builds
	// hybrid from the parallel legs below, and the SQL function remains the
	// direct-SQL entry point for callers writing SQL by hand. A constant the
	// app never executes is a claim nothing checks, which is why it is gone.

	// Hybrid's expensive retrieval legs return compact evidence independently.
	// Search fans these statements out over the connection pool and gives their
	// refs/ranks to search_hybrid_fuse, keeping all ranking constants in SQL.
	searchHybridLexicalSQL  = "SELECT ref FROM timeline.search_text($1, $2::integer, $3::text[], $4::timestamptz, $5::text[])"
	searchHybridSemanticSQL = "SELECT ref, best, fuse, chunk_id FROM timeline.search_hybrid_semantic($1, $2, $3::integer, $4::text[], $5::timestamptz, $6::integer)"
	searchHybridExactSQL    = "SELECT ref FROM timeline.search_hybrid_exact($1, $2::integer, $3::text[], $4::timestamptz, $5::text[])"
	searchHybridFuseSQL     = "SELECT " + searchResultColumns + " FROM timeline.search_hybrid_fuse($1, $2::integer, $3::text[], $4::jsonb, $5::text[], $6::text[])"

	// Probe exactly the helper functions the app executes. The compatibility
	// wrapper is deliberately absent: probing a function the app never calls
	// made every rolling wrapper-signature migration fall back to keyword until
	// the schema refresher caught up. Deployments without pgvector install none
	// of these helpers, so fallback remains fail-safe.
	searchHybridProbeSQL = "SELECT " +
		"to_regprocedure('timeline.search_hybrid_semantic(text,text,integer,text[],timestamptz,integer)') IS NOT NULL " +
		"AND to_regprocedure('timeline.search_hybrid_exact(text,integer,text[],timestamptz,text[])') IS NOT NULL " +
		"AND to_regprocedure('timeline.search_hybrid_fuse(text,integer,text[],jsonb,text[],text[])') IS NOT NULL AS installed"
)

// Fallback reasons the response carries when hybrid mode ran the keyword path
// instead. They name the fix, not just the condition.
const (
	searchFallbackEmbeddingsUnconfigured = "embeddings unconfigured: set SEARCH_EMBEDDINGS_API_KEY or SEARCH_EMBEDDINGS_BASE_URL"
	searchFallbackHybridNotInstalled     = "search_hybrid not installed: postgres image lacks pgvector"
)

// SearchPriorities is every label a search may be scoped to: the five real
// tiers plus the unclassified sentinel, in enum declaration order. They mirror
// timeline.timeline_priority exactly; the SQL side validates too, but doing it
// here means a mistyped tier costs no round trip and the error can name the
// tiers that exist. Use SearchPriorityTiers when the question is "what are the
// tiers" rather than "is this accepted".
var SearchPriorities = warehouse.TimelinePriorityAcceptedNames()

// SearchPriorityTiers are the five real attention tiers. 'unclassified' is
// deliberately not one of them: it is the fail-loud sentinel for a row an
// adapter has not classified, and it must never appear in steady state.
// Scoping a search to it is how a classification outage is FOUND, so it stays
// accepted -- but an error that lists it beside the five, as this one used to,
// teaches the caller it is a sixth tier.
var SearchPriorityTiers = warehouse.TimelinePriorityTierNames()

// SearchAttentionPriorities is the recommended correspondence/attention scope.
// It is guidance, never a global default: broad discovery still searches all
// tiers unless the caller uses the one priorities mechanism explicitly.
var SearchAttentionPriorities = warehouse.TimelineAttentionPriorities()

// validateSearchPriorities returns an error naming the valid set on the first
// unknown token. Silently dropping it would be the worst outcome: the caller
// asked for one tier and would get the entire 48M-row corpus back, with no
// signal that the filter it asked for never applied.
func validateSearchPriorities(priorities []string) error {
	for _, priority := range priorities {
		if slices.Contains(SearchPriorities, priority) {
			continue
		}
		return fmt.Errorf("unknown priority %q; the attention tiers are %s (most attention first). "+
			"%q is also accepted, but it is %s, not a sixth tier",
			priority, strings.Join(SearchPriorityTiers, ", "),
			warehouse.TimelinePriorities.Sentinel.Name,
			warehouse.TimelinePriorities.Sentinel.Meaning)
	}
	return nil
}

// SearchRequest is the search tool's input.
type SearchRequest struct {
	Query      string
	MaxResults int
	Sources    []string
	Since      string
	Mode       string
	// Priorities scopes the search to timeline attention tiers. Empty means
	// every tier, which is what omitting it has always meant.
	Priorities []string
}

// SearchResponse mirrors the query tool's result shape: JSON row maps with the
// same per-field truncation, plus search metadata. Mode is the mode that
// actually executed; FallbackReason is set when hybrid was requested but the
// keyword path ran instead, or when a hybrid leg timed out and was left out of
// the fusion; Hint carries retrieval advice for the NEXT call.
type SearchResponse struct {
	Query                  string            `json:"query"`
	Mode                   string            `json:"mode"`
	PriorityScope          string            `json:"priority_scope"`
	SelectedPriorities     []string          `json:"selected_priorities"`
	ReturnedPriorityCounts map[string]int    `json:"returned_priority_counts"`
	HintCodes              []string          `json:"hint_codes"`
	SuggestedPriorities    []string          `json:"suggested_priorities"`
	FallbackReason         string            `json:"fallback_reason,omitempty"`
	Hint                   string            `json:"hint,omitempty"`
	Guidance               string            `json:"guidance,omitempty"`
	TotalRows              int               `json:"total_rows"`
	ColumnNames            []string          `json:"column_names,omitempty"`
	Rows                   any               `json:"rows,omitempty"`
	Truncations            []FieldTruncation `json:"truncations,omitempty"`
	Error                  string            `json:"error,omitempty"`
}

// Search runs one retrieval call against the timeline corpus. Hybrid mode
// needs both an embeddings client and the timeline.search_hybrid SQL function;
// missing either degrades to keyword search with a FallbackReason rather than
// failing, because a working keyword answer beats an error about
// infrastructure the caller cannot fix mid-question.
func (s *Service) Search(ctx context.Context, req SearchRequest) SearchResponse {
	resp := SearchResponse{
		Query:                  strings.TrimSpace(req.Query),
		PriorityScope:          warehouse.TimelinePriorities.DefaultScope,
		SelectedPriorities:     append([]string{}, req.Priorities...),
		ReturnedPriorityCounts: map[string]int{},
		HintCodes:              []string{},
		SuggestedPriorities:    []string{},
	}
	if len(req.Priorities) > 0 {
		resp.PriorityScope = "selected"
	}
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = SearchModeHybrid
	}
	resp.Mode = mode
	if resp.Query == "" {
		resp.Error = "query must be a non-empty search string"
		return resp
	}
	switch mode {
	case SearchModeHybrid, SearchModeKeyword, SearchModeExact:
	default:
		resp.Error = fmt.Sprintf("mode must be %q, %q, or %q; got %q", SearchModeHybrid, SearchModeKeyword, SearchModeExact, mode)
		return resp
	}
	if err := validateSearchPriorities(req.Priorities); err != nil {
		resp.PriorityScope = "invalid"
		resp.Error = err.Error()
		return resp
	}
	runner, ok := s.runner.(ArgsRunner)
	if !ok {
		resp.Error = "search requires a parameterized-query runner"
		return resp
	}
	maxResults := req.MaxResults
	if maxResults <= 0 {
		maxResults = searchDefaultMaxResults
	}
	// Phrasing advice is about the query, not about which retriever ran, so it
	// is set before the mode is decided and survives the keyword fallback.
	resp.Hint = searchHintFor(resp.Query)
	if code := searchHintCodeFor(resp.Query); code != "" {
		resp.HintCodes = append(resp.HintCodes, code)
	}

	var sources any
	if len(req.Sources) > 0 {
		sources = req.Sources
	}
	var since any
	if trimmed := strings.TrimSpace(req.Since); trimmed != "" {
		resolved, err := resolveSearchSince(trimmed, s.now())
		if err != nil {
			resp.Error = err.Error()
			return resp
		}
		since = resolved
	}
	var priorities any
	if len(req.Priorities) > 0 {
		priorities = req.Priorities
	}

	started := time.Now()
	statement := ""
	var args []any
	var timings *hybridTimings
	var fallback searchFallback
	switch mode {
	case SearchModeExact:
		statement = searchExactSQL
		args = []any{resp.Query, maxResults, sources, since, priorities}
	case SearchModeKeyword:
		statement = searchTextSQL
		args = []any{resp.Query, maxResults, sources, since, priorities}
	case SearchModeHybrid:
		if s.embedder == nil {
			resp.Mode = SearchModeKeyword
			fallback = searchFallback{told: searchFallbackEmbeddingsUnconfigured, reason: "embeddings_unconfigured"}
			resp.FallbackReason = fallback.told
			statement = searchTextSQL
			args = []any{resp.Query, maxResults, sources, since, priorities}
			break
		}
		statement = searchHybridFuseSQL
	}

	s.logger.InfoContext(ctx, "search started", "query_chars", utf8.RuneCountInString(resp.Query), "mode", resp.Mode, "fallback_reason", fallback.reason, "max_results", maxResults, "sources", len(req.Sources), "since", since, "priorities", req.Priorities)
	var raw RawResult
	var err error
	if resp.Mode == SearchModeHybrid {
		var legs hybridTimings
		var degraded string
		raw, legs, degraded, fallback, err = s.runHybridSearch(
			ctx, runner, resp.Query, maxResults, sources, since, priorities,
		)
		if fallback.told != "" {
			resp.Mode = SearchModeKeyword
			resp.FallbackReason = fallback.told
			statement = searchTextSQL
			args = []any{resp.Query, maxResults, sources, since, priorities}
			raw, err = runner.QueryArgs(ctx, statement, args, maxResults)
		} else {
			if degraded != "" {
				resp.FallbackReason = degraded
				fallback.reason = "legs_left_out" // degraded_legs names them
			}
			timings = &legs
		}
	} else {
		raw, err = runner.QueryArgs(ctx, statement, args, maxResults)
	}
	if err != nil {
		resp.Error = s.queryErrorMessage(ctx, err.Error(), statement)
		if token, ok := unknownSourceToken(err.Error()); ok {
			resp.Error = s.unknownSourceMessage(ctx, token)
		}
		s.logger.ErrorContext(ctx, "search failed", "query_chars", utf8.RuneCountInString(resp.Query), "mode", resp.Mode, "error_class", logsafe.ErrorClass(err), "duration", time.Since(started))
		// A failed search is the slowest kind (a statement timeout is 60s):
		// leaving it out would make the percentiles look better than searching felt.
		failedAfter := time.Since(started)
		s.recordSearch(ctx, req, resp, "error", err, failedAfter, timings, s.slowSearchHost(failedAfter))
		return resp
	}
	resp.ColumnNames = addDrillSQL(append([]string(nil), raw.Columns...), raw.Rows)
	resp.TotalRows = len(raw.Rows)
	for _, row := range raw.Rows {
		if priority := strings.TrimSpace(fmt.Sprint(row["priority"])); priority != "" && priority != "<nil>" {
			resp.ReturnedPriorityCounts[priority]++
		}
	}
	if attention := searchAttentionHintFor(req.Priorities, raw.Rows); attention != "" {
		resp.Hint = strings.TrimSpace(resp.Hint + " " + attention)
		resp.HintCodes = append(resp.HintCodes, "consider_attention_scope")
		resp.SuggestedPriorities = append(resp.SuggestedPriorities, SearchAttentionPriorities...)
	}
	if resp.TotalRows == 0 {
		resp.Guidance = searchEmptyGuidance
	} else {
		resp.Guidance = searchHitGuidance
	}
	// Not on an empty result (narrowing a miss contradicts the empty
	// guidance) and not beside the attention hint, which already says it.
	if len(req.Priorities) == 0 && resp.TotalRows > 0 && !slices.Contains(resp.HintCodes, "consider_attention_scope") {
		resp.Guidance += " " + SearchUnscopedGuidance
	}
	capSearchPreviews(raw.Rows)
	resp.Rows, resp.Truncations, err = s.formatRows(raw.Columns, raw.Rows, 0, len(raw.Rows), "json")
	if err != nil {
		resp.Error = err.Error()
		s.logger.ErrorContext(ctx, "search encoding failed", "query_chars", utf8.RuneCountInString(resp.Query), "mode", resp.Mode, "error_class", logsafe.ErrorClass(err), "duration", time.Since(started))
		failedAfter := time.Since(started)
		s.recordSearch(ctx, req, resp, "error", err, failedAfter, timings, s.slowSearchHost(failedAfter))
		return resp
	}
	duration := time.Since(started)
	host := s.slowSearchHost(duration)
	s.logSearchCompleted(ctx, resp, fallback, duration, timings, host)
	s.recordSearch(ctx, req, resp, "ok", nil, duration, timings, host)
	return resp
}

// searchPreviewMaxRunes bounds each hit's text preview. The SQL layer windows
// a preview to 8,000 characters and the general field cap is 4,000; on MCP a
// default 20-hit page therefore ran to 63 KB, and one real session's search
// came back at 79,804 characters and was refused by the client outright.
// 1,200 keeps the matched window and a paragraph either side.
const searchPreviewMaxRunes = 1200

// searchEmptyMessageNote is the preview of a chat hit that has no text of
// its own. On Slack, ~5,000 messages a week carry an empty `text` -- a file,
// image or canvas post whose file is a separate slack_file event -- and the
// hit rendered as bare "actor #channel", which reads as a broken row. The
// note is set at read time on purpose: writing it into the adapter's snippet
// would change the adapter signature and re-walk 46.8M Slack rows for a label.
const searchEmptyMessageNote = "(no message text: a file, image or canvas post; the file is a separate slack_file event in the same channel, and timeline.context(ref) shows the messages around it)"

func capSearchPreviews(rows []map[string]any) {
	for _, row := range rows {
		text, ok := row["text"].(string)
		if !ok {
			continue
		}
		if runes := []rune(text); len(runes) > searchPreviewMaxRunes {
			row["text"] = string(runes[:searchPreviewMaxRunes]) + "…"
		}
		if fmt.Sprint(row["source"]) == "slack" && strings.TrimSpace(fmt.Sprint(row["title"])) == "" && isBareActorContext(text, row) {
			row["text"] = searchEmptyMessageNote
		}
	}
}

// isBareActorContext reports whether a chat hit's search document is only
// its actor and context labels -- the shape a message with no text produces.
func isBareActorContext(text string, row map[string]any) bool {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return true
	}
	labels := map[string]bool{}
	for _, key := range []string{"who", "actor", "context"} {
		for _, f := range strings.Fields(fmt.Sprint(row[key])) {
			labels[f] = true
		}
	}
	for _, f := range fields {
		if !labels[f] {
			return false
		}
	}
	return true
}

// runHybridSearch overlaps query embedding with the lexical (BM25) and
// short-literal (exact) legs across independent read-only transactions, then
// launches the semantic (ANN) leg as soon as the query vector arrives.
// Neither lexical nor exact needs the embedding vector, so starting them as
// soon as searchHybridInstalled confirms the helper functions exist hides
// embedding latency behind the database legs: wall time is roughly
// max(embed+semantic, lexical, exact)+fuse instead of
// embed+max(lexical, exact, semantic)+fuse, while search_hybrid_fuse remains
// the single authority for RRF weights and result shaping.
//
// A fallback with text means hybrid is unavailable (missing
// pgvector helpers or embedding failure) and the caller should run keyword
// search with that reason.
func (s *Service) runHybridSearch(
	ctx context.Context,
	runner ArgsRunner,
	query string,
	maxResults int,
	sources any,
	since any,
	priorities any,
) (RawResult, hybridTimings, string, searchFallback, error) {
	searchStarted := time.Now()
	type embedResult struct {
		vector   []float64
		err      error
		duration time.Duration
	}
	embedCtx, cancelEmbed := context.WithCancel(ctx)
	defer cancelEmbed()
	embedCh := make(chan embedResult, 1)
	go func() {
		embedStarted := time.Now()
		vector, err := s.embedder.Embed(embedCtx, query)
		embedCh <- embedResult{vector: vector, err: err, duration: time.Since(embedStarted)}
	}()

	// Probe helper installation concurrently with the speculative embedding
	// request: on a host without pgvector we cancel the embedding and fall
	// back to keyword search without issuing any hybrid leg SQL.
	installed, probeErr := s.searchHybridInstalled(ctx)
	if probeErr != nil {
		cancelEmbed()
		<-embedCh
		return RawResult{}, hybridTimings{}, "", searchFallback{told: "search_hybrid probe failed: " + probeErr.Error(), reason: "hybrid_probe_failed", err: probeErr}, nil
	}
	if !installed {
		cancelEmbed()
		<-embedCh
		return RawResult{}, hybridTimings{}, "", searchFallback{told: searchFallbackHybridNotInstalled, reason: "hybrid_not_installed"}, nil
	}

	var (
		lexical, exact, semantic          RawResult
		lexicalErr, exactErr, semanticErr error
		embedFallback                     searchFallback
		timings                           hybridTimings
	)
	// legCtx is cancelled only when embedding fails so speculative lexical and
	// exact legs stop promptly before keyword fallback runs.
	legCtx, cancelLegs := context.WithCancel(ctx)
	defer cancelLegs()
	// The literal leg runs on its own context so it can be cut: once the
	// lexical and semantic legs have answered, it runs on until the later of
	// exactLegGrace past their answer and exactLegDeadline past the start of
	// the search, and is then cancelled (pgx sends the server a cancel
	// request), and the search is fused from the two legs that answered.
	// Measured 2026-10-27, a needle whose trigrams are everywhere kept that leg
	// busy 15-37s while the other two had answered in 1-3s; it was the slowest
	// leg of 21 of the 49 real searches over 10s that day. A rare identifier,
	// the case the leg exists for, answers in milliseconds and is never cut,
	// and the deadline keeps a phrase whose scan needs a second or so from
	// being cut while most of C6's two seconds are still unspent.
	exactCtx, cancelExact := context.WithCancel(legCtx)
	defer cancelExact()
	othersDone := make(chan struct{})
	exactDone := make(chan struct{})
	var exactCut atomic.Bool
	go func() {
		select {
		case <-othersDone:
		case <-exactDone:
			return
		case <-legCtx.Done():
			return
		}
		grace := time.NewTimer(max(s.exactLegGrace, s.exactLegDeadline-time.Since(searchStarted)))
		defer grace.Stop()
		select {
		case <-grace.C:
			exactCut.Store(true)
			cancelExact()
		case <-exactDone:
		case <-legCtx.Done():
		}
	}()
	// A plain group, not WithContext: one leg exhausting the statement budget
	// must not cancel the legs that are about to answer. See degradedHybridLegs.
	var group errgroup.Group
	var others sync.WaitGroup
	others.Add(2)
	go func() {
		others.Wait()
		close(othersDone)
	}()
	group.Go(func() error {
		defer others.Done()
		started := time.Now()
		defer func() { timings.Lexical = time.Since(started) }()
		timings.rankedReads = s.startRankedReads(ctx, runner, searchStarted)
		defer func() { s.finishRankedReads(ctx, runner, timings.rankedReads, lexicalErr) }()
		lexical, lexicalErr = runner.QueryArgs(
			legCtx, searchHybridLexicalSQL,
			[]any{query, maxResults, sources, since, priorities}, maxResults,
		)
		return nil
	})
	group.Go(func() error {
		defer close(exactDone)
		started := time.Now()
		defer func() { timings.Exact = time.Since(started) }()
		exact, exactErr = runner.QueryArgs(
			exactCtx, searchHybridExactSQL,
			[]any{query, maxResults, sources, since, priorities}, maxResults,
		)
		return nil
	})
	group.Go(func() error {
		defer others.Done()
		res := <-embedCh
		timings.Embed = res.duration
		if res.err != nil {
			embedFallback = searchFallback{told: "embedding request failed: " + res.err.Error(), reason: "embedding_failed", err: res.err}
			cancelLegs()
			return nil
		}
		if len(res.vector) == 0 {
			embedFallback = searchFallback{told: "embedding request returned no vector", reason: "embedding_empty"}
			cancelLegs()
			return nil
		}
		started := time.Now()
		defer func() { timings.Semantic = time.Since(started) }()
		// The SQL function owns the measured candidate bound. maxRows=0
		// lets SQL return every event inside it for rank fusion.
		semantic, semanticErr = runner.QueryArgs(
			ctx, searchHybridSemanticSQL,
			[]any{VectorLiteral(res.vector), s.embedder.Model(), maxResults, sources, since, nil}, 0,
		)
		return nil
	})
	_ = group.Wait()
	if embedFallback.told != "" {
		return RawResult{}, timings, "", embedFallback, nil
	}
	cutNote := ""
	if exactErr != nil && exactCut.Load() && ctx.Err() == nil {
		// Cut on purpose, not failed: fuse without it, and say so.
		exact, exactErr = RawResult{}, nil
		timings.DegradedLegs = append(timings.DegradedLegs, "exact")
		cutNote = searchExactLegCutNote
	}
	degraded, err := degradedHybridLegs([]hybridLegResult{
		{name: "lexical", err: lexicalErr},
		{name: "literal", err: exactErr},
		{name: "semantic", err: semanticErr},
	})
	if err != nil {
		return RawResult{}, timings, "", searchFallback{}, err
	}
	for _, leg := range []struct {
		name string
		err  error
	}{{"lexical", lexicalErr}, {"exact", exactErr}, {"semantic", semanticErr}} {
		if leg.err != nil {
			timings.DegradedLegs = append(timings.DegradedLegs, leg.name)
		}
	}
	if cutNote != "" {
		degraded = strings.TrimSpace(degraded + " " + cutNote)
	}

	// A source can legitimately have no embedded chunks. A nil Go slice
	// marshals as JSON null, but search_hybrid_fuse consumes this value with
	// jsonb_to_recordset and requires an array. Preserve the old fan-in's
	// explicit empty-array shape after reducing it to one semantic leg.
	semanticRows := make([]map[string]any, 0, len(semantic.Rows))
	semanticRows = append(semanticRows, semantic.Rows...)
	semanticJSON, err := json.Marshal(semanticRows)
	if err != nil {
		return RawResult{}, timings, "", searchFallback{}, fmt.Errorf("encode hybrid semantic evidence: %w", err)
	}
	fuseStarted := time.Now()
	fused, err := runner.QueryArgs(
		ctx, searchHybridFuseSQL,
		[]any{
			query, maxResults, searchRefs(lexical), string(semanticJSON),
			searchRefs(exact), priorities,
		},
		maxResults,
	)
	timings.Fuse = time.Since(fuseStarted)
	return fused, timings, degraded, searchFallback{}, err
}

type hybridLegResult struct {
	name string
	err  error
}

// degradedHybridLegs decides what a leg failure means. A leg that exhausted
// the statement budget is left out and the survivors are fused, reported the
// way the keyword fallback is: in the week to 2026-10-10 a timed-out lexical
// leg (four of them on a recent `since`) failed five whole searches whose
// other legs had already answered. Any other failure -- an invalid tier, a
// broken function, a dead connection -- is still the search's error, as is
// every leg timing out, because then there is nothing left to answer with.
// searchExactLegCutNote tells the caller the literal leg was left out because
// it ran past both exactLegGrace after the other legs and exactLegDeadline
// after the search started, so an identifier that BM25 and the embedding
// cannot see still has a way to be found.
const searchExactLegCutNote = "the hybrid literal (exact substring) leg ran long after the other legs answered and was left out; " +
	"for an identifier, address or exact phrase, search again in exact mode"

func degradedHybridLegs(legs []hybridLegResult) (string, error) {
	dropped := make([]string, 0, len(legs))
	var firstTimeout error
	for _, leg := range legs {
		if leg.err == nil {
			continue
		}
		if !isStatementTimeout(leg.err) {
			return "", fmt.Errorf("hybrid %s leg: %w", leg.name, leg.err)
		}
		dropped = append(dropped, leg.name)
		if firstTimeout == nil {
			firstTimeout = fmt.Errorf("hybrid %s leg: %w", leg.name, leg.err)
		}
	}
	if len(dropped) == 0 {
		return "", nil
	}
	if len(dropped) == len(legs) {
		return "", firstTimeout
	}
	return fmt.Sprintf("the hybrid %s leg hit the statement timeout and was left out; these results come from the other legs only "+
		"(a narrow recent --since on common words is the usual cause -- scope by --source or --priority instead)",
		strings.Join(dropped, " and ")), nil
}

func isStatementTimeout(err error) bool {
	return strings.Contains(err.Error(), "canceling statement due to statement timeout") || strings.Contains(err.Error(), "57014")
}

func searchRefs(result RawResult) []string {
	refs := make([]string, 0, len(result.Rows))
	for _, row := range result.Rows {
		if ref, ok := row["ref"].(string); ok && ref != "" {
			refs = append(refs, ref)
		}
	}
	return refs
}

// searchHybridInstalled probes for timeline.search_hybrid. Probed per request
// rather than cached: it is one O(1) catalog lookup, and caching a negative
// would hide the function for a whole process lifetime after it gets installed.
func (s *Service) searchHybridInstalled(ctx context.Context) (bool, error) {
	result, err := s.runner.Query(ctx, searchHybridProbeSQL, 1)
	if err != nil {
		return false, err
	}
	if len(result.Rows) == 0 {
		return false, nil
	}
	installed, ok := result.Rows[0]["installed"].(bool)
	return ok && installed, nil
}

// searchSourcesSQL lists the tokens the search functions' sources filter takes.
const searchSourcesSQL = "SELECT source FROM timeline.search_text_sources() AS s(source) ORDER BY source"

var unknownSourceRe = regexp.MustCompile(`unknown source (?:filter )?\{?([A-Za-z0-9_,.-]+)\}?`)

// unknownSourceToken extracts the rejected token from the search functions'
// "unknown source X" error, whichever hybrid leg raised it.
func unknownSourceToken(message string) (string, bool) {
	match := unknownSourceRe.FindStringSubmatch(message)
	if match == nil {
		return "", false
	}
	return match[1], true
}

// unknownSourceMessage answers an unknown source token with the valid ones,
// so the caller can pick in the same turn instead of calling a SQL function
// it may not know exists.
func (s *Service) unknownSourceMessage(ctx context.Context, token string) string {
	message := fmt.Sprintf("unknown source %q", token)
	result, err := s.runner.Query(ctx, searchSourcesSQL, 0)
	if err != nil || len(result.Rows) == 0 {
		return message + "; timeline.search_text_sources() lists the valid tokens"
	}
	valid := make([]string, 0, len(result.Rows))
	for _, row := range result.Rows {
		valid = append(valid, fmt.Sprint(row["source"]))
	}
	return message + "; valid sources: " + strings.Join(valid, ", ")
}

// searchRelativeSince is a trailing window such as 7d, 12h, 2w, 90min or
// "30 days". Agents write this form far more often than a date.
var searchRelativeSince = regexp.MustCompile(`^(\d+)\s*(min|mins|minutes?|h|hrs?|hours?|d|days?|w|wks?|weeks?)$`)

// searchAbsoluteSince is left to Postgres to parse: a date or timestamp, or
// one of its own special words.
var searchAbsoluteSince = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}|today$|yesterday$|now$)`)

// resolveSearchSince turns a relative since into an absolute UTC timestamp
// against now and passes an absolute one through. Anything else is refused
// up front: an unparseable bound used to reach every leg's timestamptz cast
// and fail the search with a SQL error that named no flag.
func resolveSearchSince(raw string, now time.Time) (string, error) {
	lowered := strings.ToLower(raw)
	if m := searchRelativeSince.FindStringSubmatch(lowered); m != nil {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			return "", fmt.Errorf("since %q: %w", raw, err)
		}
		unit := time.Hour
		switch m[2][0] {
		case 'm':
			unit = time.Minute
		case 'd':
			unit = 24 * time.Hour
		case 'w':
			unit = 7 * 24 * time.Hour
		}
		return now.Add(-time.Duration(n) * unit).UTC().Format(time.RFC3339), nil
	}
	if searchAbsoluteSince.MatchString(lowered) {
		return raw, nil
	}
	return "", fmt.Errorf("since must be a date or timestamp (2026-08-01, 2026-08-01T09:00:00-04:00) or a trailing window (7d, 12h, 2w, 90min); got %q", raw)
}
