package query

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// Thirty days of real agent sessions produced 104 undefined-column (42703)
// errors and 20 permission-denied (42501) errors, every one of the latter on an
// ops.* sync-state table. Those two shapes are the warehouse's largest
// self-inflicted failure mode, and they are recoverable only if the error
// itself carries the answer: the caller is a model, and its next move is
// whatever the last message told it. These tests pin that.

// A join is where an agent knows LEAST about the schema, so it is exactly where
// withholding the column list costs the most. Naming one side's columns would
// have been misleading; naming both sides' is not.
func TestUndefinedColumnErrorListsEveryJoinedRelationsColumns(t *testing.T) {
	t.Parallel()
	const sql = "SELECT e.text_content FROM timeline.events e JOIN base_gmail.messages m ON m.message_id = e.source_pk"
	runner := fakeRunner{
		results: map[string]RawResult{
			describeColumnsSQL("timeline", "events"): {
				Columns: []string{"name", "type"},
				Rows: []map[string]any{
					{"name": "occurred_at", "type": "timestamp with time zone"},
					{"name": "snippet", "type": "text"},
				},
			},
			describeColumnsSQL("base_gmail", "messages"): {
				Columns: []string{"name", "type"},
				Rows: []map[string]any{
					{"name": "message_id", "type": "text"},
					{"name": "from_address", "type": "text"},
				},
			},
		},
		errs: map[string]error{sql: errors.New(`ERROR: column "text_content" does not exist (SQLSTATE 42703)`)},
	}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 200})

	resp := svc.ExecuteFull(context.Background(), "Which timeline events came from Gmail?", sql, "csv")

	for _, want := range []string{
		"columns on timeline.events: occurred_at, snippet",
		"columns on base_gmail.messages: message_id, from_address",
	} {
		if !strings.Contains(resp.Error, want) {
			t.Fatalf("error should list %q, got: %s", want, resp.Error)
		}
	}
}

// Beyond a handful of relations the list stops being a hint and becomes a wall
// of text, so it is bounded rather than unbounded.
func TestUndefinedColumnErrorSkipsColumnListForManyRelations(t *testing.T) {
	t.Parallel()
	const sql = "SELECT ts FROM a.one JOIN b.two ON true JOIN c.three ON true JOIN d.four ON true"
	runner := fakeRunner{errs: map[string]error{sql: errors.New(`ERROR: column "ts" does not exist (SQLSTATE 42703)`)}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 200})

	resp := svc.ExecuteFull(context.Background(), "When?", sql, "csv")

	if strings.Contains(resp.Error, "columns on") {
		t.Fatalf("a four-way join should not inline four column lists, got: %s", resp.Error)
	}
}

// timeline.events and the search functions describe the same events, and
// share the time column's name (occurred_at), but the preview is `text` on a
// hit and `snippet` on the table. The generic advice ("column names differ
// per source") does not say that.
func TestTimelineEventsColumnHintDistinguishesTheSearchFunctionShape(t *testing.T) {
	t.Parallel()
	for _, column := range []string{"text", "score"} {
		hint := schemaErrorHint(
			`ERROR: column "`+column+`" does not exist (SQLSTATE 42703)`,
			"SELECT "+column+" FROM timeline.events ORDER BY 1 DESC LIMIT 5",
		)
		for _, want := range []string{"occurred_at", "snippet", "timeline.search_text"} {
			if !strings.Contains(hint, want) {
				t.Fatalf("hint for %q = %q, want it to name %q", column, hint, want)
			}
		}
	}
}

// The remaps answer the specific wrong names that recur across sessions, where
// the real column is not guessable from the wrong one.
func TestRecurringWrongColumnNamesAreRemapped(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		column string
		sql    string
		want   []string
	}{
		{"from_email", "SELECT from_email FROM base_gmail.messages LIMIT 1", []string{"from_address"}},
		{"text_content", "SELECT text_content FROM base_slack.messages LIMIT 1", []string{"snippet", "search_text"}},
		// The fortnight to 2026-09-30: `ref` on timeline.events was the single
		// most common wrong column (13 sessions) -- a search hit carries a ref,
		// the table carries adapter and event_id.
		{"ref", "SELECT * FROM timeline.events WHERE ref = 'gmail_email:a|b'", []string{"adapter", "event_id", "context"}},
		{"content", "SELECT content FROM marts_ai_conversations.events LIMIT 1", []string{"text"}},
		{"provider", "SELECT provider FROM marts_ai_conversations.sessions LIMIT 1", []string{"source"}},
		{"turn_index", "SELECT turn_index FROM marts_ai_conversations.events LIMIT 1", []string{"seq"}},
		{"body", "SELECT body FROM timeline.events LIMIT 1", []string{"snippet", "search_text"}},
		// The week to 2026-12-02: Gmail's body column names guessed on agent
		// turns, copied from the drill SQL a search hit prints.
		{"body_markdown_full", "SELECT body_markdown_full FROM marts_ai_conversations.events LIMIT 1", []string{"marts_ai_conversations.events.text", "pdw context"}},
		{"body_markdown", "SELECT body_markdown FROM marts_ai_conversations.events LIMIT 1", []string{"marts_ai_conversations.events.text", "body_markdown_clean"}},
	} {
		hint := schemaErrorHint(`ERROR: column "`+c.column+`" does not exist (SQLSTATE 42703)`, c.sql)
		for _, want := range c.want {
			if !strings.Contains(hint, want) {
				t.Fatalf("hint for %q = %q, want it to name %q", c.column, hint, want)
			}
		}
	}
}

// One source's real time column used on another source is the same mistake as
// inventing "ts", and it produces the same dead end. Deriving the guess list
// from the per-source time map means a new source cannot be forgotten here.
func TestOneSourcesTimeColumnUsedOnAnotherNamesTheRightColumn(t *testing.T) {
	t.Parallel()
	hint := schemaErrorHint(
		`ERROR: column "message_datetime" does not exist (SQLSTATE 42703)`,
		"SELECT message_datetime FROM base_gmail.messages LIMIT 1",
	)
	if !strings.Contains(hint, "internal_date") {
		t.Fatalf("hint = %q, want it to name base_gmail.messages' real time column", hint)
	}
}

// Every one of the 20 permission errors was an ops.* sync-state table, and
// Postgres names only the bare relation in the message ("permission denied for
// table slack_sync_state"). The hint has to fire on that alone, because the
// caller may well have reached the table through a view or a quoted name.
func TestOpsPermissionHintFiresOnTheDeniedRelationName(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"SELECT * FROM ops.slack_sync_state LIMIT 1",
		`SELECT * FROM "ops"."slack_sync_state" LIMIT 1`,
		"SELECT * FROM slack_sync_state LIMIT 1",
	} {
		hint := schemaErrorHint("ERROR: permission denied for table slack_sync_state (SQLSTATE 42501)", sql)
		if !strings.Contains(hint, "marts_ops.table_freshness") {
			t.Fatalf("permission hint for %q = %q, want it to name marts_ops.table_freshness", sql, hint)
		}
	}
}

// A denial on something that is not an ops table must not be answered with
// pipeline-freshness advice.
func TestOpsPermissionHintDoesNotFireOnUnrelatedDenials(t *testing.T) {
	t.Parallel()
	hint := schemaErrorHint(
		"ERROR: permission denied for table plaid_item_tokens (SQLSTATE 42501)",
		"SELECT * FROM private.plaid_item_tokens LIMIT 1",
	)
	if strings.Contains(hint, "marts_ops.table_freshness") {
		t.Fatalf("a private-schema denial should not be answered with freshness advice: %q", hint)
	}
}

// `limit_rows =>` is a parameter agents invented. The signature hint has to
// name the four that exist, priorities included, or the next attempt invents
// another one.
func TestWrongNamedParameterOnSearchTextNamesTheRealOnes(t *testing.T) {
	t.Parallel()
	hint := schemaErrorHint(
		"ERROR: function timeline.search_text(unknown, limit_rows => integer) does not exist (SQLSTATE 42883)",
		"SELECT * FROM timeline.search_text('offer letter', limit_rows => 20)",
	)
	for _, want := range []string{"max_results", "sources", "since", "priorities"} {
		if !strings.Contains(hint, want) {
			t.Fatalf("hint = %q, want it to name the %q parameter", hint, want)
		}
	}
}

// The same has to hold for the exact and hybrid entry points, which share the
// parameter set.
func TestWrongNamedParameterOnEverySearchFunctionNamesPriorities(t *testing.T) {
	t.Parallel()
	for _, function := range []string{"search_text", "search_text_exact", "search_hybrid"} {
		hint := schemaErrorHint(
			"ERROR: function timeline."+function+"(unknown, limit_rows => integer) does not exist (SQLSTATE 42883)",
			"SELECT * FROM timeline."+function+"('offer letter', limit_rows => 20)",
		)
		if !strings.Contains(hint, "priorities") {
			t.Fatalf("hint for %s = %q, want it to name priorities", function, hint)
		}
	}
}

// unclassified is accepted (querying for it is how you detect an adapter that
// stopped classifying) but it is a fail-loud sentinel, not a sixth tier. The
// error listed it beside the five real tiers with nothing to say otherwise.
func TestUnknownPriorityErrorSeparatesTheSentinelFromTheTiers(t *testing.T) {
	t.Parallel()
	err := validateSearchPriorities([]string{"urgent"})
	if err == nil {
		t.Fatal("an unknown tier must error")
	}
	message := err.Error()
	for _, tier := range []string{"self", "direct", "cc", "noise", "background"} {
		if !strings.Contains(message, tier) {
			t.Fatalf("error = %q, want it to name the %q tier", message, tier)
		}
	}
	if !strings.Contains(message, "sentinel") {
		t.Fatalf("error = %q, want it to say unclassified is a fail-loud sentinel, not a tier", message)
	}
	if validateSearchPriorities([]string{"unclassified"}) != nil {
		t.Fatal("unclassified must still be accepted: it is how a classification outage is found")
	}
}

// The week to 2026-10-10: the recurring wrong names Postgres cannot correct
// itself, because the real name is too far away for its Levenshtein guess --
// or, for event_ts on the agent-session events, because its guess (event_type)
// is actively wrong.
func TestWeekToOctoberTenthWrongColumnsAreAnswered(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		column  string
		message string
		sql     string
		want    []string
	}{
		// six sessions
		{"operation_type", `ERROR: column "operation_type" does not exist (SQLSTATE 42703)`,
			"SELECT operation_type FROM ops.upstream_mutation_operations LIMIT 1", []string{"operation", "provider"}},
		// five sessions: the text of a Drive document, and of an agent turn
		{"content_text", `ERROR: column "content_text" does not exist (SQLSTATE 42703)`,
			"SELECT content_text FROM base_google_drive.files LIMIT 1", []string{"derived_documents.google_drive_file_texts", "marts_ai_conversations.events.text"}},
		// three sessions, each told "Perhaps you meant events.event_type"
		{"event_ts", `ERROR: column "event_ts" does not exist (SQLSTATE 42703) HINT: Perhaps you meant to reference the column "events.event_type".`,
			"SELECT event_ts, role FROM marts_ai_conversations.events WHERE session_id = 'x' ORDER BY event_ts", []string{"occurred_at"}},
	} {
		hint := schemaErrorHint(c.message, c.sql)
		for _, want := range c.want {
			if !strings.Contains(hint, want) {
				t.Fatalf("hint for %q = %q, want it to name %q", c.column, hint, want)
			}
		}
	}
}

// Four sessions in a week invented agent_sessions.turns (with turn_index); no
// catalog id is spelled like it, so it got the bare "no such relation".
func TestInventedAgentSessionRelationsPointAtTheMart(t *testing.T) {
	t.Parallel()
	for _, rel := range []string{"agent_sessions.turns", "base_agent_sessions.turns", "agent_sessions.events", "agent_session_turns"} {
		hint := schemaErrorHint(`ERROR: relation "`+rel+`" does not exist (SQLSTATE 42P01)`, "SELECT * FROM "+rel+" LIMIT 1")
		for _, want := range []string{"marts_ai_conversations.events", "seq", "marts_ai_conversations.sessions"} {
			if !strings.Contains(hint, want) {
				t.Fatalf("hint for %q = %q, want it to name %q", rel, hint, want)
			}
		}
	}
}

// Boolean-named columns are integer 0/1: bigint on the SQLite-derived sources,
// integer where a view computes CASE ... THEN 1 ELSE 0 (marts_feed). Matching
// only bigint missed the second most common pdw sql error, e.g.
// `WHERE impressions >= 3 AND NOT engaged`, 52 times in the week to 2026-10-25.
func TestIntegerFlagUsedAsBooleanSaysWriteEqualsOne(t *testing.T) {
	t.Parallel()
	for _, message := range []string{
		`ERROR: argument of NOT must be type boolean, not type integer (SQLSTATE 42804)`,
		`ERROR: argument of AND must be type boolean, not type integer (SQLSTATE 42804)`,
		`ERROR: argument of OR must be type boolean, not type smallint (SQLSTATE 42804)`,
		`ERROR: argument of WHERE must be type boolean, not type bigint (SQLSTATE 42804)`,
		`ERROR: argument of FILTER must be type boolean, not type integer (SQLSTATE 42804)`,
		`ERROR: operator does not exist: integer = boolean (SQLSTATE 42883)`,
		`ERROR: operator does not exist: boolean = integer (SQLSTATE 42883)`,
		`ERROR: operator does not exist: smallint <> boolean (SQLSTATE 42883)`,
		`ERROR: operator does not exist: boolean = bigint (SQLSTATE 42883)`,
		`ERROR: COALESCE types integer and boolean cannot be matched (SQLSTATE 42804)`,
		`ERROR: COALESCE types boolean and bigint cannot be matched (SQLSTATE 42804)`,
		`ERROR: CASE types integer and boolean cannot be matched (SQLSTATE 42804)`,
		`ERROR: CASE types boolean and smallint cannot be matched (SQLSTATE 42804)`,
	} {
		hint := schemaErrorHint(message, "SELECT item_id FROM marts_feed.item_engagement WHERE impressions >= 3 AND NOT engaged")
		for _, want := range []string{"integer 0/1 (bigint or integer)", "is_from_me = 1"} {
			if !strings.Contains(hint, want) {
				t.Fatalf("hint for %q = %q, want it to name %q", message, hint, want)
			}
		}
	}
	for _, message := range []string{
		`ERROR: operator does not exist: text = boolean (SQLSTATE 42883)`,
		`ERROR: CASE types text and boolean cannot be matched (SQLSTATE 42804)`,
		`ERROR: argument of NOT must be type boolean, not type text (SQLSTATE 42804)`,
	} {
		if hint := schemaErrorHint(message, "SELECT 1"); strings.Contains(hint, "0/1") {
			t.Fatalf("hint for non-integer %q = %q, want no 0/1 hint", message, hint)
		}
	}
}

// A built-in text function or LIKE applied to jsonb, or LIKE applied to a
// text[] column, was told to schema-qualify warehouse functions -- advice for
// a different mistake entirely.
func TestTypeMismatchOnJSONAndArrayColumnsSaysHowToCast(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		message string
		want    []string
	}{
		{`ERROR: function left(jsonb, integer) does not exist (SQLSTATE 42883)`, []string{"::text", "->>"}},
		{`ERROR: function lower(jsonb) does not exist (SQLSTATE 42883)`, []string{"::text"}},
		{`ERROR: operator does not exist: jsonb ~~ unknown (SQLSTATE 42883)`, []string{"::text", "->>"}},
		{`ERROR: operator does not exist: jsonb ~~* unknown (SQLSTATE 42883)`, []string{"::text"}},
		{`ERROR: operator does not exist: text[] ~~* unknown (SQLSTATE 42883)`, []string{"unnest", "array_to_string"}},
	} {
		hint := schemaErrorHint(c.message, "SELECT 1")
		if strings.Contains(hint, "schema-qualify") {
			t.Fatalf("hint for %q sends the caller to schema-qualify: %q", c.message, hint)
		}
		for _, want := range c.want {
			if !strings.Contains(hint, want) {
				t.Fatalf("hint for %q = %q, want it to name %q", c.message, hint, want)
			}
		}
	}
}

// The long tail of wrong names is mostly a real column with a word added or
// dropped -- operation_type for operation, account_name for account + name,
// value for point_value -- which is out of reach of Postgres' own suggestion.
// A bare `id` was the most common unhinted column guess in the week to
// 2026-10-19 (13 calls, mostly base_gmail.messages and base_slack.users),
// and the key column is named for the relation.
func TestABareIDGuessNamesTheRelationsOwnKeyColumn(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		relation string
		columns  []string
		want     string
	}{
		{"messages", []string{"account", "message_id", "thread_id"}, "message_id"},
		{"users", []string{"account", "team_id", "user_id", "team_user_id"}, "user_id"},
		{"entries", []string{"entry_id", "account"}, "entry_id"},
		{"recordings", []string{"recording_id"}, "recording_id"},
		{"net_worth", []string{"as_of", "total"}, ""},
	} {
		if got := relationKeyColumn(c.relation, c.columns); got != c.want {
			t.Fatalf("relationKeyColumn(%q) = %q, want %q", c.relation, got, c.want)
		}
	}
}

func TestUndefinedColumnErrorNamesColumnsThatShareItsWords(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		missing string
		columns []string
		want    []string
		not     []string
	}{
		{"operation_type", []string{"id", "provider", "operation", "status"}, []string{"operation"}, []string{"status"}},
		{"account_name", []string{"account_id", "account", "name", "kind"}, []string{"account", "name"}, []string{"kind"}},
		{"value", []string{"display_name", "point_type", "point_value", "normalized_value"}, []string{"point_value", "normalized_value"}, []string{"point_type"}},
		{"user_name", []string{"user_id", "username", "text"}, []string{"username"}, []string{"text", "user_id"}},
		{"check_name", []string{"component", "status"}, nil, []string{"component", "status"}},
		// Semantic kinds never cross: timestamps vs booleans, ids vs timestamps, names/types vs ids.
		{"sent_at", []string{"is_sent", "message_at", "body_text"}, nil, []string{"is_sent"}},
		{"message_id", []string{"message_key", "rcs_message_id", "reacted_message_key", "message_at", "message_kind", "body_text"}, []string{"message_key"}, []string{"rcs_message_id", "reacted_message_key", "message_at", "message_kind"}},
		{"event_at", []string{"event_id", "event_uuid", "event_type", "occurred_at"}, nil, []string{"event_id", "event_uuid", "event_type"}},
		{"event_type", []string{"event_id", "kind", "source"}, nil, []string{"event_id"}},
		{"conversation_name", []string{"conversation_id", "text"}, nil, []string{"conversation_id"}},
		{"turn_index", []string{"turn_id", "seq"}, nil, []string{"turn_id"}},
		{"newest_event_status", []string{"status", "event_status", "newest_event_at"}, []string{"status", "event_status"}, []string{"newest_event_at"}},
		{"last_backup_at", []string{"last_backup_label", "last_backup_type", "last_clean_backup_label", "last_clean_backup_at"}, nil, []string{"last_backup_label", "last_backup_type", "last_clean_backup_label", "last_clean_backup_at"}},
		{"deleted", []string{"is_deleted", "deleted_reason"}, []string{"is_deleted"}, nil},
		{"created_at", []string{"created_time", "modified_time"}, []string{"created_time"}, []string{"modified_time"}},
		{"chat_jid", []string{"chat_id", "chat_name"}, []string{"chat_id"}, []string{"chat_name"}},
	} {
		got := similarColumns(c.missing, c.columns)
		joined := "," + strings.Join(got, ",") + ","
		for _, want := range c.want {
			if !strings.Contains(joined, ","+want+",") {
				t.Fatalf("similarColumns(%q) = %v, want %q", c.missing, got, want)
			}
		}
		for _, not := range c.not {
			if strings.Contains(joined, ","+not+",") {
				t.Fatalf("similarColumns(%q) = %v, should not name %q", c.missing, got, not)
			}
		}
	}
}

func TestUndefinedColumnErrorLeadsWithTheSimilarColumns(t *testing.T) {
	t.Parallel()
	const sql = "SELECT operation_type FROM ops.upstream_mutation_operations LIMIT 1"
	runner := fakeRunner{
		results: map[string]RawResult{
			describeColumnsSQL("ops", "upstream_mutation_operations"): {
				Columns: []string{"name", "type"},
				Rows: []map[string]any{
					{"name": "id", "type": "text"},
					{"name": "operation", "type": "text"},
				},
			},
		},
		errs: map[string]error{sql: errors.New(`ERROR: column "operation_type" does not exist (SQLSTATE 42703)`)},
	}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 200})
	resp := svc.ExecuteFull(context.Background(), "mutation kinds", sql, "csv")
	if !strings.Contains(resp.Error, `did you mean ops.upstream_mutation_operations.operation`) {
		t.Fatalf("error should name the similar column, got: %s", resp.Error)
	}
}

func TestDidYouMeanUsesListedSynonymsAndScopesQualifiedAliases(t *testing.T) {
	t.Parallel()
	// Listed synonym (request_id -> id) must win over word-overlap columns
	// like superseded_by_request_id.
	reqSQL := "SELECT request_id FROM ops.upstream_mutation_requests LIMIT 1"
	runner := fakeRunner{
		results: map[string]RawResult{
			describeColumnsSQL("ops", "upstream_mutation_requests"): {
				Columns: []string{"name", "type"},
				Rows: []map[string]any{
					{"name": "id", "type": "text"},
					{"name": "superseded_by_request_id", "type": "text"},
					{"name": "replaces_request_id", "type": "text"},
				},
			},
			describeColumnsSQL("base_slack", "messages"): {
				Columns: []string{"name", "type"},
				Rows: []map[string]any{
					{"name": "user_id", "type": "text"},
					{"name": "username", "type": "text"},
					{"name": "text", "type": "text"},
				},
			},
			describeColumnsSQL("marts_ops", "notifications"): {
				Columns: []string{"name", "type"},
				Rows: []map[string]any{
					{"name": "id", "type": "text"},
					{"name": "event_id", "type": "text"},
				},
			},
			describeColumnsSQL("base_android_messages", "messages"): {
				Columns: []string{"name", "type"},
				Rows: []map[string]any{
					{"name": "message_key", "type": "text"},
					{"name": "rcs_message_id", "type": "text"},
					{"name": "message_at", "type": "timestamp with time zone"},
				},
			},
			describeColumnsSQL("marts_ops", "pgbackrest_health"): {
				Columns: []string{"name", "type"},
				Rows: []map[string]any{
					{"name": "last_full_at", "type": "timestamp with time zone"},
					{"name": "last_diff_at", "type": "timestamp with time zone"},
					{"name": "last_incr_at", "type": "timestamp with time zone"},
					{"name": "last_clean_backup_at", "type": "timestamp with time zone"},
				},
			},
		},
		errs: map[string]error{
			reqSQL: errors.New(`ERROR: column "request_id" does not exist (SQLSTATE 42703)`),
			"SELECT user_name FROM base_slack.messages LIMIT 1":                                                errors.New(`ERROR: column "user_name" does not exist (SQLSTATE 42703)`),
			"SELECT n.message_id FROM marts_ops.notifications n JOIN base_android_messages.messages m ON true": errors.New(`ERROR: column n.message_id does not exist (SQLSTATE 42703)`),
			"SELECT m.message_id FROM base_android_messages.messages m LIMIT 1":                                errors.New(`ERROR: column m.message_id does not exist (SQLSTATE 42703)`),
			"SELECT last_backup_at FROM marts_ops.pgbackrest_health LIMIT 1":                                   errors.New(`ERROR: column "last_backup_at" does not exist (SQLSTATE 42703)`),
		},
	}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 200})

	resp := svc.ExecuteFull(context.Background(), "req", reqSQL, "json")
	if !strings.Contains(resp.Error, "did you mean ops.upstream_mutation_requests.id?") {
		t.Fatalf("expected listed synonym id, got: %s", resp.Error)
	}
	if strings.Contains(resp.Error, "did you mean ops.upstream_mutation_requests.superseded_by_request_id") {
		t.Fatalf("should not suggest unrelated *_request_id columns when listed synonym exists: %s", resp.Error)
	}

	// Explicitly refused synonym (user_name: []) gets its explanatory hint, not a
	// contradictory did-you-mean suggestion.
	resp = svc.ExecuteFull(context.Background(), "user", "SELECT user_name FROM base_slack.messages LIMIT 1", "csv")
	if strings.Contains(resp.Error, "did you mean") {
		t.Fatalf("refused look-alike should not emit did you mean: %s", resp.Error)
	}

	// Qualified n.message_id must not suggest columns from joined table m.
	resp = svc.ExecuteFull(context.Background(), "join", "SELECT n.message_id FROM marts_ops.notifications n JOIN base_android_messages.messages m ON true", "csv")
	if strings.Contains(resp.Error, "did you mean base_android_messages.messages") {
		t.Fatalf("qualified n.message_id should not suggest columns from m: %s", resp.Error)
	}

	// base_android_messages.messages.message_id must suggest message_key, not rcs_message_id.
	resp = svc.ExecuteFull(context.Background(), "android msg", "SELECT m.message_id FROM base_android_messages.messages m LIMIT 1", "csv")
	if !strings.Contains(resp.Error, "did you mean base_android_messages.messages.message_key?") {
		t.Fatalf("expected message_key suggestion, got: %s", resp.Error)
	}
	if strings.Contains(resp.Error, "did you mean base_android_messages.messages.rcs_message_id") {
		t.Fatalf("should not suggest protocol-specific rcs_message_id: %s", resp.Error)
	}

	// pgbackrest_health.last_backup_at must stay an error, never suggest last_clean_backup_at,
	// and point at last_full_at / last_diff_at / last_incr_at.
	resp = svc.ExecuteFull(context.Background(), "backups", "SELECT last_backup_at FROM marts_ops.pgbackrest_health LIMIT 1", "csv")
	if strings.Contains(resp.Error, "did you mean") {
		t.Fatalf("last_backup_at should not suggest last_clean_backup_at: %s", resp.Error)
	}
	if !strings.Contains(resp.Error, "last_full_at") || !strings.Contains(resp.Error, "last_diff_at") || !strings.Contains(resp.Error, "last_incr_at") {
		t.Fatalf("last_backup_at hint should name per-type backup timestamps: %s", resp.Error)
	}
}

// Invented names for the reviewed-write queue, the enrichment agent runs and
// Gmail, each seen in two or more sessions in the week to 2026-10-12, got the
// bare "no such relation" from both `pdw sql` and `pdw columns`.
func TestInventedQueueAndMailRelationsNameTheRealOnes(t *testing.T) {
	t.Parallel()
	for rel, want := range map[string]string{
		"mutations.requests":            "ops.upstream_mutation_requests",
		"mutation_requests":             "ops.upstream_mutation_requests",
		"mutations.operations":          "ops.upstream_mutation_operations",
		"derived_agent_runs.agent_runs": "ops.ai_processing_agent_runs",
		"agent_runs":                    "ops.ai_processing_agent_runs",
		"base_gmail.emails":             "base_gmail.messages",
		"gmail_emails":                  "base_gmail.messages",
	} {
		hint := schemaErrorHint(`ERROR: relation "`+rel+`" does not exist (SQLSTATE 42P01)`, "SELECT * FROM "+rel+" LIMIT 1")
		if !strings.Contains(hint, want) {
			t.Fatalf("sql hint for %q = %q, want it to name %s", rel, hint, want)
		}
		svc := NewService(fakeRunner{results: map[string]RawResult{}}, Options{MaxRows: 5, MaxFieldChars: 100})
		if err := svc.DescribeTable(context.Background(), rel).Results[0].Error; !strings.Contains(err, want) {
			t.Fatalf("describe_table(%q) = %q, want it to name %s", rel, err, want)
		}
	}
}

// event_ts was timeline.events' time column until 2026-10-25, so old
// transcripts, notes and habit keep typing it. The hint names the rename on
// every relation, not just the table.
func TestTheRenamedEventTsColumnPointsAtOccurredAt(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"SELECT event_ts FROM timeline.events ORDER BY event_ts DESC LIMIT 5",
		"SELECT event_ts FROM derived_search.chunks LIMIT 5",
	} {
		hint := schemaErrorHint(`ERROR: column "event_ts" does not exist (SQLSTATE 42703)`, sql)
		if !strings.Contains(hint, "renamed occurred_at") {
			t.Fatalf("hint for %q = %q, want it to name the rename", sql, hint)
		}
	}
	// A search call gets the whole result contract instead, which names it too.
	hint := schemaErrorHint(`ERROR: column "event_ts" does not exist (SQLSTATE 42703)`,
		"SELECT event_ts, title FROM timeline.search_text('invoice', 10)")
	if !strings.Contains(hint, "use occurred_at for time") {
		t.Fatalf("search hint = %q, want it to name occurred_at", hint)
	}
}
