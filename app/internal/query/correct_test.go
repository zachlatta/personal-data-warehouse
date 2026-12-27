package query

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// schemaRunner answers like Postgres for one statement chain: each failing
// statement has the error the server gives it, positioned at `at` (the
// at-th occurrence, 1-based), and column lookups come from columns.
type schemaRunner struct {
	columns map[string][]string
	fails   map[string]error
	ran     []string
}

func (r *schemaRunner) Query(_ context.Context, sql string, _ int) (RawResult, error) {
	for relation, columns := range r.columns {
		schema, name, _ := strings.Cut(relation, ".")
		if sql == describeColumnsSQL(schema, name) {
			rows := make([]map[string]any, 0, len(columns))
			for _, column := range columns {
				rows = append(rows, map[string]any{"name": column, "type": "text"})
			}
			return RawResult{Columns: []string{"name", "type"}, Rows: rows}, nil
		}
	}
	if strings.Contains(sql, "pg_attribute") || strings.Contains(sql, "pg_class") {
		return RawResult{}, nil
	}
	r.ran = append(r.ran, sql)
	if err := r.fails[sql]; err != nil {
		return RawResult{}, err
	}
	return RawResult{Columns: []string{"n"}, Rows: []map[string]any{{"n": int64(1)}}}, nil
}

func pgErrorAt(sql, code, message, needle string, occurrence int) error {
	offset := 0
	for range occurrence {
		next := strings.Index(sql[offset:], needle)
		if next < 0 {
			panic("needle not in statement: " + needle)
		}
		offset += next + 1
	}
	return &pgconn.PgError{Severity: "ERROR", Code: code, Message: message, Position: int32(len([]rune(sql[:offset-1])) + 1)}
}

func missingColumn(sql, ref string, occurrence int) error {
	message := `column "` + ref + `" does not exist`
	if strings.Contains(ref, ".") {
		message = "column " + ref + " does not exist"
	}
	return pgErrorAt(sql, "42703", message, ref, occurrence)
}

var correctionColumns = map[string][]string{
	"base_slack.messages":              {"account", "conversation_id", "message_ts", "message_datetime", "user_id", "username", "text", "is_deleted", "raw_json", "synced_at"},
	"base_slack.users":                 {"user_id", "name", "is_deleted", "raw_json"},
	"base_slack.conversations":         {"conversation_id", "name", "created_at"},
	"timeline.events":                  {"occurred_at", "priority", "snippet", "search_text"},
	"ops.upstream_mutation_requests":   {"id", "status", "title", "superseded_by_request_id", "replaces_request_id"},
	"marts_ops.pipeline_health":        {"pipeline", "status", "last_write_at", "last_run_at"},
	"marts_messages.messages":          {"source", "message_id", "message_at", "sender", "body_text"},
	"base_intelligence.bot_messages":   {"account", "message_id", "bot_id", "origin_class", "body", "created_at", "ingested_at"},
	"base_claude_code.events":          {"source", "session_id", "event_uuid", "device", "seq", "occurred_at", "text", "ingested_at"},
	"base_argon.events":                {"source", "session_id", "event_uuid", "device", "seq", "occurred_at", "text", "ingested_at"},
	"base_gmail.messages":              {"account", "message_id", "internal_date", "from_address", "subject", "synced_at"},
	"marts_ops.source_upstream_health": {"pipeline", "scope", "status", "observed_at"},
	"marts_ops.agent_usage":            {"source", "sessions", "search_first_rate"},
	"marts_ops.mcp_connection_health":  {"connection", "status", "status_changed_at"},
}

func newCorrectionService(fails map[string]error) (*Service, *schemaRunner) {
	runner := &schemaRunner{columns: correctionColumns, fails: fails}
	return NewService(runner, Options{}), runner
}

func TestAWrongColumnWithOneMeaningIsCorrectedAndSaid(t *testing.T) {
	t.Parallel()
	asked := "SELECT max(ts) FROM base_slack.messages WHERE ts > now() - interval '30 days' AND text <> 'ts'"
	step := "SELECT max(message_datetime) FROM base_slack.messages WHERE ts > now() - interval '30 days' AND text <> 'ts'"
	want := "SELECT max(message_datetime) FROM base_slack.messages WHERE message_datetime > now() - interval '30 days' AND text <> 'ts'"
	svc, _ := newCorrectionService(map[string]error{
		asked: missingColumn(asked, "ts", 1),
		step:  pgErrorAt(step, "42703", `column "ts" does not exist`, "ts >", 1),
	})
	resp := svc.ExecuteFullCorrected(context.Background(), "newest?", asked, "csv")
	if resp.Error != "" {
		t.Fatalf("error: %s", resp.Error)
	}
	if resp.CorrectedSQL != want {
		t.Fatalf("corrected = %q", resp.CorrectedSQL)
	}
	if resp.SQL != asked {
		t.Fatalf("the statement that was asked must stay visible: %q", resp.SQL)
	}
	if len(resp.Corrections) != 1 || resp.Corrections[0] != "ts -> message_datetime (base_slack.messages)" {
		t.Fatalf("corrections = %q", resp.Corrections)
	}
}

// A caller that cannot show the correction beside the rows gets the error and
// the corrected statement, never rows for a statement it did not send.
func TestACallerThatCannotShowTheCorrectionGetsItInTheError(t *testing.T) {
	t.Parallel()
	asked := "SELECT channel_id FROM base_slack.messages LIMIT 1"
	want := "SELECT conversation_id FROM base_slack.messages LIMIT 1"
	svc, runner := newCorrectionService(map[string]error{asked: missingColumn(asked, "channel_id", 1)})
	resp := svc.ExecuteFull(context.Background(), "where?", asked, "json")
	if resp.Error == "" || resp.Rows != nil || resp.CorrectedSQL != "" {
		t.Fatalf("got rows for a corrected statement: %+v", resp)
	}
	if !strings.Contains(resp.Error, want) || !strings.HasPrefix(resp.Error, "ERROR: ") {
		t.Fatalf("error does not carry the corrected statement: %s", resp.Error)
	}
	for _, ran := range runner.ran {
		if ran == want {
			t.Fatal("the corrected statement was run for a caller that did not allow it")
		}
	}
}

// The check plans with EXPLAIN in front, and Postgres counts positions from
// there: the second name must still be found.
func TestTheCheckedCorrectionFindsEveryName(t *testing.T) {
	t.Parallel()
	asked := "SELECT max(ts) FROM base_slack.messages WHERE channel_id = 'C1'"
	step := strings.Replace(asked, "ts)", "message_datetime)", 1)
	want := strings.Replace(step, "channel_id", "conversation_id", 1)
	explained := "EXPLAIN " + step
	svc, _ := newCorrectionService(map[string]error{
		asked:     missingColumn(asked, "ts", 1),
		explained: missingColumn(explained, "channel_id", 1),
	})
	resp := svc.ExecuteFull(context.Background(), "q", asked, "json")
	if !strings.Contains(resp.Error, want) || !strings.Contains(resp.Error, "channel_id -> conversation_id") {
		t.Fatalf("error = %s", resp.Error)
	}
	plan := "EXPLAIN SELECT channel_id FROM base_slack.messages"
	svc, _ = newCorrectionService(map[string]error{plan: missingColumn(plan, "channel_id", 1)})
	if resp := svc.ExecuteFull(context.Background(), "q", plan, "json"); strings.Contains(resp.Error, "corrected") {
		t.Fatalf("an EXPLAIN cannot be checked with EXPLAIN: %s", resp.Error)
	}
}

func TestCorrectionResolvesTheRelationThroughAliasesAndSubqueries(t *testing.T) {
	t.Parallel()
	asked := "SELECT u.name, (SELECT max(m.ts) FROM base_slack.messages m WHERE m.user_id = u.user_id) FROM base_slack.users u"
	want := strings.Replace(asked, "m.ts", "m.message_datetime", 1)
	svc, _ := newCorrectionService(map[string]error{asked: missingColumn(asked, "m.ts", 1)})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != want {
		t.Fatalf("corrected = %q, error %q", resp.CorrectedSQL, resp.Error)
	}

	joined := "SELECT c.name FROM base_slack.messages m JOIN base_slack.conversations c ON c.id = m.conversation_id"
	want = strings.Replace(joined, "c.id", "c.conversation_id", 1)
	svc, _ = newCorrectionService(map[string]error{joined: missingColumn(joined, "c.id", 1)})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", joined, "csv"); resp.CorrectedSQL != want {
		t.Fatalf("corrected = %q, error %q", resp.CorrectedSQL, resp.Error)
	}
}

func TestASearchFunctionsColumnsAreKnown(t *testing.T) {
	t.Parallel()
	asked := "SELECT s.actor FROM timeline.search_text('lease', 20) s"
	want := strings.Replace(asked, "s.actor", "s.who", 1)
	svc, _ := newCorrectionService(map[string]error{asked: missingColumn(asked, "s.actor", 1)})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != want {
		t.Fatalf("corrected = %q, error %q", resp.CorrectedSQL, resp.Error)
	}
}

// An unqualified name in a join is written back qualified, so it can only bind
// to the relation the correction is about.
func TestAnUnqualifiedNameInAJoinIsQualified(t *testing.T) {
	t.Parallel()
	asked := "SELECT ts FROM base_slack.messages m JOIN base_slack.users u ON u.user_id = m.user_id"
	want := strings.Replace(asked, "SELECT ts", "SELECT m.message_datetime", 1)
	svc, _ := newCorrectionService(map[string]error{asked: missingColumn(asked, "ts", 1)})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != want {
		t.Fatalf("corrected = %q, error %q", resp.CorrectedSQL, resp.Error)
	}
}

// The second type of the same instant is tried only when the first does not
// fit the expression around it.
func TestTheOtherTypeOfTheSameInstantIsTried(t *testing.T) {
	t.Parallel()
	asked := "SELECT to_timestamp(ts::float) FROM base_slack.messages"
	first := strings.Replace(asked, "ts::", "message_datetime::", 1)
	want := strings.Replace(asked, "ts::", "message_ts::", 1)
	svc, _ := newCorrectionService(map[string]error{
		asked: pgErrorAt(asked, "42703", `column "ts" does not exist`, "ts::", 1),
		first: pgErrorAt(first, "42846", "cannot cast type timestamp with time zone to double precision", "::", 1),
	})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != want {
		t.Fatalf("corrected = %q, error %q", resp.CorrectedSQL, resp.Error)
	}
}

// Every refusal: a name with two meanings, a name whose relation is not
// certain, and a statement that still fails after the correction.
func TestAnUncertainNameIsNeverCorrected(t *testing.T) {
	t.Parallel()
	for name, asked := range map[string]struct{ sql, ref string }{
		"two meanings":        {"SELECT body FROM timeline.events", "body"},
		"another fact":        {"SELECT user_name FROM base_slack.messages", "user_name"},
		"no equivalent":       {"SELECT last_success_at FROM marts_ops.pipeline_health", "last_success_at"},
		"a CTE in scope":      {"WITH x AS (SELECT 1 AS a) SELECT ts FROM base_slack.messages, x", "ts"},
		"a subquery's column": {"SELECT s.ts FROM (SELECT text FROM base_slack.messages) s", "s.ts"},
		"outer relation only": {"SELECT 1 FROM base_slack.messages m WHERE EXISTS (SELECT 1 FROM base_slack.users u WHERE channel_id = 'C1')", "channel_id"},
		// A joined relation that could be meant leaves no sole owner.
		"refused by a joined relation":   {"SELECT sent_at FROM marts_messages.messages m JOIN base_slack.messages s ON s.text = m.body_text", "sent_at"},
		"refused by the last joined":     {"SELECT sent_at FROM base_slack.messages s JOIN marts_messages.messages m ON s.text = m.body_text", "sent_at"},
		"a joined relation's own id":     {"SELECT id FROM base_slack.messages m JOIN base_slack.users u ON u.name = m.username", "id"},
		"a joined relation not readable": {"SELECT ts FROM base_slack.messages m JOIN base_gmail.messages g ON g.subject = m.text", "ts"},
	} {
		svc, _ := newCorrectionService(map[string]error{asked.sql: missingColumn(asked.sql, asked.ref, 1)})
		resp := svc.ExecuteFullCorrected(context.Background(), "q", asked.sql, "csv")
		if resp.Error == "" || resp.CorrectedSQL != "" || len(resp.Corrections) != 0 {
			t.Errorf("%s: corrected %q", name, resp.CorrectedSQL)
		}
	}
}

func TestAStatementThatStillFailsSaysBothProblemsAtOnce(t *testing.T) {
	t.Parallel()
	asked := "SELECT channel_id, nonsense FROM base_slack.messages"
	step := strings.Replace(asked, "channel_id", "conversation_id", 1)
	svc, _ := newCorrectionService(map[string]error{
		asked: missingColumn(asked, "channel_id", 1),
		step:  missingColumn(step, "nonsense", 1),
	})
	resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv")
	for _, want := range []string{`column "channel_id" does not exist`, "channel_id -> conversation_id", `column "nonsense" does not exist`} {
		if !strings.Contains(resp.Error, want) {
			t.Errorf("error lacks %q: %s", want, resp.Error)
		}
	}
	if resp.CorrectedSQL != "" || resp.Rows != nil {
		t.Fatalf("a failed correction returned something: %+v", resp)
	}
}

func TestAWrongRelationWithOneRealNameIsCorrected(t *testing.T) {
	t.Parallel()
	asked := "SELECT id, status FROM ops.mutation_requests WHERE status = 'pending'"
	want := strings.Replace(asked, "ops.mutation_requests", "ops.upstream_mutation_requests", 1)
	svc, _ := newCorrectionService(map[string]error{
		asked: pgErrorAt(asked, "42P01", `relation "ops.mutation_requests" does not exist`, "ops.mutation", 1),
	})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != want {
		t.Fatalf("corrected = %q, error %q", resp.CorrectedSQL, resp.Error)
	}
	unknown := "SELECT 1 FROM workflows.workflow_runs"
	svc, _ = newCorrectionService(map[string]error{
		unknown: pgErrorAt(unknown, "42P01", `relation "workflows.workflow_runs" does not exist`, "workflows.", 1),
	})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", unknown, "csv"); resp.Error == "" || resp.CorrectedSQL != "" {
		t.Fatalf("a relation PDW does not have was corrected to %q", resp.CorrectedSQL)
	}
}

// Flags are integer 0/1. The rewrite means exactly what the boolean spelling
// meant, NULL included.
func TestBooleanSpellingsOfIntegerFlagsAreCorrected(t *testing.T) {
	t.Parallel()
	const relation = "FROM base_slack.messages m WHERE "
	for _, c := range []struct{ asked, want, code, message, needle string }{
		{relation + "NOT m.is_deleted", relation + "NOT (m.is_deleted <> 0)", "42804", "argument of NOT must be type boolean, not type bigint", "m.is_deleted"},
		{relation + "is_deleted = false", relation + "is_deleted = 0", "42883", "operator does not exist: bigint = boolean", "= false"},
		{relation + "coalesce(is_deleted, false)", relation + "coalesce(is_deleted, 0)", "42804", "COALESCE types bigint and boolean cannot be matched", "false"},
		{relation + "coalesce(is_deleted, 0)", relation + "(coalesce(is_deleted, 0) <> 0)", "42804", "argument of WHERE must be type boolean, not type bigint", "coalesce"},
		{relation + "raw_json->>'a' = 'b'", relation + "raw_json::jsonb->>'a' = 'b'", "42883", "operator does not exist: text ->> unknown", "->>"},
	} {
		asked, want := "SELECT 1 "+c.asked, "SELECT 1 "+c.want
		svc, _ := newCorrectionService(map[string]error{asked: pgErrorAt(asked, c.code, c.message, c.needle, 1)})
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != want {
			t.Errorf("%s\n got %q (%s)", asked, resp.CorrectedSQL, resp.Error)
		}
	}
	// Not a bare flag: `is_deleted + 1` keeps its error.
	asked := "SELECT 1 " + relation + "NOT is_deleted + 1"
	svc, _ := newCorrectionService(map[string]error{asked: pgErrorAt(asked, "42804", "argument of NOT must be type boolean, not type bigint", "is_deleted", 1)})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != "" {
		t.Fatalf("an expression was wrapped: %q", resp.CorrectedSQL)
	}
}

func TestRegexRepeatsPast255AreSplitExactly(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		`a.{0,300}b`:    `a.{0,255}.{0,45}b`,
		`.{0,300}?x`:    `.{0,255}?.{0,45}?x`,
		`[^"]{10,600}`:  `[^"]{10,255}[^"]{0,255}[^"]{0,90}`,
		`\w{300}`:       `\w{255}\w{45}`,
		`[\s\S]{260,}`:  `[\s\S]{255}[\s\S]{5,}`,
		`x{300,400}`:    `x{255}x{45,145}`,
		`.{0,40}.{1,2}`: `.{0,40}.{1,2}`,
	} {
		if got, ok := splitRegexRepeats(in); got != want || ok != (in != want) {
			t.Errorf("splitRegexRepeats(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
	for _, in := range []string{`(ab){0,300}`, `.{0,90000}`} {
		if got, ok := splitRegexRepeats(in); ok {
			t.Errorf("splitRegexRepeats(%q) = %q; a group or a huge repeat must be left alone", in, got)
		}
	}

	asked := `SELECT substring(text from 'a.{0,300}') FROM base_slack.messages WHERE text ~ 'b.{0,256}' AND username <> 'c.{0,300}'`
	want := `SELECT substring(text from 'a.{0,255}.{0,45}') FROM base_slack.messages WHERE text ~ 'b.{0,255}.{0,1}' AND username <> 'c.{0,300}'`
	svc, _ := newCorrectionService(map[string]error{
		asked: &pgconn.PgError{Severity: "ERROR", Code: "2201B", Message: "invalid regular expression: invalid repetition count(s)"},
	})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != want {
		t.Fatalf("corrected = %q, error %q", resp.CorrectedSQL, resp.Error)
	}
}

// Positions are characters, not bytes, and a name inside a comment or a
// string is not the name.
func TestCorrectionPositionsAreCharacters(t *testing.T) {
	t.Parallel()
	asked := "SELECT 'é→', /* ts */ ts FROM base_slack.messages"
	want := "SELECT 'é→', /* ts */ message_datetime FROM base_slack.messages"
	svc, _ := newCorrectionService(map[string]error{asked: missingColumn(asked, "ts", 2)})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != want {
		t.Fatalf("corrected = %q, error %q", resp.CorrectedSQL, resp.Error)
	}
}

func TestMCPStatementsAreCorrectedAndScriptsAreNot(t *testing.T) {
	t.Parallel()
	asked := "SELECT channel_id FROM base_slack.messages"
	fails := map[string]error{asked: missingColumn(asked, "channel_id", 1)}
	svc, _ := newCorrectionService(fails)
	resp := svc.ExecuteBatchFull(context.Background(), []Statement{{Question: "q", SQL: asked, AllowCorrections: true}}, "csv").Results[0]
	if resp.Error != "" || len(resp.Corrections) != 1 || resp.CorrectedSQL == "" {
		t.Fatalf("MCP statement: %+v", resp)
	}
	resp = svc.ExecuteBatchFull(context.Background(), []Statement{{Question: "q", SQL: asked}}, "csv").Results[0]
	if resp.Error == "" {
		t.Fatalf("a caller that did not allow corrections got rows: %+v", resp)
	}
}

// Which relation an ambiguous name means is the author's choice, so it is
// never corrected, only explained.
func TestAnAmbiguousNameSaysHowToWriteIt(t *testing.T) {
	t.Parallel()
	for message, want := range map[string]string{
		`ERROR: column reference "created_at" is ambiguous (SQLSTATE 42702)`:                        "alias.created_at",
		`ERROR: common column name "account" appears more than once in left table (SQLSTATE 42702)`: "ON a.account = b.account",
	} {
		if got := queryErrorWithHint(message, "SELECT 1"); !strings.HasPrefix(got, message) || !strings.Contains(got, want) {
			t.Errorf("%s\n lacks %q", got, want)
		}
	}
}

func TestBaseAIConversationEventTablesCorrectEventTSAcrossUnion(t *testing.T) {
	t.Parallel()
	asked := "SELECT 'a' AS src, min(event_ts) AS lo FROM base_claude_code.events UNION ALL SELECT 'b', min(event_ts) FROM base_argon.events"
	step1 := strings.Replace(asked, "min(event_ts)", "min(occurred_at)", 1)
	want := strings.ReplaceAll(asked, "min(event_ts)", "min(occurred_at)")
	svc, _ := newCorrectionService(map[string]error{
		asked: missingColumn(asked, "event_ts", 1),
		step1: missingColumn(step1, "event_ts", 1),
	})
	resp := svc.ExecuteFullCorrected(context.Background(), "range", asked, "csv")
	if resp.Error != "" || resp.CorrectedSQL != want {
		t.Fatalf("got %q (err %q), want %q", resp.CorrectedSQL, resp.Error, want)
	}
}

func TestUnionOutputAliasInOneArmDoesNotBlockOtherArm(t *testing.T) {
	t.Parallel()
	asked := "SELECT occurred_at AS ts FROM base_claude_code.events UNION ALL SELECT ts FROM base_argon.events"
	want := "SELECT occurred_at AS ts FROM base_claude_code.events UNION ALL SELECT occurred_at FROM base_argon.events"
	svc, _ := newCorrectionService(map[string]error{
		asked: pgErrorAt(asked, "42703", `column "ts" does not exist`, "ts FROM base_argon", 1),
	})
	resp := svc.ExecuteFullCorrected(context.Background(), "union alias", asked, "csv")
	if resp.Error != "" || resp.CorrectedSQL != want {
		t.Fatalf("got %q (err %q), want %q", resp.CorrectedSQL, resp.Error, want)
	}
}

func TestBotMessagesIDOriginAndTextAllCorrect(t *testing.T) {
	t.Parallel()
	asked := "SELECT id, origin, text FROM base_intelligence.bot_messages WHERE id = 1"
	step1 := strings.Replace(asked, "SELECT id", "SELECT message_id", 1)
	step2 := strings.Replace(step1, "origin", "origin_class", 1)
	step3 := strings.Replace(step2, "text", "body", 1)
	want := strings.Replace(step3, "WHERE id", "WHERE message_id", 1)
	svc, _ := newCorrectionService(map[string]error{
		asked: missingColumn(asked, "id", 1),
		step1: missingColumn(step1, "origin", 1),
		step2: missingColumn(step2, "text", 1),
		step3: pgErrorAt(step3, "42703", `column "id" does not exist`, "id = 1", 1),
	})
	resp := svc.ExecuteFullCorrected(context.Background(), "bot msgs", asked, "csv")
	if resp.Error != "" || resp.CorrectedSQL != want {
		t.Fatalf("got %q (err %q), want %q", resp.CorrectedSQL, resp.Error, want)
	}
}

func TestPartialCorrectionNamesOuterSynonymAndAvoidsDuplicateColumnList(t *testing.T) {
	t.Parallel()
	asked := "SELECT id, nonexistent FROM base_intelligence.bot_messages"
	step := strings.Replace(asked, "id", "message_id", 1)
	svc, _ := newCorrectionService(map[string]error{
		asked: missingColumn(asked, "id", 1),
		step:  missingColumn(step, "nonexistent", 1),
	})
	resp := svc.ExecuteFullCorrected(context.Background(), "bot msgs", asked, "csv")
	if !strings.Contains(resp.Error, "did you mean base_intelligence.bot_messages.message_id?") {
		t.Fatalf("outer error should name listed synonym message_id: %s", resp.Error)
	}
	if !strings.Contains(resp.Error, "id -> message_id") || !strings.Contains(resp.Error, `column "nonexistent" does not exist`) {
		t.Fatalf("error should report both the partial correction and remaining miss: %s", resp.Error)
	}
	if strings.Count(resp.Error, "columns on base_intelligence.bot_messages:") != 1 {
		t.Fatalf("column list should appear once, not twice: %s", resp.Error)
	}
}

// A first error that is not about a column lists none, so the column the
// corrected statement still misses must bring the list itself.
func TestPartialCorrectionListsColumnsTheFirstErrorDidNot(t *testing.T) {
	t.Parallel()
	asked := "SELECT nonexistent FROM base_slack.messages WHERE NOT is_deleted"
	step := "SELECT nonexistent FROM base_slack.messages WHERE NOT (is_deleted <> 0)"
	svc, _ := newCorrectionService(map[string]error{
		asked: pgErrorAt(asked, "42804", "argument of NOT must be type boolean, not type bigint", "is_deleted", 1),
		step:  missingColumn(step, "nonexistent", 1),
	})
	resp := svc.ExecuteFullCorrected(context.Background(), "flag then column", asked, "csv")
	if strings.Count(resp.Error, "columns on base_slack.messages:") != 1 {
		t.Fatalf("column list should appear once: %s", resp.Error)
	}
}

func TestSyncedAtAndIngestedAtInterchangeWhenOnlyOneExists(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ asked, missing, want string }{
		{
			"SELECT max(ingested_at) FROM base_gmail.messages",
			"ingested_at",
			"SELECT max(synced_at) FROM base_gmail.messages",
		},
		{
			"SELECT max(synced_at) FROM base_claude_code.events",
			"synced_at",
			"SELECT max(ingested_at) FROM base_claude_code.events",
		},
	} {
		svc, _ := newCorrectionService(map[string]error{c.asked: missingColumn(c.asked, c.missing, 1)})
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", c.asked, "csv"); resp.Error != "" || resp.CorrectedSQL != c.want {
			t.Errorf("%s: got %q (err %q), want %q", c.asked, resp.CorrectedSQL, resp.Error, c.want)
		}
	}
	// Ambiguous across two joined tables that both have synced_at: refused.
	ambig := "SELECT ingested_at FROM base_slack.messages m JOIN base_gmail.messages g ON g.subject = m.text"
	svc, _ := newCorrectionService(map[string]error{ambig: missingColumn(ambig, "ingested_at", 1)})
	if resp := svc.ExecuteFullCorrected(context.Background(), "q", ambig, "csv"); resp.CorrectedSQL != "" {
		t.Fatalf("ambiguous synced_at join was corrected to %q", resp.CorrectedSQL)
	}
}

func TestNewSameFactSynonymsCorrect(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ asked, code, msg, needle, want string }{
		{
			"SELECT source, status FROM marts_ops.source_upstream_health",
			"42703", `column "source" does not exist`, "source",
			"SELECT pipeline, status FROM marts_ops.source_upstream_health",
		},
		{
			"SELECT agent, sessions FROM marts_ops.agent_usage",
			"42703", `column "agent" does not exist`, "agent",
			"SELECT source, sessions FROM marts_ops.agent_usage",
		},
		{
			"SELECT name, status FROM marts_ops.mcp_connection_health",
			"42703", `column "name" does not exist`, "name",
			"SELECT connection, status FROM marts_ops.mcp_connection_health",
		},
		{
			"SELECT s.body_text FROM timeline.search_text('needle', 10) s",
			"42703", "column s.body_text does not exist", "s.body_text",
			"SELECT s.text FROM timeline.search_text('needle', 10) s",
		},
	} {
		svc, _ := newCorrectionService(map[string]error{c.asked: pgErrorAt(c.asked, c.code, c.msg, c.needle, 1)})
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", c.asked, "csv"); resp.Error != "" || resp.CorrectedSQL != c.want {
			t.Errorf("%s: got %q (err %q), want %q", c.asked, resp.CorrectedSQL, resp.Error, c.want)
		}
	}
}
