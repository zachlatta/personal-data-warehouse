package query

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

func relationsNamedSQL(name string) string {
	return "SELECT table_schema AS schema, table_name AS name FROM information_schema.tables " +
		"WHERE table_schema = ANY(" + queryableSchemaArraySQL() + ") AND table_name = '" + name + "' " +
		"ORDER BY table_schema"
}

func relationsLikeSQL(pattern string) string {
	return "SELECT table_schema AS schema, table_name AS name FROM information_schema.tables " +
		"WHERE table_schema = ANY(" + queryableSchemaArraySQL() + ") AND table_name LIKE '" + pattern + "' " +
		"ORDER BY table_schema, table_name"
}

func rowEstimateSQLFor(schema, table string) string {
	return "SELECT c.reltuples::bigint AS row_estimate FROM pg_class c " +
		"JOIN pg_namespace n ON n.oid = c.relnamespace " +
		"WHERE n.nspname = '" + schema + "' AND c.relname = '" + table + "' " +
		"AND c.relkind IN ('r', 'p', 'm') AND c.reltuples >= 0"
}

func indexSQLFor(schema, table string) string {
	return "SELECT regexp_replace(pg_get_indexdef(ix.indexrelid), '^.* USING ', '') AS def, " +
		"CASE WHEN ix.indisprimary THEN ' [primary key]' WHEN ix.indisunique THEN ' [unique]' ELSE '' END AS flag " +
		"FROM pg_index ix " +
		"JOIN pg_class i ON i.oid = ix.indexrelid " +
		"JOIN pg_class t ON t.oid = ix.indrelid " +
		"JOIN pg_namespace n ON n.oid = t.relnamespace " +
		"WHERE n.nspname = '" + schema + "' AND t.relname = '" + table + "' " +
		"AND t.relkind IN ('r', 'p', 'm') " +
		"ORDER BY ix.indisprimary DESC, def"
}

func gmailMessagesRunner() fakeRunner {
	return fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("messages"): {
			Columns: []string{"schema", "name"},
			Rows:    []map[string]any{{"schema": "gmail", "name": "messages"}},
		},
		rowEstimateSQLFor("gmail", "messages"): {
			Columns: []string{"row_estimate"},
			Rows:    []map[string]any{{"row_estimate": int64(1234567)}},
		},
		indexSQLFor("gmail", "messages"): {
			Columns: []string{"def", "flag"},
			Rows: []map[string]any{
				{"def": "btree (account, message_id)", "flag": " [primary key]"},
				{"def": "btree (internal_date DESC)", "flag": ""},
			},
		},
		describeColumnsSQL("gmail", "messages"): {
			Columns: []string{"name", "type"},
			Rows: []map[string]any{
				{"name": "account", "type": "text"},
				{"name": "internal_date", "type": "timestamp with time zone"},
				{"name": "is_deleted", "type": "bigint"},
			},
		},
	}}
}

func TestDescribeTableReturnsColumnsIndexesAndRowEstimate(t *testing.T) {
	t.Parallel()
	svc := NewService(gmailMessagesRunner(), Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.DescribeTable(context.Background(), "gmail.messages")

	if len(resp.Results) != 1 {
		t.Fatalf("results length = %d, want 1", len(resp.Results))
	}
	result := resp.Results[0]
	if result.Error != "" {
		t.Fatalf("DescribeTable returned error: %s", result.Error)
	}
	for _, want := range []string{
		"# gmail.messages (~1,234,567 rows, estimated)",
		"# indexes:",
		"#   btree (account, message_id) [primary key]",
		"#   btree (internal_date DESC)",
		"account (text),internal_date (timestamp with time zone),is_deleted (bigint)",
	} {
		if !strings.Contains(result.CSV, want) {
			t.Fatalf("describe_table output missing %q in:\n%s", want, result.CSV)
		}
	}
}

func TestDescribeTablePutsColumnsBeforeIndexesAndElidesLongPredicates(t *testing.T) {
	t.Parallel()
	svc := NewService(gmailMessagesRunner(), Options{MaxRows: 5, MaxFieldChars: 100})
	csv := svc.DescribeTable(context.Background(), "gmail.messages").Results[0].CSV
	columns := strings.Index(csv, "account (text),internal_date")
	indexes := strings.Index(csv, "# indexes:")
	if columns < 0 || indexes < 0 || columns > indexes {
		t.Fatalf("columns must come before the index block (a `head -40` reader cut them off):\n%s", csv)
	}
	long := "btree (account, internal_date DESC) WHERE ((is_deleted = 0) AND ((POSITION(('\"attachmentId\"'::text) IN (payload_json)) > 0) OR (payload_json ~ '\"filename\"'::text))) [unique]"
	got := compactIndexLine(long)
	if len(got) >= len(long) || !strings.HasSuffix(got, "… [unique]") || !strings.HasPrefix(got, "btree (account, internal_date DESC) WHERE ((is_deleted = 0)") {
		t.Fatalf("compactIndexLine = %q", got)
	}
	if compactIndexLine("btree (a, b) [primary key]") != "btree (a, b) [primary key]" {
		t.Fatal("a line without a predicate must be untouched")
	}
}

func TestDescribeTableResolvesUnqualifiedName(t *testing.T) {
	t.Parallel()
	svc := NewService(gmailMessagesRunner(), Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.DescribeTable(context.Background(), "messages")

	if resp.Results[0].Error != "" {
		t.Fatalf("unqualified name should resolve when only one schema has it: %s", resp.Results[0].Error)
	}
	if !strings.Contains(resp.Results[0].CSV, "# gmail.messages") {
		t.Fatalf("expected gmail.messages, got:\n%s", resp.Results[0].CSV)
	}
}

func TestDescribeTableStripsDatabasePrefix(t *testing.T) {
	t.Parallel()
	svc := NewService(gmailMessagesRunner(), Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.DescribeTable(context.Background(), "postgres.gmail.messages")

	if resp.Results[0].Error != "" {
		t.Fatalf("database-qualified name should resolve: %s", resp.Results[0].Error)
	}
}

func TestDescribeTableAmbiguousNameListsCandidates(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("events"): {
			Columns: []string{"schema", "name"},
			Rows: []map[string]any{
				{"schema": "claude_code", "name": "events"},
				{"schema": "timeline", "name": "events"},
			},
		},
	}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.DescribeTable(context.Background(), "events")

	err := resp.Results[0].Error
	if !strings.Contains(err, "ambiguous") ||
		!strings.Contains(err, "claude_code.events") ||
		!strings.Contains(err, "timeline.events") {
		t.Fatalf("ambiguous name should list every candidate, got: %s", err)
	}
}

// A bare "no such relation" is what produced the retry loops the whole change
// set targets, so every miss has to hand back something concrete to try next.
func TestDescribeTableUnknownRelationSuggestsNearMatches(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("message"): {Columns: []string{"schema", "name"}},
		relationsLikeSQL("%message%"): {
			Columns: []string{"schema", "name"},
			Rows: []map[string]any{
				{"schema": "apple_messages", "name": "messages"},
				{"schema": "gmail", "name": "messages"},
			},
		},
	}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.DescribeTable(context.Background(), "message")

	err := resp.Results[0].Error
	if !strings.Contains(err, "apple_messages.messages") || !strings.Contains(err, "gmail.messages") {
		t.Fatalf("unknown relation should suggest near matches, got: %s", err)
	}
}

func TestDescribeTableAnswersTimelineSearchFunctions(t *testing.T) {
	t.Parallel()
	// describe_table('timeline.search_text') used to dead-end with "no relation
	// named timeline.search_text" — the search entry points are functions, so
	// information_schema misses them, and there was no way to discover their
	// signature or output shape. Real sessions then guessed both and failed.
	runner := fakeRunner{results: map[string]RawResult{}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	for _, name := range []string{
		"timeline.search_text",
		"search_text",
		"timeline.search_text_exact",
		"timeline.search_hybrid",
		"timeline.context",
	} {
		resp := svc.DescribeTable(context.Background(), name)
		if resp.Results[0].Error != "" {
			t.Fatalf("%s should be a successful catalog response, got error: %s", name, resp.Results[0].Error)
		}
		msg := resp.Results[0].CSV
		if !strings.Contains(msg, "function, not a relation") {
			t.Fatalf("%s should describe the function, got: %s", name, msg)
		}
		if !strings.Contains(msg, "(") || !strings.Contains(msg, "returns") {
			t.Fatalf("%s should carry a signature and return shape, got: %s", name, msg)
		}
	}

	resp := svc.DescribeTable(context.Background(), "timeline.search_text")
	msg := resp.Results[0].CSV
	for _, want := range []string{
		"query text",
		"max_results integer DEFAULT 50",
		"sources text[] DEFAULT NULL",
		"since timestamptz DEFAULT NULL",
		"occurred_at",
		"source_table",
	} {
		if !strings.Contains(msg, want) {
			t.Fatalf("search_text description missing %q, got: %s", want, msg)
		}
	}
	hybrid := describeFunction("timeline.search_hybrid")
	if strings.Contains(hybrid, "query_embedding_alt") || !strings.Contains(hybrid, "priorities text[]") {
		t.Fatalf("hybrid signature is stale: %s", hybrid)
	}

	// A bare "context" stays a relation lookup — the name is far too generic to
	// assume the timeline function.
	respContext := svc.DescribeTable(context.Background(), "context")
	if strings.Contains(respContext.Results[0].CSV, "function, not a relation") {
		t.Fatalf("bare 'context' must not resolve to the timeline function, got: %s", respContext.Results[0].CSV)
	}
}

func TestDescribeTableKnownWrongNameIsRemapped(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("slack_channels"):    {Columns: []string{"schema", "name"}},
		relationsLikeSQL("%slack\\_channels%"): {Columns: []string{"schema", "name"}},
	}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.DescribeTable(context.Background(), "slack_channels")

	if err := resp.Results[0].Error; !strings.Contains(err, "slack.conversations") {
		t.Fatalf("known wrong name should be remapped, got: %s", err)
	}
}

func TestDescribeTableWrongSchemaNamesTheRightOne(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("widgets"): {
			Columns: []string{"schema", "name"},
			Rows:    []map[string]any{{"schema": "base_gmail", "name": "widgets"}},
		},
		relationsLikeSQL("%widgets%"): {
			Columns: []string{"schema", "name"},
			Rows:    []map[string]any{{"schema": "base_gmail", "name": "widgets"}},
		},
	}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.DescribeTable(context.Background(), "base_slack.widgets")

	if err := resp.Results[0].Error; !strings.Contains(err, "base_gmail.widgets") {
		t.Fatalf("wrong schema should name where the table actually lives, got: %s", err)
	}
}

// A pre-reorganization physical name is answered with its current location
// rather than a guess, so a query written against the old layout self-corrects
// in one step.
func TestDescribeTablePreReorgNameNamesItsNewLocation(t *testing.T) {
	t.Parallel()
	svc := NewService(fakeRunner{results: map[string]RawResult{}}, Options{MaxRows: 5, MaxFieldChars: 100})
	for old, want := range map[string]string{
		"gmail.messages":          "base_gmail.messages",
		"marts.finance_net_worth": "marts_finance.net_worth",
		"photos.assets":           "derived_photos.assets",
		"slack.sync_state":        "ops.slack_sync_state",
	} {
		resp := svc.DescribeTable(context.Background(), old)
		if err := resp.Results[0].Error; !strings.Contains(err, want) {
			t.Fatalf("describe_table(%q) should point at %s, got: %s", old, want, err)
		}
	}
}

func TestDescribeTableRejectsBlankAndMalformedInput(t *testing.T) {
	t.Parallel()
	svc := NewService(fakeRunner{results: map[string]RawResult{}}, Options{MaxRows: 5, MaxFieldChars: 100})

	for _, relation := range []string{"", "   ", "gmail.messages WHERE 1=1", "gmail.'messages'"} {
		resp := svc.DescribeTable(context.Background(), relation)
		if resp.Results[0].Error == "" {
			t.Fatalf("expected an error for %q", relation)
		}
	}
}

// Views carry no planner row estimate; the heading must simply omit it rather
// than claim zero rows.
func TestDescribeTableOmitsRowCountForViews(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("gmail_threads"): {
			Columns: []string{"schema", "name"},
			Rows:    []map[string]any{{"schema": "marts_inbox", "name": "gmail_threads"}},
		},
		rowEstimateSQLFor("marts_inbox", "gmail_threads"): {Columns: []string{"row_estimate"}},
		indexSQLFor("marts_inbox", "gmail_threads"):       {Columns: []string{"def", "flag"}},
		describeColumnsSQL("marts_inbox", "gmail_threads"): {
			Columns: []string{"name", "type"},
			Rows:    []map[string]any{{"name": "thread_id", "type": "text"}},
		},
	}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.DescribeTable(context.Background(), "marts_inbox.gmail_threads")

	csv := resp.Results[0].CSV
	if !strings.Contains(csv, "# marts_inbox.gmail_threads\n") {
		t.Fatalf("view heading should carry no row estimate, got:\n%s", csv)
	}
	if strings.Contains(csv, "rows, estimated") {
		t.Fatalf("view heading should not claim a row estimate, got:\n%s", csv)
	}
	if strings.Contains(csv, "# indexes:") {
		t.Fatalf("view heading should not emit an empty index block, got:\n%s", csv)
	}
}

// The wrong column names in real transcripts are a long tail of one-offs
// (chat_jid, text_content, rowid, institution_name, ...), so a remap table can
// never cover them. Answering the miss with the relation's real columns is the
// only response that scales.
func TestUndefinedColumnErrorListsTheRelationsRealColumns(t *testing.T) {
	t.Parallel()
	const sql = "SELECT chat_jid FROM whatsapp.messages LIMIT 1"
	runner := fakeRunner{
		results: map[string]RawResult{
			describeColumnsSQL("whatsapp", "messages"): {
				Columns: []string{"name", "type"},
				Rows: []map[string]any{
					{"name": "account", "type": "text"},
					{"name": "chat_id", "type": "text"},
					{"name": "message_at", "type": "timestamp with time zone"},
				},
			},
		},
		errs: map[string]error{sql: errors.New(`ERROR: column "chat_jid" does not exist (SQLSTATE 42703)`)},
	}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.ExecuteFull(context.Background(), "Which chat?", sql, "csv")

	if !strings.Contains(resp.Error, "columns on whatsapp.messages: account, chat_id, message_at") {
		t.Fatalf("error should list the relation's real columns, got: %s", resp.Error)
	}
}

// A join now gets every relation's columns (see
// TestUndefinedColumnErrorListsEveryJoinedRelationsColumns), but a relation the
// catalog probe cannot read must contribute nothing rather than an empty
// "columns on x:" that reads as "this table has no columns".
func TestUndefinedColumnErrorOmitsRelationsItCannotRead(t *testing.T) {
	t.Parallel()
	const sql = "SELECT ts FROM slack.messages JOIN gmail.messages ON true"
	runner := fakeRunner{
		errs: map[string]error{sql: errors.New(`ERROR: column "ts" does not exist (SQLSTATE 42703)`)},
	}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	resp := svc.ExecuteFull(context.Background(), "When?", sql, "csv")

	if strings.Contains(resp.Error, "columns on") {
		t.Fatalf("unreadable relations should contribute no column list, got: %s", resp.Error)
	}
}

func TestSoleRelationInSQL(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"SELECT 1 FROM gmail.messages LIMIT 1":                         "gmail.messages",
		"select * from \"whatsapp\".\"messages\" where 1=1":            "whatsapp.messages",
		"SELECT 1 FROM gmail.messages m JOIN gmail.messages n ON true": "gmail.messages",
		"SELECT 1 FROM slack.messages JOIN gmail.messages ON true":     "",
		"SELECT 1":               "",
		"SELECT 1 FROM messages": "",
	}
	for sql, want := range cases {
		ref, ok := soleRelationInSQL(sql)
		got := ""
		if ok {
			got = ref.DisplayName()
		}
		if got != want {
			t.Fatalf("soleRelationInSQL(%q) = %q, want %q", sql, got, want)
		}
	}
}

// The ops relations the query role may read (catalog query_access app_only:
// the mutation queue, agent runs, the health tables) are hidden from
// schema_overview but are not secret, and `pdw sql` reads them. Nine sessions
// in the week to 2026-10-12 checked a reviewed write's status with
// `pdw columns ops.upstream_mutation_operations`, were told it did not exist,
// and then guessed column names against the real table.
func TestDescribeTableDescribesAQueryReadableOpsRelation(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]RawResult{
		describeColumnsSQL("ops", "upstream_mutation_operations"): {
			Columns: []string{"name", "type"},
			Rows: []map[string]any{
				{"name": "request_id", "type": "text"},
				{"name": "operation", "type": "text"},
				{"name": "status", "type": "text"},
			},
		},
	}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	for _, relation := range []string{"ops.upstream_mutation_operations", "upstream_mutation_operations"} {
		result := svc.DescribeTable(context.Background(), relation).Results[0]
		if result.Error != "" {
			t.Fatalf("describe_table(%q) refused a relation the query role reads: %s", relation, result.Error)
		}
		if !strings.Contains(result.CSV, "# ops.upstream_mutation_operations") || !strings.Contains(result.CSV, "request_id (text),operation (text),status (text)") {
			t.Fatalf("describe_table(%q) = \n%s", relation, result.CSV)
		}
	}
}

func TestDescribeTableStillRefusesADeniedOpsRelation(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]RawResult{
		describeColumnsSQL("ops", "gmail_sync_state"): {
			Columns: []string{"name", "type"},
			Rows:    []map[string]any{{"name": "account", "type": "text"}},
		},
	}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	if result := svc.DescribeTable(context.Background(), "ops.gmail_sync_state").Results[0]; result.Error == "" {
		t.Fatalf("a denied ops relation must not be described:\n%s", result.CSV)
	}
}

func describeColumn(name string) RawResult {
	return RawResult{Columns: []string{"name", "type"}, Rows: []map[string]any{{"name": name, "type": "text"}}}
}

func TestDescribeTableReadableOpsTwins(t *testing.T) {
	t.Parallel()
	views := map[string]bool{}
	for _, obj := range warehouse.Objects {
		if obj.Schema == "marts_ops" && obj.Kind == "view" && obj.Discoverable && obj.QueryAccess == "public" {
			views[obj.Name] = true
		}
	}
	tested := map[string]bool{}
	for _, hidden := range warehouse.QueryReadableHiddenRelations() {
		name := hidden.Name
		if hidden.Schema != "ops" || !views[name] {
			continue
		}
		tested[name] = true
		t.Run(name, func(t *testing.T) {
			runner := fakeRunner{results: map[string]RawResult{
				relationsNamedSQL(name): {
					Columns: []string{"schema", "name"},
					Rows:    []map[string]any{{"schema": "marts_ops", "name": name}},
				},
				describeColumnsSQL("ops", name):       describeColumn("raw_column"),
				describeColumnsSQL("marts_ops", name): describeColumn("view_column"),
			}}
			svc := NewService(runner, Options{})
			raw := svc.DescribeTable(t.Context(), "ops."+name).Results[0]
			if raw.Error != "" || !strings.HasPrefix(raw.CSV, "# ops."+name+"\n") ||
				!strings.Contains(raw.CSV, "raw_column (text)") || strings.Contains(raw.CSV, "view_column") ||
				!strings.Contains(raw.CSV, "# Public view: marts_ops."+name+"\n") {
				t.Errorf("qualified name should describe the table and name the view:\n%s", raw.CSV)
			}
			bare := svc.DescribeTable(t.Context(), name).Results[0]
			if bare.Error != "" || !strings.HasPrefix(bare.CSV, "# marts_ops."+name+"\n") ||
				!strings.Contains(bare.CSV, "view_column (text)") || strings.Contains(bare.CSV, "raw_column") {
				t.Errorf("bare name should describe the public view:\n%s", bare.CSV)
			}
		})
	}
	for _, name := range []string{"pipeline_health", "mart_view_health", "collation_health", "pgbackrest_health", "search_health"} {
		if !tested[name] {
			t.Errorf("missing readable ops table and public view for %s", name)
		}
	}
}

func TestDescribeTableDeniedOpsReadViews(t *testing.T) {
	t.Parallel()
	for name, view := range map[string]string{
		"uploader_heartbeats":          "marts_ops.pipeline_health",
		"search_request_timings":       "marts_ops.search_request_latency",
		"github_sync_state":            "marts_ops.pipeline_health",
		"whoop_private_sync_state":     "marts_ops.pipeline_health",
		"source_upstream_observations": "marts_ops.source_upstream_health",
	} {
		runner := fakeRunner{results: map[string]RawResult{
			describeColumnsSQL("ops", name): describeColumn("denied_column"),
		}}
		got := NewService(runner, Options{}).DescribeTable(t.Context(), "ops."+name).Results[0]
		for _, message := range []string{got.Error, got.CSV} {
			if !strings.Contains(message, "ops."+name+" is read through "+view) ||
				!strings.Contains(message, "describe_table") || !strings.Contains(message, "pdw columns "+view) ||
				strings.Contains(message, "denied_column") {
				t.Errorf("ops.%s should point to %s without columns: %s", name, view, message)
			}
		}
	}
}

func TestDescribeTableIntelligenceMiss(t *testing.T) {
	t.Parallel()
	svc := NewService(fakeRunner{}, Options{})
	for _, relation := range []string{"base_intelligence.workflow_runs", "intelligence.workflow_runs"} {
		got := svc.DescribeTable(t.Context(), relation).Results[0]
		for _, message := range []string{got.Error, got.CSV} {
			if !strings.Contains(message, "no relation named "+relation) || !strings.Contains(message, "base_intelligence holds only synced tables") ||
				!strings.Contains(message, "intelligence__describe_table") || !strings.Contains(message, "connection_call") || !strings.Contains(message, "pdw call") {
				t.Errorf("%s should point to the connected tool on both surfaces: %s", relation, message)
			}
		}
	}
}

func TestDescribeTableOpsControls(t *testing.T) {
	t.Parallel()
	match := RawResult{Columns: []string{"schema", "name"}, Rows: []map[string]any{{"schema": "marts_ops", "name": "agent_usage"}}}
	runner := fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("agent_usage"):                          match,
		relationsLikeSQL(`%agent\_usage%`):                        match,
		describeColumnsSQL("ops", "upstream_mutation_operations"): describeColumn("raw_column"),
		describeColumnsSQL("ops", "search_schema_state"):          describeColumn("denied_column"),
		describeColumnsSQL("ops", "agent_usage"):                  describeColumn("denied_column"),
	}}
	svc := NewService(runner, Options{})
	raw := svc.DescribeTable(t.Context(), "ops.upstream_mutation_operations").Results[0]
	if raw.Error != "" || !strings.Contains(raw.CSV, "raw_column (text)") || strings.Contains(raw.CSV, "marts_ops.") {
		t.Errorf("unexpected description for readable table without a twin: %s", raw.CSV)
	}
	denied := svc.DescribeTable(t.Context(), "ops.search_schema_state").Results[0]
	if denied.Error == "" || strings.Contains(denied.Error+denied.CSV, "marts_ops.") || strings.Contains(denied.CSV, "denied_column") {
		t.Errorf("unexpected response for denied table without a view: %s", denied.CSV)
	}
	twin := svc.DescribeTable(t.Context(), "ops.agent_usage").Results[0]
	if !strings.Contains(twin.Error, "Closest matches: marts_ops.agent_usage") || strings.Contains(twin.CSV, "denied_column") {
		t.Errorf("unexpected response for denied table with a twin: %s", twin.CSV)
	}
}

func TestDescribeTableOpsWithoutPublicLookup(t *testing.T) {
	t.Parallel()
	for _, err := range []error{nil, errors.New("lookup failed")} {
		runner := fakeRunner{
			errs: map[string]error{
				relationsNamedSQL("pipeline_health"):   err,
				relationsNamedSQL("github_sync_state"): err,
			},
			results: map[string]RawResult{
				describeColumnsSQL("ops", "pipeline_health"):   describeColumn("raw_column"),
				describeColumnsSQL("ops", "github_sync_state"): describeColumn("denied_column"),
			},
		}
		svc := NewService(runner, Options{})
		raw := svc.DescribeTable(t.Context(), "ops.pipeline_health").Results[0]
		if raw.Error != "" || !strings.Contains(raw.CSV, "raw_column (text)") || !strings.Contains(raw.CSV, "marts_ops.pipeline_health") {
			t.Errorf("missing table or public view with lookup error %v: %s", err, raw.CSV)
		}
		denied := svc.DescribeTable(t.Context(), "ops.github_sync_state").Results[0]
		if denied.Error == "" || !strings.Contains(denied.CSV, "marts_ops.pipeline_health") || strings.Contains(denied.CSV, "denied_column") {
			t.Errorf("unexpected denial with lookup error %v: %s", err, denied.CSV)
		}
	}
}

func TestDescribeTableQualifiedOpsNames(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("pipeline_health"): {
			Columns: []string{"schema", "name"},
			Rows:    []map[string]any{{"schema": "marts_ops", "name": "pipeline_health"}},
		},
		describeColumnsSQL("ops", "pipeline_health"): describeColumn("raw_column"),
	}}
	svc := NewService(runner, Options{})
	for _, relation := range []string{"OPS.Pipeline_Health", `"ops"."pipeline_health"`, "postgres.ops.pipeline_health", "ops.pipeline_health;"} {
		got := svc.DescribeTable(t.Context(), relation).Results[0]
		if got.Error != "" || !strings.HasPrefix(got.CSV, "# ops.pipeline_health\n") || !strings.Contains(got.CSV, "raw_column (text)") {
			t.Errorf("%s should describe ops.pipeline_health: %s", relation, got.CSV)
		}
	}
}

func TestDescribeRecoveryHintsNameBothSurfaces(t *testing.T) {
	t.Parallel()
	svc := NewService(gmailMessagesRunner(), Options{MaxRows: 5, MaxFieldChars: 100})
	for _, relation := range []string{"", "base_gmail.", "zzzzzzzzzzzz"} {
		got := svc.DescribeTable(context.Background(), relation).Results[0].Error
		if !strings.Contains(got, "schema_overview") || !strings.Contains(got, "pdw schema") {
			t.Errorf("%q: %s", relation, got)
		}
		if relation != "zzzzzzzzzzzz" && !strings.Contains(got, "pdw columns base_gmail.messages") {
			t.Errorf("missing describe CLI example: %s", got)
		}
	}
}

// Nine sessions in the week to 2026-11-23 ran `pdw columns
// marts_calendar.events` and were offered Android notification and screen
// time relations, alphabetically first among the tables named events.
func TestDescribeTableMartsCalendarEventsNamesTheCalendarRelations(t *testing.T) {
	t.Parallel()
	svc := NewService(fakeRunner{results: map[string]RawResult{}}, Options{MaxRows: 5, MaxFieldChars: 100})
	err := svc.DescribeTable(context.Background(), "marts_calendar.events").Results[0].Error
	if !strings.Contains(err, "base_google_calendar.events") || !strings.Contains(err, "marts_calendar.events_with_voice_memos") {
		t.Fatalf("marts_calendar.events should point at the calendar relations, got: %s", err)
	}
}

func TestDescribeTableRanksNearMatchesFromTheRequestedDomainFirst(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("meetings"): {Columns: []string{"schema", "name"}},
		relationsLikeSQL("%meetings%"): {
			Columns: []string{"schema", "name"},
			Rows: []map[string]any{
				{"schema": "base_android_notifications", "name": "meetings_seen"},
				{"schema": "base_android_screen_time", "name": "meetings_apps"},
				{"schema": "base_google_calendar", "name": "meetings"},
				{"schema": "marts_calendar", "name": "meetings_with_voice_memos"},
			},
		},
	}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	err := svc.DescribeTable(context.Background(), "marts_calendar.meetings").Results[0].Error
	calendar := strings.Index(err, "base_google_calendar.meetings")
	mart := strings.Index(err, "marts_calendar.meetings_with_voice_memos")
	android := strings.Index(err, "base_android_notifications.meetings_seen")
	if calendar < 0 || mart < 0 || android < 0 || calendar > android || mart > android {
		t.Fatalf("calendar-domain matches should come first, got: %s", err)
	}
}
