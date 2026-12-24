package query

import (
	"context"
	"database/sql"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

type plainRunner struct{ db *sql.DB }

func (r plainRunner) Query(ctx context.Context, statement string, _ int) (RawResult, error) {
	rows, err := r.db.QueryContext(ctx, statement)
	if err != nil {
		return RawResult{}, withPostgresDiagnostics(err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		return RawResult{}, err
	}
	result := RawResult{Columns: columns}
	for rows.Next() {
		values, targets := make([]any, len(columns)), make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		if err := rows.Scan(targets...); err != nil {
			return RawResult{}, err
		}
		row := map[string]any{}
		for i, column := range columns {
			row[column] = values[i]
		}
		result.Rows = append(result.Rows, row)
	}
	return result, withPostgresDiagnostics(rows.Err())
}

// The corrections depend on where Postgres says an error is and how it words
// it, so these run against the real server and schema. tests/test_sql_corrections.py
// provides the database.
func TestCorrectionsAgainstPostgres(t *testing.T) {
	url := os.Getenv("PDW_CORRECTIONS_TEST_URL")
	if url == "" {
		t.Skip("PDW_CORRECTIONS_TEST_URL is not set; tests/test_sql_corrections.py runs this")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	svc := NewService(plainRunner{db}, Options{})

	for asked, want := range map[string]string{
		"SELECT count(*) FILTER (WHERE ts > now() - interval '30 days') n, max(ts) FROM base_slack.messages WHERE user_id = 'U1'":        "SELECT count(*) FILTER (WHERE message_datetime > now() - interval '30 days') n, max(message_datetime) FROM base_slack.messages WHERE user_id = 'U1'",
		"SELECT max(x) FROM (SELECT to_timestamp(ts::double precision) x FROM base_slack.messages) t":                                    "SELECT max(x) FROM (SELECT to_timestamp(message_ts::double precision) x FROM base_slack.messages) t",
		"SELECT u.name, (SELECT max(m.ts) FROM base_slack.messages m WHERE m.user_id = u.id) FROM base_slack.users u":                    "SELECT u.name, (SELECT max(m.message_datetime) FROM base_slack.messages m WHERE m.user_id = u.user_id) FROM base_slack.users u",
		"SELECT max(_synced_at) FROM base_slack.messages":                                                                                "SELECT max(synced_at) FROM base_slack.messages",
		"SELECT 1 FROM base_slack.messages WHERE NOT is_deleted AND coalesce(is_thread_reply, false) = false":                            "SELECT 1 FROM base_slack.messages WHERE NOT (is_deleted <> 0) AND coalesce(is_thread_reply, 0) = 0",
		"SELECT 1 FROM base_slack.messages WHERE is_deleted IS NOT TRUE":                                                                 "SELECT 1 FROM base_slack.messages WHERE (is_deleted <> 0) IS NOT TRUE",
		"SELECT 1 FROM base_slack.messages WHERE coalesce(is_deleted, false)":                                                            "SELECT 1 FROM base_slack.messages WHERE (coalesce(is_deleted, 0) <> 0)",
		"SELECT raw_json->'profile'->>'title' FROM base_slack.users":                                                                     "SELECT raw_json::jsonb->'profile'->>'title' FROM base_slack.users",
		"SELECT 1 FROM ops.mutation_requests WHERE context_json ILIKE '%x%'":                                                             "SELECT 1 FROM ops.upstream_mutation_requests WHERE context_json::text ILIKE '%x%'",
		"SELECT regexp_replace('see a{300}', 'a{0,300}', 'b{300}')":                                                                      "SELECT regexp_replace('see a{300}', 'a{0,255}a{0,45}', 'b{300}')",
		"SELECT regexp_match('ab', 'a.{0,300}')":                                                                                         "SELECT regexp_match('ab', 'a.{0,255}.{0,45}')",
		"SELECT 'a' AS src, min(event_ts) AS lo FROM base_claude_code.events UNION ALL SELECT 'b', min(event_ts) FROM base_argon.events": "SELECT 'a' AS src, min(occurred_at) AS lo FROM base_claude_code.events UNION ALL SELECT 'b', min(occurred_at) FROM base_argon.events",
		"SELECT id, origin, text FROM base_intelligence.bot_messages WHERE id = 1":                                                       "SELECT message_id, origin_class, body FROM base_intelligence.bot_messages WHERE message_id = 1",
		"SELECT max(ingested_at) FROM base_slack.messages":                                                                               "SELECT max(synced_at) FROM base_slack.messages",
		"SELECT max(synced_at) FROM base_claude_code.events":                                                                             "SELECT max(ingested_at) FROM base_claude_code.events",
	} {
		resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv")
		if resp.Error != "" || resp.CorrectedSQL != want || len(resp.Corrections) == 0 {
			t.Errorf("%s\n got  %q\n want %q\n error %s", asked, resp.CorrectedSQL, want, resp.Error)
		}
		checked := svc.ExecuteFull(context.Background(), "q", asked, "json")
		if checked.Rows != nil || !strings.Contains(checked.Error, want) {
			t.Errorf("check only: %s\n error %s", asked, checked.Error)
		}
	}

	// A split repeat matches exactly the strings the long one would.
	for _, c := range []struct {
		length int
		want   string
	}{{0, "true"}, {255, "true"}, {256, "true"}, {300, "true"}, {301, "false"}} {
		sql := "SELECT 'a' || repeat('x', " + strconv.Itoa(c.length) + ") || 'b' ~ '^a.{0,300}b$' AS hit"
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", sql, "csv"); resp.Rows != "hit\n"+c.want {
			t.Errorf("length %d: %v %s", c.length, resp.Rows, resp.Error)
		}
	}

	// The split pattern has to find what the long one describes. Go's engine
	// takes the long repeat as it stands, so it says what that is.
	for _, c := range []struct{ pattern, unit, before, after string }{
		{`^\d{0,300}$`, "7", "", ""},
		{`a.{0,300}b`, "x", "ca", "bc"},
		{`a[^b]{10,600}b`, "é", "a", "b"},
		{`\w{300}`, "w", "- ", " -"},
		{`x{300,400}`, "x", "y", "y"},
		{`[\s\S]{260,}`, "\n", "", ""},
		{`<.{0,300}?>`, "z", "<", ">>"},
		{`(k{0,300})(k*)!`, "k", "", "!"},
		{`\.{0,300}\{`, ".", "q", "{"},
	} {
		long := regexp.MustCompile(c.pattern)
		for _, n := range []int{0, 1, 10, 254, 255, 256, 259, 260, 299, 300, 301, 400, 401, 600, 601} {
			text := c.before + strings.Repeat(c.unit, n) + c.after
			want := "none"
			if found := long.FindStringSubmatch(text); found != nil {
				want = strings.Join(found[min(1, len(found)-1):], "|")
			}
			asked := "SELECT coalesce(array_to_string(regexp_match(" + warehouse.SQLString(text) + ", '" + c.pattern + "'), '|'), 'none') = " + warehouse.SQLString(want) + " AS same"
			if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.Rows != "same\ntrue" || len(resp.Corrections) != 1 {
				t.Errorf("%s on %d characters: %v %s", c.pattern, n, resp.Rows, resp.Error)
			}
		}
	}

	for _, refused := range []string{
		// Each of these once ran as a statement with another answer.
		`SELECT repeat('7',280) ~ E'^\\d{0,300}$'`,
		`SELECT repeat('A',280) ~ '^\u0041{0,300}$'`,
		`SELECT repeat('A',280) ~ '^\x41{0,300}$'`,
		"SELECT to_timestamp(nullif(edited_ts,'')::float) AS ts FROM base_slack.messages WHERE ts > now() - interval '1 day'",
		"SELECT thread_ts AS ts FROM base_slack.messages WHERE ts <> ''",
		"SELECT 1 FROM base_slack.messages WHERE ts::text LIKE '17%'",
		"SELECT 1 FROM base_ai.messages",
		"SELECT 1 FROM finance.transactions",
		"SELECT body FROM timeline.events",
		"SELECT nonsense FROM base_slack.messages",
		"WITH m AS (SELECT text FROM base_slack.messages) SELECT ts FROM m",
		"SELECT s.ts FROM (SELECT text FROM base_slack.messages) s",
		"SELECT 1 FROM base_slack.messages m WHERE EXISTS (SELECT 1 FROM base_slack.users WHERE ts > now())",
		"SELECT 1 FROM base_nowhere.things",
	} {
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", refused, "csv"); resp.Error == "" || resp.CorrectedSQL != "" {
			t.Errorf("%s was corrected to %q", refused, resp.CorrectedSQL)
		}
	}
}
