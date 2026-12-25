package query

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// missingColumnMessage is the error a caller gets for ref, which Postgres
// reports at its occurrence-th use.
func missingColumnMessage(sql, ref string, occurrence int) string {
	svc, _ := newCorrectionService(nil)
	return svc.queryErrorMessage(context.Background(), missingColumn(sql, ref, occurrence), sql)
}

// A column asked of a CTE or a subquery is answered with what that returns and
// with the table under it, never with the other tables of the statement. The
// first suggestion is the one an agent takes, so each case pins it.
func TestAMissingColumnOfACTEOrSubqueryIsAnsweredFromItsSelectList(t *testing.T) {
	for name, c := range map[string]struct {
		sql, ref string
		want     []string
		not      []string
	}{
		"CTE used directly": {
			"WITH x AS (SELECT user_id, text FROM base_slack.messages) SELECT x.message_ts FROM x JOIN base_gmail.messages g ON true", "x.message_ts",
			[]string{"x is a CTE", "it returns only user_id, text.", "did you mean base_slack.messages.message_ts? That column has to be added inside x,"},
			[]string{"base_gmail", "columns on"},
		},
		"CTE with an alias": {
			"WITH x AS (SELECT user_id, message_datetime FROM base_slack.messages) SELECT m.ts FROM x AS m JOIN base_slack.users u ON true", "m.ts",
			[]string{"m is the CTE x", "it returns only user_id, message_datetime.", "did you mean m.message_datetime?)"},
			[]string{"base_slack", "columns on"},
		},
		"renamed inside the CTE": {
			"WITH x AS (SELECT message_datetime AS sent, count(*) n FROM base_slack.messages GROUP BY 1) SELECT x.message_datetime FROM x", "x.message_datetime",
			[]string{"it returns only sent, n.", "did you mean x.sent?)"}, []string{"added inside"},
		},
		"a synonym renamed inside the CTE": {
			"WITH x AS (SELECT message_datetime AS sent FROM base_slack.messages) SELECT x.ts FROM x", "x.ts",
			[]string{"did you mean x.sent?)"}, nil,
		},
		"a synonym the CTE leaves out": {
			"WITH x AS (SELECT user_id FROM base_slack.messages) SELECT x.ts FROM x", "x.ts",
			[]string{"did you mean base_slack.messages.message_datetime / base_slack.messages.message_ts? That column has to be added inside x,"}, nil,
		},
		"a similar name in the CTE": {
			"WITH x AS (SELECT 1 AS point_value, 2 AS other) SELECT x.value FROM x", "x.value",
			[]string{"did you mean x.point_value?)"}, nil,
		},
		"a refused look-alike": {
			"WITH x AS (SELECT username FROM base_slack.messages) SELECT x.user_name FROM x", "x.user_name",
			[]string{"it returns only username."}, []string{"did you mean"},
		},
		"nothing like it": {
			"WITH x AS (SELECT user_id FROM base_slack.users) SELECT x.colour FROM x JOIN base_gmail.messages g ON true", "x.colour",
			[]string{"it returns only user_id.", "columns on base_slack.users, which x reads: user_id, name"}, []string{"did you mean", "base_gmail"},
		},
		"nested CTEs": {
			"WITH a AS (SELECT user_id, text FROM base_slack.messages), b AS (SELECT user_id FROM a) SELECT b.is_deleted FROM b", "b.is_deleted",
			[]string{"it returns only user_id.", "did you mean base_slack.messages.is_deleted? That column has to be added inside a, then inside b,"}, nil,
		},
		"a WITH inside a CTE": {
			"WITH a AS (SELECT 1 AS wrong), b AS (WITH a AS (SELECT user_id AS who FROM base_slack.users) SELECT * FROM a) SELECT b.nope FROM b", "b.nope",
			[]string{"it returns only who.", "base_slack.users"}, []string{"wrong"},
		},
		"asked inside another CTE": {
			"WITH a AS (SELECT text FROM base_slack.messages), b AS (SELECT a.synced_at FROM a) SELECT * FROM b JOIN base_gmail.messages g ON true", "a.synced_at",
			[]string{"a is a CTE", "did you mean base_slack.messages.synced_at?"}, []string{"base_gmail"},
		},
		"a CTE named like a real table": {
			"WITH messages AS (SELECT account FROM base_gmail.messages) SELECT messages.subject FROM messages", "messages.subject",
			[]string{"messages is a CTE", "it returns only account.", "did you mean base_gmail.messages.subject? That column has to be added inside messages,"}, nil,
		},
		"SELECT * inside the CTE": {
			"WITH x AS (SELECT * FROM base_slack.users) SELECT x.deleted FROM x JOIN base_gmail.messages g ON true", "x.deleted",
			[]string{"it returns only user_id, name, is_deleted, raw_json.", "did you mean x.is_deleted?)"}, []string{"columns on", "base_gmail"},
		},
		"SELECT t.* beside another table": {
			"WITH x AS (SELECT u.*, m.text AS said FROM base_slack.users u JOIN base_slack.messages m USING (user_id)) SELECT x.message_ts FROM x", "x.message_ts",
			[]string{"it returns only user_id, name, is_deleted, raw_json, said.", "did you mean base_slack.messages.message_ts?"}, nil,
		},
		"SELECT * from what cannot be read": {
			"WITH x AS (SELECT * FROM unnest(ARRAY[1,2]) n) SELECT x.ts FROM x JOIN base_gmail.messages g ON true", "x.ts",
			[]string{"x is a CTE", "cannot be told from the statement"}, []string{"did you mean", "base_gmail", "columns on"},
		},
		"a column list": {
			"WITH x(who, said) AS (SELECT user_id, text FROM base_slack.messages) SELECT x.user_id FROM x", "x.user_id",
			[]string{"it returns only who, said.", "did you mean x.who?)"}, nil,
		},
		"a short column list": {
			"WITH x(who) AS (SELECT user_id, text FROM base_slack.messages) SELECT x.nope FROM x", "x.nope",
			[]string{"it returns only who, text."}, nil,
		},
		"a column list longer than the select list": {
			"WITH x(a, b, c) AS (SELECT user_id FROM base_slack.messages) SELECT x.nope FROM x", "x.nope",
			[]string{"cannot be told"}, []string{"did you mean"},
		},
		"a column list on the alias": {
			"WITH x AS (SELECT user_id, text FROM base_slack.messages) SELECT m.text FROM x AS m(who, said)", "m.text",
			[]string{"it returns only who, said.", "did you mean m.said?)"}, nil,
		},
		"a recursive CTE": {
			"WITH RECURSIVE x AS (SELECT user_id, 1 AS depth FROM base_slack.users UNION ALL SELECT x.user_id, depth + 1 FROM x) SELECT x.name FROM x", "x.name",
			[]string{"it returns only user_id, depth.", "did you mean base_slack.users.name? That column has to be added inside x,"}, nil,
		},
		"asked inside the recursive CTE": {
			"WITH RECURSIVE x(n) AS (VALUES (1) UNION ALL SELECT x.m + 1 FROM x) SELECT * FROM x", "x.m",
			[]string{"x is a CTE", "it returns only n."}, nil,
		},
		"a recursive CTE with a CYCLE clause": {
			"WITH RECURSIVE x AS (SELECT user_id FROM base_slack.users UNION ALL SELECT user_id FROM x) CYCLE user_id SET looped USING path, y AS (SELECT 1 AS a) SELECT x.nope FROM x, y", "x.nope",
			[]string{"cannot be told"}, []string{"did you mean"},
		},
		"a subquery": {
			"SELECT s.name FROM (SELECT user_id FROM base_slack.users) AS s JOIN base_slack.conversations c ON true", "s.name",
			[]string{"s is a subquery", "it returns only user_id.", "did you mean base_slack.users.name? That column has to be added inside s,"}, []string{"conversations"},
		},
		"a subquery without AS": {
			"SELECT s.ts FROM (SELECT m.message_datetime FROM base_slack.messages m) s", "s.ts",
			[]string{"did you mean s.message_datetime?)"}, nil,
		},
		"a subquery in a subquery": {
			"SELECT o.name FROM (SELECT i.user_id FROM (SELECT user_id FROM base_slack.users) i) o", "o.name",
			[]string{"added inside i, then inside o,"}, nil,
		},
		"a subquery reading a CTE": {
			"WITH x AS (SELECT user_id FROM base_slack.users) SELECT s.name FROM (SELECT * FROM x) s", "s.name",
			[]string{"it returns only user_id.", "added inside x, before s can return it."}, nil,
		},
		"a LATERAL subquery": {
			"SELECT l.ts FROM base_slack.users u LEFT JOIN LATERAL (SELECT max(message_datetime) AS newest FROM base_slack.messages m WHERE m.user_id = u.user_id) l ON true", "l.ts",
			[]string{"l is a subquery", "it returns only newest."}, []string{"base_slack.users"},
		},
		"a subquery of parenthesized arms": {
			"SELECT s.name FROM ((SELECT user_id FROM base_slack.users) UNION (SELECT user_id FROM base_slack.messages)) s", "s.name",
			[]string{"it returns only user_id.", "did you mean base_slack.users.name? That column has to be added inside s,"}, nil,
		},
		"SELECT * in the inner CTE": {
			"WITH a AS (SELECT * FROM base_slack.messages), b AS (SELECT user_id FROM a) SELECT b.is_deleted FROM b", "b.is_deleted",
			[]string{"did you mean base_slack.messages.is_deleted? That column has to be added inside b, before b can return it.)"}, []string{"inside a"},
		},
		"the column in the inner CTE": {
			"WITH a AS (SELECT user_id, is_deleted FROM base_slack.messages), b AS (SELECT user_id FROM a) SELECT b.is_deleted FROM b", "b.is_deleted",
			[]string{"did you mean base_slack.messages.is_deleted? That column has to be added inside b, before b can return it.)"}, []string{"inside a"},
		},
		"SELECT * in the inner subquery": {
			"SELECT s.is_deleted FROM (SELECT user_id FROM (SELECT * FROM base_slack.messages) i) s", "s.is_deleted",
			[]string{"did you mean base_slack.messages.is_deleted? That column has to be added inside s, before s can return it.)"}, []string{"inside i"},
		},
		"SELECT * in the outer CTE": {
			"WITH a AS (SELECT user_id FROM base_slack.messages), b AS (SELECT * FROM a) SELECT b.is_deleted FROM b", "b.is_deleted",
			[]string{"added inside a, before b can return it.)"}, []string{"inside b"},
		},
		"renamed two levels down": {
			"WITH a AS (SELECT message_datetime AS sent FROM base_slack.messages), b AS (SELECT sent FROM a) SELECT b.message_datetime FROM b", "b.message_datetime",
			[]string{"did you mean b.sent?)"}, []string{"has to be added"},
		},
		"a synonym renamed two levels down": {
			"WITH a AS (SELECT message_datetime AS sent FROM base_slack.messages), b AS (SELECT q.sent AS at FROM a q) SELECT b.ts FROM b", "b.ts",
			[]string{"did you mean b.at?)"}, []string{"has to be added"},
		},
		"a synonym renamed under SELECT *": {
			"WITH a AS (SELECT message_datetime AS sent FROM base_slack.messages), b AS (SELECT * FROM a) SELECT b.ts FROM b", "b.ts",
			[]string{"did you mean b.sent?)"}, []string{"has to be added"},
		},
		"renamed inside, then left out": {
			"WITH a AS (SELECT user_id, message_datetime AS sent FROM base_slack.messages), b AS (SELECT user_id FROM a) SELECT b.ts FROM b", "b.ts",
			[]string{"did you mean a.sent? That column has to be added inside b, before b can return it.)"}, []string{"inside a", "message_ts"},
		},
		"renamed and renamed back, then left out": {
			"WITH a AS (SELECT message_datetime AS sent FROM base_slack.messages), b AS (SELECT sent AS message_datetime FROM a), c AS (SELECT 1 AS n FROM b) SELECT c.message_datetime FROM c", "c.message_datetime",
			[]string{"did you mean b.message_datetime? That column has to be added inside c, before c can return it.)"}, []string{"a.sent"},
		},
		"another table's column of the renamed name": {
			"WITH a AS (SELECT user_id, message_datetime AS sent FROM base_slack.messages), b AS (SELECT o.sent FROM a JOIN (SELECT 1 AS sent) o ON true) SELECT b.user_id FROM b", "b.user_id",
			[]string{"added inside b, before b can return it.)"}, []string{"inside a", "did you mean b."},
		},
		"computed in the inner CTE": {
			"WITH a AS (SELECT user_id, count(*) AS total FROM base_slack.messages GROUP BY 1), b AS (SELECT user_id FROM a) SELECT b.total FROM b", "b.total",
			[]string{"did you mean a.total? That column has to be added inside b, before b can return it.)"}, []string{"inside a"},
		},
		"two ways to the table, one with the column": {
			"WITH a AS (SELECT user_id FROM base_slack.messages), c AS (SELECT * FROM base_slack.messages), b AS (SELECT a.user_id FROM a JOIN c USING (user_id)) SELECT b.is_deleted FROM b", "b.is_deleted",
			[]string{"added inside b, before b can return it.)"}, []string{"inside a", "inside c"},
		},
		"an inner CTE that cannot be read": {
			"WITH a AS (SELECT m.user_id, n.* FROM base_slack.messages m, unnest(ARRAY[1]) n), b AS (SELECT user_id FROM a) SELECT b.is_deleted FROM b", "b.is_deleted",
			[]string{"added inside b, before b can return it. Check whether a already returns it"}, []string{"inside a"},
		},
		"a CTE that cannot be read over a table with the column": {
			"WITH x AS (SELECT m.user_id, n.* FROM base_slack.messages m, unnest(ARRAY[1]) n) SELECT x.is_deleted FROM x", "x.is_deleted",
			[]string{"did you mean base_slack.messages.is_deleted? Check whether x already returns it"}, []string{"has to be added"},
		},
		"an aggregate that keeps the name": {
			"WITH x AS (SELECT user_id, max(message_datetime) AS message_datetime FROM base_slack.messages GROUP BY 1) SELECT x.ts FROM x", "x.ts",
			[]string{"it returns only user_id, message_datetime.", "did you mean x.message_datetime?)"}, []string{"has to be added", "base_slack"},
		},
		"an expression that keeps the name": {
			"WITH x AS (SELECT (message_datetime AT TIME ZONE 'utc') AS message_datetime FROM base_slack.messages) SELECT x.ts FROM x", "x.ts",
			[]string{"did you mean x.message_datetime?)"}, []string{"has to be added", "base_slack"},
		},
		"an aggregate that keeps the name, left out above": {
			"WITH a AS (SELECT user_id, max(message_datetime) AS message_datetime FROM base_slack.messages GROUP BY 1), b AS (SELECT user_id FROM a) SELECT b.ts FROM b", "b.ts",
			[]string{"did you mean a.message_datetime? That column has to be added inside b,"}, []string{"inside a"},
		},
		"a VALUES list": {
			"SELECT v.id FROM (VALUES (1, 'a'), (2, 'b')) AS v(n, label) JOIN base_slack.users u ON true", "v.id",
			[]string{"v is a subquery", "it returns only n, label."}, []string{"did you mean", "base_slack"},
		},
		"quoted names": {
			`WITH "x" AS (SELECT user_id AS "Who" FROM base_slack.users) SELECT "x".name FROM "x"`, "x.name",
			[]string{"it returns only Who.", "did you mean base_slack.users.name?"}, nil,
		},
	} {
		t.Run(name, func(t *testing.T) {
			needle := c.ref
			if name == "quoted names" {
				needle = `"x".name`
			}
			reported := pgErrorAt(c.sql, "42703", "column "+c.ref+" does not exist", needle, 1)
			svc, _ := newCorrectionService(nil)
			// The answer is the same without a position, when one use is all there is.
			for _, err := range []error{reported, errors.New(reported.Error())} {
				got := svc.queryErrorMessage(context.Background(), err, c.sql)
				for _, want := range c.want {
					if !strings.Contains(got, want) {
						t.Errorf("want %q in\n%s", want, got)
					}
				}
				for _, not := range append(c.not, "column names differ per source") {
					if strings.Contains(got, not) {
						t.Errorf("must not say %q in\n%s", not, got)
					}
				}
			}
		})
	}
}

// One name can be a CTE in one place and a table's alias in another. The
// position says which use failed; without it, only what is true of both is said.
func TestTheReportedUseDecidesWhatTheNameMeans(t *testing.T) {
	sql := "WITH messages AS (SELECT messages.ts FROM base_slack.messages) SELECT messages.ts FROM messages"
	if got := missingColumnMessage(sql, "messages.ts", 1); strings.Contains(got, "CTE") || !strings.Contains(got, "did you mean base_slack.messages.message_datetime") {
		t.Errorf("the table's own use: %s", got)
	}
	if got := missingColumnMessage(sql, "messages.ts", 2); !strings.Contains(got, "messages is a CTE") {
		t.Errorf("the CTE's use: %s", got)
	}
	svc, _ := newCorrectionService(nil)
	got := svc.queryErrorMessage(context.Background(), errors.New("ERROR: column messages.ts does not exist (SQLSTATE 42703)"), sql)
	if !strings.Contains(got, "cannot be told") || strings.Contains(got, "did you mean") {
		t.Errorf("no position: %s", got)
	}
}

// A CTE beside it changes nothing for a table: not its alias, its quoted or
// qualified name, nor a bare column.
func TestATableBesideACTEIsAnsweredAsATable(t *testing.T) {
	for _, c := range []struct{ sql, ref string }{
		{"WITH x AS (SELECT 1 AS a) SELECT m.ts FROM base_slack.messages m, x", "m.ts"},
		{"WITH x AS (SELECT 1 AS a) SELECT messages.ts FROM base_slack.messages, x", "messages.ts"},
		{`WITH x AS (SELECT 1 AS a) SELECT m.ts FROM "base_slack"."messages" "m", x`, "m.ts"},
		{"WITH x AS (SELECT text FROM base_slack.messages) SELECT ts FROM x", "ts"},
	} {
		got := missingColumnMessage(c.sql, c.ref, 1)
		for _, want := range []string{
			"column names differ", "did you mean base_slack.messages.message_datetime / base_slack.messages.message_ts?)",
			"(columns on base_slack.messages: account, conversation_id,",
		} {
			if want == "column names differ" && c.ref == "ts" {
				continue // a bare time name has its own hint
			}
			if !strings.Contains(got, want) {
				t.Errorf("%s\n want %q in %s", c.sql, want, got)
			}
		}
		if strings.Contains(got, "CTE") {
			t.Errorf("%s\n got %s", c.sql, got)
		}
	}
}

// The names are the ones Postgres gives, or none.
func TestSelectListNames(t *testing.T) {
	for list, want := range map[string]string{
		"a, b.c, d AS e, f g, \"H i\"":                                              "a c e g H i",
		"count(*), max(a) over (order by b), sum(a) filter (where b) total":         "count max total",
		"a::text, a::numeric(10, 2) n, a::timestamp with time zone":                 "a n a",
		"a::double precision, sum(a)::int":                                          "a sum",
		"row_number() over w, percentile_cont(0.5) within group (order by a)":       "row_number percentile_cont",
		"ARRAY[a, b] AS pair, ARRAY[a, b] other, (a + b) AS total":                  "pair other total",
		"CASE WHEN a THEN b, c ELSE d END AS picked, CASE a WHEN 1 THEN b END kind": "picked kind",
		"DISTINCT ON (a) b, c":                                                      "b c",
		"DISTINCT a, b IS DISTINCT FROM c AS differs":                               "a differs",
		"a || b, a + 1, 'x', 1, c":                                                  "- - - - c",
		"a AS from, b AS limit, c.order":                                            "from limit order",
		"(SELECT 1 FROM t) AS one, extract(epoch FROM a) AS secs":                   "one secs",
		"coalesce(a, b), a->>'k' v":                                                 "coalesce v",
		// Not certain, so not named.
		"CASE WHEN a THEN b ELSE c END":          "?",
		"a AT TIME ZONE 'utc', a AT TIME ZONE b": "? ?",
		"cast(a AS text), (a), NULL::text, true": "? ? ? ?",
		"interval '1' day, NOT a, a IS NULL":     "? ? ?",
	} {
		sql := "SELECT " + list + " FROM t"
		reader := newStatementReader("(" + sql + ")")
		shape := reader.shapeOf(0)
		names := []string{}
		for _, column := range shape.columns {
			switch {
			case !column.known:
				names = append(names, "?")
			case column.name == "":
				names = append(names, "-")
			default:
				names = append(names, column.name)
			}
		}
		if got := strings.Join(names, " "); got != want || !shape.readable {
			t.Errorf("%s\n got  %q (readable %v)\n want %q", list, got, shape.readable, want)
		}
	}
}

// difficultStatements are long, deep or broken, with x.ts asked of a CTE.
func difficultStatements() map[string]string {
	manyTables, chain := []string{}, []string{"x AS (SELECT * FROM base_slack.messages)"}
	for i := range 400 {
		manyTables = append(manyTables, fmt.Sprintf("base_slack.messages m%d", i))
	}
	for i := range 300 {
		chain = append(chain, fmt.Sprintf("c%d AS (SELECT * FROM %s)", i, map[bool]string{true: "x", false: fmt.Sprintf("c%d", i-1)}[i == 0]))
	}
	diamond := []string{"d0 AS (SELECT user_id FROM base_slack.messages)"}
	for i := 1; i < 20; i++ {
		diamond = append(diamond, fmt.Sprintf("d%d AS (SELECT a.user_id FROM d%d a JOIN d%d b ON true)", i, i-1, i-1))
	}
	wide := strings.Repeat("coalesce(m.text, 'a') || ARRAY[1, 2]::text AS c, ", 500)
	good := "WITH x AS (SELECT user_id, text FROM base_slack.messages) SELECT x.ts FROM x"
	statements := map[string]string{
		"plain":             good,
		"wide select list":  "WITH x AS (SELECT " + wide + "1 AS last FROM base_slack.messages m) SELECT x.ts FROM x",
		"many tables":       "WITH x AS (SELECT * FROM " + strings.Join(manyTables, ", ") + ") SELECT x.ts FROM x",
		"chained CTEs":      "WITH " + strings.Join(chain, ", ") + " SELECT x.ts FROM c299 x",
		"many uses":         "WITH x AS (SELECT * FROM base_slack.messages) SELECT " + strings.Repeat("x.ts, ", 2000) + "1 FROM x",
		"deep parentheses":  "WITH x AS (SELECT 1 AS a) SELECT " + strings.Repeat("(", 3000) + "x.ts" + strings.Repeat(")", 3000) + " FROM x",
		"deep subqueries":   strings.Repeat("SELECT * FROM (", 800) + "SELECT x.ts FROM (SELECT 1 AS a) x" + strings.Repeat(") q", 800),
		"many ways down":    "WITH " + strings.Join(diamond, ", ") + " SELECT x.ts FROM d19 x",
		"ways to nowhere":   "WITH " + strings.Replace(strings.Join(diamond, ", "), "FROM base_slack.messages", "", 1) + " SELECT x.ts FROM d19 x",
		"mutual recursion":  "WITH RECURSIVE x AS (SELECT * FROM y), y AS (SELECT * FROM x) SELECT x.ts FROM x",
		"self star":         "WITH RECURSIVE x AS (SELECT * FROM x) SELECT x.ts FROM x",
		"very long":         good + " WHERE x.text IN (" + strings.Repeat("'word', ", 20_000) + "'')",
		"unclosed CTE":      "WITH x AS (SELECT a FROM base_slack.messages SELECT x.ts FROM x",
		"unclosed string":   "WITH x AS (SELECT 'a FROM base_slack.messages) SELECT x.ts FROM x",
		"unclosed comment":  "WITH x AS (SELECT a /* FROM base_slack.messages) SELECT x.ts FROM x",
		"extra parentheses": "WITH x AS (SELECT a FROM base_slack.messages))) SELECT x.ts FROM x",
		"no select list":    "WITH x AS (SELECT FROM base_slack.messages) SELECT x.ts FROM x",
		"trailing commas":   "WITH x AS (SELECT a,, FROM base_slack.messages,,), , SELECT x.ts FROM x,,",
		"no body":           "WITH x AS () SELECT x.ts FROM x",
		"with only":         "WITH",
		"words in a heap":   "FROM x.ts WITH AS ( ( SELECT ) UNION , x.ts JOIN ( AS",
		"":                  "",
	}
	// A statement cut off anywhere, or with one character lost, is broken in
	// more ways than a list can name.
	for i := range good {
		statements[fmt.Sprintf("cut at %d", i)] = good[:i]
		statements[fmt.Sprintf("without %d", i)] = good[:i] + good[i+1:]
	}
	return statements
}

func TestDifficultStatementsNeitherPanicNorGuess(t *testing.T) {
	svc, _ := newCorrectionService(nil)
	for name, sql := range difficultStatements() {
		sql += " JOIN base_gmail.messages g ON true"
		got := svc.queryErrorMessage(context.Background(), errors.New("ERROR: column x.ts does not exist (SQLSTATE 42703)"), sql)
		if !strings.HasPrefix(got, "ERROR: column x.ts does not exist") {
			t.Errorf("%s: the server's own message is gone: %s", name, got)
		}
		if strings.Contains(got, "is a CTE") && strings.Contains(got, "did you mean base_gmail") {
			t.Errorf("%s: suggested an unrelated table: %s", name, got)
		}
	}
	for _, name := range []string{"unclosed CTE", "extra parentheses", "trailing commas", "no body", "very long"} {
		sql := difficultStatements()[name]
		got := svc.queryErrorMessage(context.Background(), errors.New("ERROR: column x.ts does not exist (SQLSTATE 42703)"), sql)
		if !strings.Contains(got, "x is a CTE") {
			t.Errorf("%s: %s", name, got)
		}
	}
}

// Reading the statement may add at most 5 ms to an error, for any statement.
// The fastest of several runs is the cost of the code; the rest is the machine.
func TestReadingTheStatementAddsUnderFiveMilliseconds(t *testing.T) {
	svc, _ := newCorrectionService(nil)
	err := errors.New("ERROR: column x.ts does not exist (SQLSTATE 42703)")
	slowest, slowestName := time.Duration(0), ""
	for name, sql := range difficultStatements() {
		fastest := time.Hour
		for range 20 {
			started := time.Now()
			_ = newStatementReader(sql).missingFrom(context.Background(), svc, sql, err, "x", "ts")
			fastest = min(fastest, time.Since(started))
		}
		if fastest > slowest {
			slowest, slowestName = fastest, name
		}
		if fastest >= 5*time.Millisecond {
			t.Errorf("%s: %s", name, fastest)
		}
	}
	t.Logf("slowest: %s, %s", slowestName, slowest)
}

func BenchmarkMissingColumnError(b *testing.B) {
	svc, _ := newCorrectionService(nil)
	err := errors.New("ERROR: column x.ts does not exist (SQLSTATE 42703)")
	statements := difficultStatements()
	for _, name := range []string{"plain", "wide select list", "many tables", "chained CTEs", "many uses", "deep parentheses", "deep subqueries", "very long", "unclosed CTE"} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				_ = svc.queryErrorMessage(context.Background(), err, statements[name])
			}
		})
	}
}

// Only the tables a CTE reads are looked up, no more than a plain error looks
// up, however many the statement has.
func TestAMissingCTEColumnLooksUpOnlyTheTablesUnderIt(t *testing.T) {
	sql := "WITH x AS (SELECT user_id FROM base_slack.users) SELECT x.nope FROM x " +
		"JOIN a.one ON true JOIN b.two ON true JOIN c.three ON true JOIN d.four ON true"
	runner := &recordingRunner{results: map[string]RawResult{}}
	_ = NewService(runner, Options{}).queryErrorMessage(context.Background(), missingColumn(sql, "x.nope", 1), sql)
	if !slices.Equal(runner.queries, []string{describeColumnsSQL("base_slack", "users")}) {
		t.Fatalf("looked up %q", runner.queries)
	}
}

// Every AI-conversation events table shares marts_ai_conversations.events'
// synonyms, so each gives that table's answers under its own name.
func TestTheAIConversationEventTablesGiveTheSameAnswers(t *testing.T) {
	const mart = "marts_ai_conversations.events"
	columns := []string{"source", "session_id", "event_uuid", "device", "seq", "occurred_at", "text", "tool_input_json", "tool_result_json", "ingested_at"}
	message := func(relation, missing string) string {
		runner := &schemaRunner{columns: map[string][]string{relation: columns}}
		sql := "SELECT e." + missing + " FROM " + relation + " e"
		return NewService(runner, Options{}).queryErrorMessage(context.Background(), missingColumn(sql, "e."+missing, 1), sql)
	}
	tables := 0
	for relation, synonyms := range warehouse.ColumnSynonyms {
		if _, shared := synonyms["turn_index"]; !shared || relation == mart {
			continue
		}
		tables++
		for missing := range warehouse.ColumnSynonyms[mart] {
			want := strings.ReplaceAll(message(mart, missing), mart, relation)
			if got := message(relation, missing); got != want {
				t.Errorf("%s.%s\n got  %s\n want %s", relation, missing, got, want)
			}
		}
	}
	if tables != 10 {
		t.Errorf("%d tables share the block, want 10", tables)
	}
}
