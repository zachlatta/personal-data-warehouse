package query

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// A correction that answers another question is worse than an error, so these
// hold the statements that must keep theirs.

func regexRepeatError() error {
	return &pgconn.PgError{Severity: "ERROR", Code: "2201B", Message: "invalid regular expression: invalid repetition count(s)"}
}

// A repeat is split only where the atom it repeats is certain. An E string
// doubles its backslashes, and a \u or \x escape is longer than one character.
func TestARegexRepeatWithAnUncertainAtomIsRefused(t *testing.T) {
	t.Parallel()
	for _, asked := range []string{
		`SELECT text ~ E'^\\d{0,300}$'`,
		`SELECT text ~ e'a{0,300}'`,
		`SELECT text ~ U&'a{0,300}'`,
		`SELECT text ~ '\u0041{0,300}'`,
		`SELECT text ~ '\x41{0,300}'`,
		`SELECT text ~ '\101{0,300}'`,
		`SELECT text ~ '(a)\1{0,300}'`,
		`SELECT text ~ '\cA{0,300}'`,
		`SELECT text ~ '(ab){0,300}'`,
		`SELECT text ~ '(?x)a {0,300}'`,
		`SELECT text ~ '***=a{0,300}'`,
		// The literal is only part of the pattern.
		`SELECT text ~ 'a{0,300}' || '?b'`,
		`SELECT regexp_match(text, 'a{0,300}' || suffix)`,
		"SELECT text ~ 'a{0,300}'\n'?b'",
		// Flags that change how the pattern is read.
		`SELECT regexp_match(text, 'a {0,300}', 'x')`,
		`SELECT regexp_replace(text, 'a {0,300}', 'b', 'gx')`,
		// Not a pattern Postgres reads as an advanced regular expression.
		`SELECT substring(text from 'a{0,300}' for '#')`,
	} {
		svc, _ := newCorrectionService(map[string]error{asked: regexRepeatError()})
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.Error == "" || resp.CorrectedSQL != "" {
			t.Errorf("%s\n was corrected to %s", asked, resp.CorrectedSQL)
		}
	}
}

func TestOnlyThePatternArgumentOfARegexCallIsSplit(t *testing.T) {
	t.Parallel()
	for asked, want := range map[string]string{
		`SELECT regexp_replace('see a{300}', 'a{0,300}', 'b{300}')`:              `SELECT regexp_replace('see a{300}', 'a{0,255}a{0,45}', 'b{300}')`,
		`SELECT regexp_replace(lower('a{300}'), 'a{0,300}', 'b{300}', 'g')`:      `SELECT regexp_replace(lower('a{300}'), 'a{0,255}a{0,45}', 'b{300}', 'g')`,
		`SELECT regexp_matches(text, '\d{0,300}', 'g') FROM base_slack.messages`: `SELECT regexp_matches(text, '\d{0,255}\d{0,45}', 'g') FROM base_slack.messages`,
		`SELECT substring('a{300}', '\yfoo.{0,300}')`:                            `SELECT substring('a{300}', '\yfoo.{0,255}.{0,45}')`,
		`SELECT substring('a{300}' from '\{{0,300}')`:                            `SELECT substring('a{300}' from '\{{0,255}\{{0,45}')`,
		`SELECT text ~* $$it's.{0,300}$$ FROM base_slack.messages`:               `SELECT text ~* $$it's.{0,255}.{0,45}$$ FROM base_slack.messages`,
	} {
		svc, _ := newCorrectionService(map[string]error{asked: regexRepeatError()})
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != want {
			t.Errorf("%s\n got  %s\n want %s\n error %s", asked, resp.CorrectedSQL, want, resp.Error)
		}
	}
}

// A name the SELECT itself defines means that expression, whatever the
// relation has: thread_ts AS ts ... WHERE ts is about the thread.
func TestANameTheSelectDefinesIsNeverCorrected(t *testing.T) {
	t.Parallel()
	const from = " FROM base_slack.messages WHERE "
	for name, c := range map[string]struct{ sql, needle string }{
		"AS":                  {"SELECT to_timestamp(nullif(raw_json,'')::float) AS ts" + from + "ts > now()", "ts > now"},
		"another column":      {"SELECT username AS ts" + from + "ts <> ''", "ts <>"},
		"without AS":          {"SELECT lower(username) ts, text" + from + "ts <> ''", "ts <>"},
		"after a cast":        {"SELECT username::text ts" + from + "ts <> ''", "ts <>"},
		"quoted":              {`SELECT username AS "ts"` + from + "ts <> ''", "ts <>"},
		"after CASE":          {"SELECT CASE WHEN true THEN 1 END ts" + from + "ts <> ''", "ts <>"},
		"in ORDER BY":         {"SELECT username AS ts FROM base_slack.messages ORDER BY lower(ts)", "ts)"},
		"an enclosing SELECT": {"SELECT username AS ts FROM base_slack.users WHERE EXISTS (SELECT 1 FROM base_slack.messages WHERE ts > now())", "ts > now"},
	} {
		svc, _ := newCorrectionService(map[string]error{c.sql: pgErrorAt(c.sql, "42703", `column "ts" does not exist`, c.needle, 1)})
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", c.sql, "csv"); resp.Error == "" || resp.CorrectedSQL != "" {
			t.Errorf("%s: corrected to %s", name, resp.CorrectedSQL)
		}
	}

	// The name alone in the list is the missing column, not a definition, and
	// a qualified one can only be the relation's.
	for asked, c := range map[string]struct{ ref, needle, want string }{
		"SELECT text, ts FROM base_slack.messages":                                          {"ts", "ts FROM", "SELECT text, message_datetime FROM base_slack.messages"},
		"SELECT DISTINCT ts FROM base_slack.messages":                                       {"ts", "ts FROM", "SELECT DISTINCT message_datetime FROM base_slack.messages"},
		"SELECT DISTINCT ON (user_id) ts FROM base_slack.messages":                          {"ts", "ts FROM", "SELECT DISTINCT ON (user_id) message_datetime FROM base_slack.messages"},
		"SELECT m.username AS ts FROM base_slack.messages m WHERE m.ts > now()":             {"m.ts", "m.ts", "SELECT m.username AS ts FROM base_slack.messages m WHERE m.message_datetime > now()"},
		"SELECT max(x) AS ts FROM (SELECT ts x FROM base_slack.messages) q":                 {"ts", "ts x", "SELECT max(x) AS ts FROM (SELECT message_datetime x FROM base_slack.messages) q"},
		"WITH q AS (SELECT ts x FROM base_slack.messages) SELECT max(x) AS ts FROM q":       {"ts", "ts x", "WITH q AS (SELECT message_datetime x FROM base_slack.messages) SELECT max(x) AS ts FROM q"},
		"SELECT text FROM base_slack.messages UNION ALL SELECT ts FROM base_slack.messages": {"ts", "ts FROM", "SELECT text FROM base_slack.messages UNION ALL SELECT message_datetime FROM base_slack.messages"},
	} {
		message := `column "` + c.ref + `" does not exist`
		if strings.Contains(c.ref, ".") {
			message = "column " + c.ref + " does not exist"
		}
		svc, _ := newCorrectionService(map[string]error{asked: pgErrorAt(asked, "42703", message, c.needle, 1)})
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != c.want {
			t.Errorf("%s\n got  %s\n want %s", asked, resp.CorrectedSQL, c.want)
		}
	}
}

// One instant stored as two types reads differently as text, so there is no
// one meaning for it there.
func TestATwoTypedInstantReadAsTextIsRefused(t *testing.T) {
	t.Parallel()
	for _, asked := range []string{
		"SELECT 1 FROM base_slack.messages WHERE ts::text LIKE '17%'",
		"SELECT 1 FROM base_slack.messages WHERE CAST(ts AS text) LIKE '17%'",
	} {
		svc, _ := newCorrectionService(map[string]error{asked: missingColumn(asked, "ts", 1)})
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.Error == "" || resp.CorrectedSQL != "" {
			t.Errorf("%s\n was corrected to %s", asked, resp.CorrectedSQL)
		}
	}
}

func TestARelationIsOnlyCorrectedWithinItsOwnDomain(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		// The schema's letters sit inside an unrelated one's.
		"base_ai.messages", "marts_ai.messages", "base_ai.transactions", "base_chat.events", "base_x.events", "base_mail.voicemails",
		// Two layers have the relation.
		"finance.transactions", "base_finance.transactions", "finance_transactions",
		// A brand is not a domain: several of its sources could be meant.
		"base_android.events", "base_google.events",
		// One source is not every source, nor every source one.
		"base_android_photos.photos", "base_apple_contacts.people", "base_messages.handles",
		"base_apple_voice_memos.transcription_runs",
		"base_nowhere.things",
	} {
		if got := sameRelation(name); got != "" {
			t.Errorf("%s was corrected to %s", name, got)
		}
	}
	for name, want := range map[string]string{
		"gmail.messages":               "base_gmail.messages",
		"marts_slack.messages":         "base_slack.messages",
		"base_slack.channels":          "base_slack.conversations",
		"slack_messages":               "base_slack.messages",
		"marts_feed.items":             "base_feed.items",
		"marts_calendar.events":        "base_google_calendar.events",
		"base_calendar.events":         "base_google_calendar.events",
		"messages.messages":            "marts_messages.messages",
		"base_ai_conversations.events": "marts_ai_conversations.events",
		"ops.mutation_requests":        "ops.upstream_mutation_requests",
	} {
		if got := sameRelation(name); got != want {
			t.Errorf("%s was corrected to %q, want %s", name, got, want)
		}
	}
}

func TestADomainIsMatchedByWholeWords(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		a, b string
		same bool
	}{
		{"marts_calendar", "base_google_calendar", true},
		{"base_slack", "marts_slack", true},
		{"base_ai", "base_gmail", false},
		{"base_ai", "base_plaid", false},
		{"base_chat", "base_chatgpt", false},
		{"base_x", "base_codex", false},
	} {
		if sameSchemaDomain(c.a, c.b) != c.same || sameSchemaDomain(c.b, c.a) != c.same {
			t.Errorf("sameSchemaDomain(%s, %s) != %v", c.a, c.b, c.same)
		}
	}
}

// error is not errors: a plural is often the count of the thing.
func TestAPluralIsNotTheSameFact(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		ref     tableRef
		missing string
		columns []string
	}{
		{tableRef{Schema: "marts_ops", Name: "answer_benchmark"}, "error", []string{"model", "errors"}},
		{tableRef{Schema: "marts_ops", Name: "agent_top_failures"}, "session", []string{"shape", "sessions"}},
		{tableRef{Schema: "marts_feed", Name: "source_engagement"}, "item", []string{"source", "items"}},
		{tableRef{Schema: "marts_feed", Name: "source_engagement"}, "items", []string{"source", "item"}},
	} {
		if got := columnSynonyms(c.ref, c.missing, c.columns); len(got) != 0 {
			t.Errorf("%s.%s was corrected to %v", c.ref.DisplayName(), c.missing, got)
		}
	}
	gmail := tableRef{Schema: "base_gmail", Name: "messages"}
	columns := []string{"message_id", "to_addresses", "cc_addresses", "synced_at"}
	for missing, want := range map[string]string{"to_address": "to_addresses", "cc_address": "cc_addresses", "_synced_at": "synced_at"} {
		if got := columnSynonyms(gmail, missing, columns); len(got) != 1 || got[0] != want {
			t.Errorf("%s = %v, want %s", missing, got, want)
		}
	}
}
