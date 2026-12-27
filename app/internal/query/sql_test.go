package query

import (
	"strings"
	"testing"
)

func TestValidateReadOnlySQLAllowsReadOnlyStatements(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"SELECT * FROM gmail_messages LIMIT 1",
		"WITH recent AS (SELECT 1) SELECT * FROM recent",
		"SHOW TABLES",
		"EXPLAIN SELECT 1",
		"  SELECT 1;  ",
	} {
		t.Run(sql, func(t *testing.T) {
			if err := ValidateReadOnlySQL(sql); err != nil {
				t.Fatalf("ValidateReadOnlySQL returned error: %v", err)
			}
		})
	}
}

func TestValidateReadOnlySQLRejectsMutationsAndMultipleStatements(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"INSERT INTO gmail_messages SELECT * FROM other",
		"DELETE FROM gmail_messages WHERE 1",
		"ALTER TABLE gmail_messages DELETE WHERE 1",
		"SELECT * INTO evil_table FROM gmail_messages",
		"select id into other from slack_messages",
		"SELECT 1; SELECT 2",
		"",
		"   ",
	} {
		t.Run(sql, func(t *testing.T) {
			if err := ValidateReadOnlySQL(sql); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

// Comments and dollar quotes are part of SQL. The guard used to track only
// quote characters, so an apostrophe in a `--` comment ("Zach's") flipped it
// into a phantom string and a later ';' literal read as a second statement,
// and a comment that said "update the cursor" was refused as an UPDATE.
// Found 2026-10-01 running the agent-usage aggregate through pdw sql.
func TestValidateReadOnlySQLUnderstandsCommentsAndDollarQuotes(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"SELECT 1 AS a -- Zach's note\n, ';' AS b",
		"SELECT 1 -- update the cursor, then drop the temp rows\n",
		"SELECT 1 /* it's fine; really */ AS a",
		"SELECT 1 /* outer /* nested; */ still comment */ AS a",
		"SELECT $$a;b drop$$ AS x",
		"SELECT $tag$it's; DELETE$tag$ AS x",
		"SELECT 1; -- trailing comment",
		"SELECT 1; /* trailing */",
		"SELECT E'it\\'s;' AS x",
	} {
		t.Run(sql, func(t *testing.T) {
			if err := ValidateReadOnlySQL(sql); err != nil {
				t.Fatalf("ValidateReadOnlySQL(%q) = %v", sql, err)
			}
		})
	}
	for _, sql := range []string{
		"SELECT 1 -- comment\n; DELETE FROM x",
		"SELECT 1 /* c */; SELECT 2",
		"/* SELECT */ DELETE FROM x",
		"-- SELECT\nUPDATE x SET y = 1",
		"SELECT $$x$$; DROP TABLE y",
	} {
		t.Run(sql, func(t *testing.T) {
			if err := ValidateReadOnlySQL(sql); err == nil {
				t.Fatalf("ValidateReadOnlySQL(%q) should refuse", sql)
			}
		})
	}
}

// Agents still write ClickHouse catalog queries against PDW (system.tables in
// 2 of 65 eval sessions, 2026-10-13). The guard used to answer "SYSTEM
// statements are not allowed", which reads as a permissions problem; the
// answer is that this is PostgreSQL and where the catalog is.
func TestValidateReadOnlySQLAnswersAClickHouseCatalogReadWithThePostgresWay(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"SELECT name FROM system.tables WHERE name ILIKE '%mutation%'",
		"select database, name from System.Columns limit 5",
	} {
		err := ValidateReadOnlySQL(sql)
		if err == nil {
			t.Fatalf("%q should be refused", sql)
		}
		msg := err.Error()
		if !strings.Contains(msg, "PostgreSQL") || !strings.Contains(msg, "pdw schema") || !strings.Contains(msg, "pdw columns") || strings.Contains(msg, "SYSTEM statements") {
			t.Fatalf("%q: %s", sql, msg)
		}
	}
	// A column or string that merely says "system" is not a catalog read.
	for _, sql := range []string{
		"SELECT role FROM marts_ai_conversations.events WHERE role = 'system' LIMIT 1",
	} {
		if err := ValidateReadOnlySQL(sql); err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
	}
}

// TABLESAMPLE SYSTEM is PostgreSQL's block sampler, and was refused as a
// "SYSTEM statement" (a ClickHouse-era keyword guard; seen 2026-10). The
// only Postgres statement spelled with SYSTEM is ALTER SYSTEM, which ALTER
// already refuses.
func TestValidateReadOnlySQLAllowsTablesampleSystem(t *testing.T) {
	t.Parallel()
	if err := ValidateReadOnlySQL("SELECT count(*) FROM timeline.events TABLESAMPLE SYSTEM (0.01)"); err != nil {
		t.Fatalf("TABLESAMPLE SYSTEM is read-only: %v", err)
	}
	if err := ValidateReadOnlySQL("EXPLAIN ALTER SYSTEM SET work_mem = '1GB'"); err == nil {
		t.Fatal("ALTER SYSTEM must stay refused")
	}
}

// A session-level advisory lock outlives the read-only transaction's rollback
// on a pooled connection, so a `pdw sql` read could hold the lock a token
// revoke or a worker claim needs. The query login has no EXECUTE on the lock
// functions (postgres.py); the guard refuses them before they reach it.
func TestValidateReadOnlySQLRejectsAdvisoryLockFunctions(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"SELECT pg_advisory_lock(1)",
		"select PG_ADVISORY_LOCK(1, 2)",
		"SELECT pg_catalog.pg_advisory_lock_shared(1)",
		"SELECT pg_catalog . pg_advisory_lock(1)",
		"SELECT pg_try_advisory_lock(hashtextextended('pdw_approval_token:x', 0))",
		"SELECT pg_try_advisory_lock_shared(1)",
		"SELECT pg_advisory_xact_lock(1)",
		"SELECT pg_advisory_xact_lock_shared(1)",
		"SELECT pg_try_advisory_xact_lock(1)",
		"SELECT pg_try_advisory_xact_lock_shared(1)",
		"SELECT pg_advisory_unlock(1)",
		"SELECT pg_advisory_unlock_shared(1)",
		"SELECT pg_advisory_unlock_all()",
		`SELECT "pg_advisory_lock"(1)`,
		`SELECT pg_catalog."pg_try_advisory_lock"(1)`,
		"WITH x AS (SELECT pg_advisory_lock(id) FROM generate_series(1, 2) AS id) SELECT * FROM x",
		"SELECT pg_advisory_lock /* c */ (1)",
	} {
		t.Run(sql, func(t *testing.T) {
			err := ValidateReadOnlySQL(sql)
			if err == nil || !strings.Contains(err.Error(), "advisory lock") {
				t.Fatalf("expected an advisory lock refusal, got %v", err)
			}
		})
	}
}

func TestValidateReadOnlySQLAllowsAdvisoryLockWordsOutsideCode(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"SELECT 'pg_advisory_lock(1)' AS text",
		"SELECT $$pg_try_advisory_xact_lock$$ AS text",
		"SELECT 1 -- pg_advisory_lock(1)\n",
		"SELECT 1 /* pg_advisory_unlock_all() */",
		"SELECT locktype, objid FROM pg_locks WHERE locktype = 'advisory'",
		"SELECT pg_advisory_lock_count FROM t",
		"SELECT * FROM timeline.search_text('pg_advisory_lock', 5)",
	} {
		t.Run(sql, func(t *testing.T) {
			if err := ValidateReadOnlySQL(sql); err != nil {
				t.Fatalf("ValidateReadOnlySQL returned error: %v", err)
			}
		})
	}
}
