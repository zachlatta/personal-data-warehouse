package query

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode"
)

var allowedFirstKeywords = map[string]bool{
	"SELECT":  true,
	"WITH":    true,
	"SHOW":    true,
	"EXPLAIN": true,
}

var forbiddenKeywords = map[string]bool{
	"SET":           true,
	"RESET":         true,
	"AUTHORIZATION": true,
	"SET_CONFIG":    true,
	"SET_ROLE":      true,
	"ALTER":         true,
	"ATTACH":        true,
	"CREATE":        true,
	"DELETE":        true,
	"DETACH":        true,
	"DROP":          true,
	"GRANT":         true,
	"INSERT":        true,
	"INTO":          true,
	"KILL":          true,
	"OPTIMIZE":      true,
	"RENAME":        true,
	"REVOKE":        true,
	"TRUNCATE":      true,
	"UPDATE":        true,
}

// advisoryLockFunctions are refused by name, schema-qualified or quoted
// (the words come from the code with quoted identifiers kept, strings and
// comments blanked). A session lock taken by a read survives the read-only
// transaction's rollback on a pooled connection, so one `pdw sql` call could
// hold the lock a token revoke or a mutation worker claim needs. The query
// login also has no EXECUTE on the lock functions (postgres.py,
// ADVISORY_LOCK_FUNCTIONS); this guard answers before the database does.
var advisoryLockFunctions = map[string]bool{
	"PG_ADVISORY_LOCK":                 true,
	"PG_ADVISORY_LOCK_SHARED":          true,
	"PG_TRY_ADVISORY_LOCK":             true,
	"PG_TRY_ADVISORY_LOCK_SHARED":      true,
	"PG_ADVISORY_XACT_LOCK":            true,
	"PG_ADVISORY_XACT_LOCK_SHARED":     true,
	"PG_TRY_ADVISORY_XACT_LOCK":        true,
	"PG_TRY_ADVISORY_XACT_LOCK_SHARED": true,
	"PG_ADVISORY_UNLOCK":               true,
	"PG_ADVISORY_UNLOCK_SHARED":        true,
	"PG_ADVISORY_UNLOCK_ALL":           true,
}

// clickHouseCatalogRe matches a read of ClickHouse's system catalog
// (system.tables, system.columns). Agents still reach for it; without this the
// SYSTEM keyword guard answered "SYSTEM statements are not allowed", which
// reads as a permissions problem instead of "wrong database".
var clickHouseCatalogRe = regexp.MustCompile(`(?i)\bsystem\s*\.\s*[a-z_]+`)
var unicodeIdentifierRe = regexp.MustCompile(`(?i)\bU&"`)

func ValidateReadOnlySQL(sql string) error {
	trimmed := strings.TrimSpace(sql)
	if trimmed == "" {
		return errors.New("SQL must not be empty")
	}
	if err := rejectMultipleStatements(trimmed); err != nil {
		return err
	}
	// Preserve quoted names for this defense; sqlWords deliberately erases
	// them for ordinary keyword checks. Refuse escaped identifiers rather than
	// try to reproduce PostgreSQL's Unicode/UESCAPE name parser here. The login
	// privilege check remains the security boundary, including dynamic SQL.
	identifiers := sqlCodeIdentifiers(trimmed, true)
	if unicodeIdentifierRe.MatchString(identifiers) {
		return errors.New("Unicode-escaped identifiers are not supported; use ordinary identifiers")
	}
	for _, word := range strings.FieldsFunc(strings.ToUpper(identifiers), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' }) {
		if word == "SET_CONFIG" || word == "SET_ROLE" {
			return fmt.Errorf("query tool is read-only; %s is not allowed", word)
		}
		if advisoryLockFunctions[word] {
			return fmt.Errorf("query tool is read-only; advisory lock functions such as %s are not allowed", strings.ToLower(word))
		}
	}

	if match := clickHouseCatalogRe.FindString(sqlCode(trimmed)); match != "" {
		return fmt.Errorf("PDW is PostgreSQL 18, not ClickHouse: there is no %s. List relations with `pdw schema` (MCP: schema_overview) "+
			"and one relation's columns with `pdw columns <schema.relation>` (MCP: describe_table)", strings.ToLower(strings.Join(strings.Fields(match), "")))
	}
	words := sqlWords(trimmed)
	if len(words) == 0 {
		return errors.New("SQL must contain a statement")
	}
	if !allowedFirstKeywords[words[0]] {
		return fmt.Errorf("query tool is read-only; statement must start with SELECT, WITH, SHOW, or EXPLAIN")
	}
	for _, word := range words {
		if forbiddenKeywords[word] {
			return fmt.Errorf("query tool is read-only; %s statements are not allowed", word)
		}
	}
	return nil
}

func rejectMultipleStatements(sql string) error {
	code := sqlCode(sql)
	if i := strings.IndexByte(code, ';'); i >= 0 && strings.TrimSpace(strings.ReplaceAll(code[i+1:], ";", "")) != "" {
		return errors.New("multiple SQL statements are not allowed; send one statement per call and run the rest as separate queries")
	}
	return nil
}

// sqlCode returns sql with every comment removed and the contents of every
// string, quoted identifier and dollar-quoted body blanked, so what is left is
// the statement's own tokens. The read-only guard reads keywords and ';' from
// this, never from the raw text: tracking quote characters alone made an
// apostrophe inside a `--` comment open a phantom string (so a later ';'
// literal read as a second statement) and refused a comment that mentioned
// "update" as an UPDATE (2026-10-01). Postgres syntax: `--` to end of line,
// nested /* */ comments, ” and "" doubling, E” backslash escapes, and
// $tag$...$tag$ bodies.
func sqlCode(sql string) string {
	return sqlCodeIdentifiers(sql, false)
}

func sqlCodeIdentifiers(sql string, keepIdentifiers bool) string {
	var b strings.Builder
	n := len(sql)
	for i := 0; i < n; {
		c := sql[i]
		switch {
		case c == '-' && i+1 < n && sql[i+1] == '-':
			for i < n && sql[i] != '\n' {
				i++
			}
			b.WriteByte(' ')
		case c == '/' && i+1 < n && sql[i+1] == '*':
			depth := 0
			for i < n {
				if i+1 < n && sql[i] == '/' && sql[i+1] == '*' {
					depth++
					i += 2
					continue
				}
				if i+1 < n && sql[i] == '*' && sql[i+1] == '/' {
					depth--
					i += 2
					if depth == 0 {
						break
					}
					continue
				}
				i++
			}
			b.WriteByte(' ')
		case c == '\'':
			escapes := i > 0 && (sql[i-1] == 'E' || sql[i-1] == 'e') && (i < 2 || !isIdentByte(sql[i-2]))
			i = skipQuoted(sql, i, '\'', escapes)
			b.WriteString("''")
		case c == '"' || c == '`':
			end := skipQuoted(sql, i, c, false)
			if keepIdentifiers {
				b.WriteString(sql[i:end])
			} else {
				b.WriteString(`""`)
			}
			i = end
		case c == '$':
			if tag, ok := dollarTag(sql[i:]); ok && (i == 0 || !isIdentByte(sql[i-1])) {
				end := strings.Index(sql[i+len(tag):], tag)
				if end < 0 {
					i = n
				} else {
					i += len(tag) + end + len(tag)
				}
				b.WriteString("''")
				continue
			}
			b.WriteByte(c)
			i++
		default:
			b.WriteByte(c)
			i++
		}
	}
	return b.String()
}

// skipQuoted returns the index just past the quoted run that opens at start.
// A doubled quote stays inside it; with escapes, a backslash takes the next
// byte with it.
func skipQuoted(sql string, start int, quote byte, escapes bool) int {
	for i := start + 1; i < len(sql); i++ {
		switch {
		case escapes && sql[i] == '\\':
			i++
		case sql[i] == quote:
			if i+1 < len(sql) && sql[i+1] == quote {
				i++
				continue
			}
			return i + 1
		}
	}
	return len(sql)
}

// dollarTag reports the $tag$ (or $$) that opens s, if one does. A positional
// parameter ($1) is not a tag: a tag must start with a letter or underscore.
func dollarTag(s string) (string, bool) {
	for j := 1; j < len(s); j++ {
		c := s[j]
		if c == '$' {
			return s[:j+1], true
		}
		if !(c == '_' || unicode.IsLetter(rune(c)) || (j > 1 && unicode.IsDigit(rune(c)))) {
			return "", false
		}
	}
	return "", false
}

func isIdentByte(c byte) bool {
	return c == '_' || unicode.IsLetter(rune(c)) || unicode.IsDigit(rune(c))
}

func sqlWords(sql string) []string {
	var words []string
	var b strings.Builder
	flush := func() {
		if b.Len() > 0 {
			words = append(words, strings.ToUpper(b.String()))
			b.Reset()
		}
	}
	for _, r := range sqlCode(sql) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			b.WriteRune(r)
			continue
		}
		flush()
	}
	flush()
	return words
}
