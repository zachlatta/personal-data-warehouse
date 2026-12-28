package query

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/logsafe"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// DescribeTable returns one relation's full catalog: row estimate, index list,
// and every column with its exact Postgres type.
//
// It exists because schema_overview deliberately stopped carrying per-table
// column lists. At 108 relations that dump was ~61KB — too large for some
// clients to render at all, and far too large to keep in context — so agents
// called it once, lost it, and then guessed column names. In 30 days of real
// transcripts 70% of failed warehouse queries were SQLSTATE 42703
// (undefined column) against a long tail of invented names, while per-table
// discovery was used once per ~42 queries because it only existed as a CLI
// subcommand. Discovery has to be cheap, per-table, and available on every
// surface before "don't guess" is advice a caller can actually follow.
func (s *Service) DescribeTable(ctx context.Context, relation string) Response {
	started := time.Now()
	result := Result{SQL: "SELECT pg_attribute + pg_index + pg_class FOR " + relation}
	s.logger.InfoContext(ctx, "describe table started")

	if description := describeFunction(relation); description != "" {
		result.CSV = description
		s.logger.InfoContext(ctx, "describe function completed", "duration", time.Since(started))
		return Response{Results: []Result{result}}
	}

	ref, failure := s.resolveRelation(ctx, relation)
	if failure != "" {
		result.Error = failure
		result.CSV = errorCSV(failure)
		s.logger.InfoContext(ctx, "describe table unresolved", "duration", time.Since(started))
		return Response{Results: []Result{result}}
	}

	described := s.describeTable(ctx, ref)
	if described.Error != "" {
		s.logger.ErrorContext(ctx, "describe table failed", "relation", ref.DisplayName(), "duration", time.Since(started))
		return Response{Results: []Result{described}}
	}

	var out strings.Builder
	out.WriteString("# ")
	out.WriteString(ref.DisplayName())
	if estimate, ok := s.tableRowEstimate(ctx, ref); ok {
		out.WriteString(" (~")
		out.WriteString(formatRowCount(estimate))
		out.WriteString(" rows, estimated)")
	}
	out.WriteString("\n")
	if ref.Schema == "ops" && slices.ContainsFunc(warehouse.Objects, func(obj warehouse.CatalogObject) bool {
		return obj.Schema == "marts_ops" && obj.Name == ref.Name && obj.Kind == "view" && obj.Discoverable && obj.QueryAccess == "public"
	}) {
		out.WriteString("# Public view: marts_ops." + ref.Name + "\n")
	}
	// The catalog's prose for this relation, in full. schema_overview shows
	// only its capped first sentence, and this is where the rest lives — which
	// is what makes truncating there a pointer rather than a loss.
	for _, line := range wrapComment(relationHeadlines[ref.DisplayName()], 88) {
		if line != "" {
			out.WriteString("# " + line + "\n")
		}
	}
	// Columns first: they are the answer, and a caller piping through
	// `head -40` (as real sessions do) must never cut them off behind the
	// index block. Partial-index predicates are elided past a short prefix --
	// on base_gmail.messages they were half the whole reply and nobody
	// writes SQL from them.
	out.WriteString("\n")
	out.WriteString(described.CSV)
	out.WriteString("\n")
	if lines := s.tableIndexList(ctx, ref); len(lines) > 0 {
		out.WriteString("\n# indexes:\n")
		for _, line := range lines {
			out.WriteString("#   ")
			out.WriteString(compactIndexLine(line))
			out.WriteString("\n")
		}
	}

	result.CSV = out.String()
	s.logger.InfoContext(ctx, "describe table completed", "relation", ref.DisplayName(), "duration", time.Since(started))
	return Response{Results: []Result{result}}
}

// resolveRelation turns caller input into a queryable relation. It accepts a
// schema-qualified name, a bare table name (resolved when exactly one schema
// has it), and the known-wrong names agents reach for. Every failure path names
// concrete candidates rather than sending the caller back to schema_overview
// empty-handed, because a bare "no such relation" is what produced the retry
// loops in the first place.
func (s *Service) resolveRelation(ctx context.Context, relation string) (tableRef, string) {
	trimmed := strings.TrimSpace(relation)
	trimmed = strings.TrimSuffix(trimmed, ";")
	if trimmed == "" {
		return tableRef{}, "relation is required, e.g. " + discoveryCall("base_gmail.messages") + ". Run " + discoveryCall("") + " for the relation list."
	}

	parts := strings.Split(trimmed, ".")
	for i, part := range parts {
		parts[i] = strings.Trim(strings.TrimSpace(part), `"`)
	}
	if len(parts) > 2 {
		// A database-qualified name ("postgres.base_gmail.messages"): drop the leading
		// database segment rather than failing, since that prefix is the exact
		// mistake the overview's first line warns about.
		parts = parts[len(parts)-2:]
	}

	name := parts[len(parts)-1]
	schema := ""
	if len(parts) == 2 {
		schema = parts[0]
	}

	if name == "" {
		return tableRef{}, "relation is required, e.g. " + discoveryCall("base_gmail.messages") + ". Run " + discoveryCall("") + " for the relation list."
	}
	if !validIdentifier(name) || (schema != "" && !validIdentifier(schema)) {
		return tableRef{}, fmt.Sprintf("%q is not a relation name — pass a schema-qualified relation like base_gmail.messages.", relation)
	}

	// Postgres folds an unquoted name, so OPS.Pipeline_Health is ops.pipeline_health;
	// the catalog lookups below compare exactly.
	if strings.EqualFold(schema, "ops") && !strings.Contains(trimmed, `"`) {
		schema, name = "ops", strings.ToLower(name)
	}
	matches := s.relationsNamed(ctx, name)
	if schema != "" {
		for _, match := range matches {
			if match.Schema == schema {
				return match, ""
			}
		}
	} else if len(matches) == 1 {
		return matches[0], ""
	} else if len(matches) > 1 {
		return tableRef{}, fmt.Sprintf("%q is ambiguous — it exists as %s. Re-run with the schema-qualified name.", name, displayNames(matches))
	}
	// Not in a discoverable schema: one of the hidden relations the query role
	// still reads (the mutation queue, agent runs, health tables) is described
	// when named, since `pdw sql` answers it anyway. An explicit ops name is
	// looked up even when a public view shares its bare name.
	for _, hidden := range warehouse.QueryReadableHiddenRelations() {
		if hidden.Name == name && (schema == "" || hidden.Schema == schema) {
			return tableRef{Schema: hidden.Schema, Name: hidden.Name}, ""
		}
	}
	if schema == "ops" {
		if view := opsReadView(name); view != "" {
			return tableRef{}, fmt.Sprintf("ops.%s is read through %s. Run %s.", name, view, discoveryCall(view))
		}
	}

	// Nothing matched the name as given. A known wrong name is answered with the
	// right one; otherwise offer relations whose name contains the request, which
	// covers the singular/plural and prefix guesses that dominate 42P01s.
	lowered := strings.ToLower(trimmed)
	if remap, ok := tableRemaps[lowered]; ok {
		return tableRef{}, fmt.Sprintf("there is no %s relation — use %s.", trimmed, remap)
	}
	if remap, ok := tableRemaps[strings.ToLower(name)]; ok {
		return tableRef{}, fmt.Sprintf("there is no %s relation — use %s.", trimmed, remap)
	}
	if near := rankByDomain(s.relationsLike(ctx, name), schema); len(near) > 0 {
		return tableRef{}, fmt.Sprintf("no relation named %s. Closest matches: %s.", trimmed, rankedDisplayNames(near))
	}
	if len(matches) > 0 {
		return tableRef{}, fmt.Sprintf("no relation named %s — %s exists as %s.", trimmed, name, displayNames(matches))
	}
	if schema == "intelligence" || schema == "base_intelligence" {
		return tableRef{}, fmt.Sprintf("no relation named %s. base_intelligence holds only synced tables. For the app's own tables use the connected tool intelligence__describe_table via connection_call or `pdw call`.", trimmed)
	}
	return tableRef{}, fmt.Sprintf("no relation named %s. Run %s for the full relation list.", trimmed, discoveryCall(""))
}

// describeFunction answers a describe of one of the timeline search functions
// with its signature and output shape. This is a successful catalog response,
// not an error hint: `pdw columns timeline.search_text` and the MCP
// describe_table tool should both be usable discovery paths for functions.
// A bare name is accepted for the unambiguous ones (search_text,
// search_hybrid, ...); "context" alone is far too generic to assume the
// timeline function, so it requires the schema.
func describeFunction(relation string) string {
	trimmed := strings.TrimSuffix(strings.TrimSpace(relation), ";")
	parts := strings.Split(trimmed, ".")
	for i, part := range parts {
		parts[i] = strings.ToLower(strings.Trim(strings.TrimSpace(part), `"`))
	}
	if len(parts) > 2 {
		parts = parts[len(parts)-2:]
	}
	name := parts[len(parts)-1]
	schema := ""
	if len(parts) == 2 {
		schema = parts[0]
	}
	if schema != "" && schema != "timeline" {
		return ""
	}
	header := "# timeline." + name + "\n\n"
	searchReturns := "returns SETOF (" + searchHitColumns + ") — use occurred_at for time, text for the matched preview; source_table + source_pk drill to the source row"
	switch name {
	case "search_text":
		return header + "timeline.search_text is a function, not a relation: timeline.search_text(query text, max_results integer DEFAULT 50, sources text[] DEFAULT NULL, since timestamptz DEFAULT NULL, priorities text[] DEFAULT NULL) " + searchReturns + ". Ranked BM25 keyword search; call timeline.search_text_sources() for the valid source tokens."
	case "search_text_exact":
		return header + "timeline.search_text_exact is a function, not a relation: timeline.search_text_exact(query text, max_results integer DEFAULT 50, sources text[] DEFAULT NULL, since timestamptz DEFAULT NULL, priorities text[] DEFAULT NULL) " + searchReturns + ". Literal substring search, recency-ordered; it also matches number-format variants of the needle."
	case "search_hybrid":
		return header + "timeline.search_hybrid is a function, not a relation: timeline.search_hybrid(query text, query_embedding text, embedding_model text, max_results integer DEFAULT 50, sources text[] DEFAULT NULL, since timestamptz DEFAULT NULL, priorities text[] DEFAULT NULL) " + searchReturns + ". It needs a query embedding — use the app's search tool instead of calling it directly, or timeline.search_text for keyword-only."
	case "search_text_sources":
		return header + "timeline.search_text_sources is a function, not a relation: timeline.search_text_sources() returns SETOF (source text) — the valid tokens for the sources parameter of the search functions."
	case "context":
		if schema != "timeline" {
			return ""
		}
		return header + "timeline.context is a function, not a relation: timeline.context(ref text, before integer DEFAULT 5, after integer DEFAULT 5) returns SETOF timeline.events rows — the conversation around a search hit, chosen per source: an email's thread, a Slack message's thread or its channel, the rest of an iMessage/WhatsApp chat, the neighbouring turns of an agent session, and otherwise the neighbouring events of the hit's (source, context) stream. Pass the ref column a search function returned."
	}
	return ""
}

// relationsNamed returns every queryable relation with the given table name.
func (s *Service) relationsNamed(ctx context.Context, name string) []tableRef {
	sql := "SELECT table_schema AS schema, table_name AS name FROM information_schema.tables " +
		"WHERE table_schema = ANY(" + queryableSchemaArraySQL() + ") AND table_name = " + warehouse.SQLString(name) + " " +
		"ORDER BY table_schema"
	return s.relationLookup(ctx, sql)
}

// relationsLike returns queryable relations whose name contains the request, so
// a near miss (messages vs message, event vs events) resolves in one round trip.
func (s *Service) relationsLike(ctx context.Context, name string) []tableRef {
	pattern := "%" + strings.ReplaceAll(strings.ReplaceAll(name, "%", `\%`), "_", `\_`) + "%"
	sql := "SELECT table_schema AS schema, table_name AS name FROM information_schema.tables " +
		"WHERE table_schema = ANY(" + queryableSchemaArraySQL() + ") AND table_name LIKE " + warehouse.SQLString(pattern) + " " +
		"ORDER BY table_schema, table_name"
	return s.relationLookup(ctx, sql)
}

// rankByDomain puts near matches from the requested schema's domain first:
// marts_calendar.x is far likelier to mean base_google_calendar.x than
// base_android_notifications.x, which sorts first alphabetically.
func rankByDomain(refs []tableRef, schema string) []tableRef {
	if schemaDomain(schema) == "" {
		return refs
	}
	ranked := make([]tableRef, 0, len(refs))
	var others []tableRef
	for _, ref := range refs {
		if sameSchemaDomain(schema, ref.Schema) {
			ranked = append(ranked, ref)
		} else {
			others = append(others, ref)
		}
	}
	return append(ranked, others...)
}

// sameSchemaDomain reports whether two layered schemas cover one domain, one
// domain's words holding all of the other's: marts_calendar ~
// base_google_calendar, but not base_ai ~ base_gmail.
func sameSchemaDomain(a, b string) bool {
	da, db := schemaDomain(a), schemaDomain(b)
	if da == "" || db == "" {
		return false
	}
	long, short := strings.Split(da, "_"), strings.Split(db, "_")
	if len(long) < len(short) {
		long, short = short, long
	}
	return !slices.ContainsFunc(short, func(word string) bool { return !slices.Contains(long, word) })
}

// schemaDomain strips the layer prefix: base_google_calendar -> google_calendar.
func schemaDomain(schema string) string {
	schema = strings.ToLower(strings.TrimSpace(schema))
	for _, layer := range []string{"base_", "derived_", "marts_"} {
		if rest, ok := strings.CutPrefix(schema, layer); ok {
			return rest
		}
	}
	return ""
}

func (s *Service) relationLookup(ctx context.Context, sql string) []tableRef {
	result, err := s.runner.Query(ctx, sql, 0)
	if err != nil {
		s.logger.WarnContext(ctx, "relation lookup failed", append(logsafe.SQL(sql), "error_class", logsafe.ErrorClass(err))...)
		return nil
	}
	return schemaTableRefs(result)
}

// tableRowEstimate reads one relation's planner row estimate. Views have none,
// which is reported as absent rather than zero.
func (s *Service) tableRowEstimate(ctx context.Context, ref tableRef) (int64, bool) {
	sql := "SELECT c.reltuples::bigint AS row_estimate FROM pg_class c " +
		"JOIN pg_namespace n ON n.oid = c.relnamespace " +
		"WHERE n.nspname = " + warehouse.SQLString(ref.Schema) + " AND c.relname = " + warehouse.SQLString(ref.Name) + " " +
		"AND c.relkind IN ('r', 'p', 'm') AND c.reltuples >= 0"
	result, err := s.runner.Query(ctx, sql, 1)
	if err != nil || len(result.Rows) == 0 {
		return 0, false
	}
	estimate, ok := int64Value(result.Rows[0]["row_estimate"])
	return estimate, ok
}

// indexPredicateKeepChars is how much of a partial-index WHERE clause the
// listing keeps before an ellipsis.
const indexPredicateKeepChars = 48

func compactIndexLine(line string) string {
	idx := strings.Index(line, " WHERE ")
	if idx < 0 {
		return line
	}
	flag := ""
	for _, suffix := range []string{" [primary key]", " [unique]"} {
		if strings.HasSuffix(line, suffix) {
			flag = suffix
			line = strings.TrimSuffix(line, suffix)
			break
		}
	}
	predicate := line[idx+len(" WHERE "):]
	if len(predicate) > indexPredicateKeepChars {
		predicate = predicate[:indexPredicateKeepChars] + "…"
	}
	return line[:idx] + " WHERE " + predicate + flag
}

// tableIndexList reads one relation's indexes in the same rendering the schema
// overview used to emit, so callers that learned that format keep reading it.
func (s *Service) tableIndexList(ctx context.Context, ref tableRef) []string {
	sql := "SELECT regexp_replace(pg_get_indexdef(ix.indexrelid), '^.* USING ', '') AS def, " +
		"CASE WHEN ix.indisprimary THEN ' [primary key]' WHEN ix.indisunique THEN ' [unique]' ELSE '' END AS flag " +
		"FROM pg_index ix " +
		"JOIN pg_class i ON i.oid = ix.indexrelid " +
		"JOIN pg_class t ON t.oid = ix.indrelid " +
		"JOIN pg_namespace n ON n.oid = t.relnamespace " +
		"WHERE n.nspname = " + warehouse.SQLString(ref.Schema) + " AND t.relname = " + warehouse.SQLString(ref.Name) + " " +
		"AND t.relkind IN ('r', 'p', 'm') " +
		"ORDER BY ix.indisprimary DESC, def"
	result, err := s.runner.Query(ctx, sql, 0)
	if err != nil {
		s.logger.WarnContext(ctx, "describe table index lookup failed", append(logsafe.SQL(sql), "error_class", logsafe.ErrorClass(err))...)
		return nil
	}
	lines := make([]string, 0, len(result.Rows))
	for _, row := range result.Rows {
		def, _ := row["def"].(string)
		flag, _ := row["flag"].(string)
		if def == "" {
			continue
		}
		lines = append(lines, def+flag)
	}
	return lines
}

// rankedDisplayNames keeps the order rankByDomain chose (alphabetical inside
// each group), so the eight shown are the likeliest ones.
func rankedDisplayNames(refs []tableRef) string {
	names := make([]string, 0, len(refs))
	for _, ref := range refs {
		names = append(names, ref.DisplayName())
	}
	return joinDisplayNames(names)
}

func displayNames(refs []tableRef) string {
	names := make([]string, 0, len(refs))
	for _, ref := range refs {
		names = append(names, ref.DisplayName())
	}
	sort.Strings(names)
	return joinDisplayNames(names)
}

// joinDisplayNames shows at most eight names, in the order given.
func joinDisplayNames(names []string) string {
	if len(names) > 8 {
		return strings.Join(names[:8], ", ") + ", ..."
	}
	return strings.Join(names, ", ")
}

// sqlRelationRef matches a schema-qualified relation in a FROM/JOIN/UPDATE/INTO
// position. It is deliberately shallow: the only question asked of it is "does
// this statement reference exactly one relation", where a false negative just
// means the caller gets the plain hint.
var sqlRelationRef = regexp.MustCompile(`(?i)\b(?:from|join|update|into)\s+"?([a-z_][a-z0-9_]*)"?\s*\.\s*"?([a-z_][a-z0-9_]*)"?`)

// relationsInSQL returns the distinct schema-qualified relations a statement
// reads from, in the order they appear. An undefined column is answered with
// the real columns of EVERY relation in play, not just of a lone one: a join is
// where the caller knows least about the schema, so it is exactly where
// withholding the list costs the most. Naming one side would be misleading;
// naming both is not.
func relationsInSQL(sql string) []tableRef {
	var refs []tableRef
	for _, match := range sqlRelationRef.FindAllStringSubmatch(sql, -1) {
		ref := tableRef{Schema: strings.ToLower(match[1]), Name: strings.ToLower(match[2])}
		if slices.Contains(refs, ref) {
			continue
		}
		refs = append(refs, ref)
	}
	return refs
}

// soleRelationInSQL returns the single relation a statement reads from, or
// false when it references none or several.
func soleRelationInSQL(sql string) (tableRef, bool) {
	refs := relationsInSQL(sql)
	if len(refs) != 1 {
		return tableRef{}, false
	}
	return refs[0], true
}

// describeColumnsSQLFor pulls each column's precise type via format_type (e.g.
// text[], bigint, timestamp with time zone) rather than
// information_schema.data_type, which collapses every array to the unhelpful
// "ARRAY". Callers use these types to avoid writing predicates the planner
// rejects, such as `is_deleted = false` against a bigint.
func describeColumnsSQLFor(ref tableRef) string {
	return "SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type " +
		"FROM pg_attribute a " +
		"JOIN pg_class c ON c.oid = a.attrelid " +
		"JOIN pg_namespace n ON n.oid = c.relnamespace " +
		"WHERE n.nspname = " + warehouse.SQLString(ref.Schema) + " AND c.relname = " + warehouse.SQLString(ref.Name) + " " +
		"AND a.attnum > 0 AND NOT a.attisdropped " +
		"ORDER BY a.attnum"
}

// relationColumnNames returns a relation's column names, or nil if it cannot be
// read. Used to answer an undefined-column error with the columns that do
// exist, which is the shortest path from a wrong guess to a working query.
func (s *Service) relationColumnNames(ctx context.Context, ref tableRef) []string {
	result, err := s.runner.Query(ctx, describeColumnsSQLFor(ref), 0)
	if err != nil {
		return nil
	}
	return describedColumnNames(result)
}

// int64Value normalizes the driver's numeric representations of a bigint
// column, which vary by driver and by whether the value round-tripped through
// JSON.
func int64Value(value any) (int64, bool) {
	switch v := value.(type) {
	case int64:
		return v, true
	case json.Number:
		n, err := v.Int64()
		return n, err == nil
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case float64:
		return int64(v), true
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		return n, err == nil
	}
	return 0, false
}

func validIdentifier(value string) bool {
	if value == "" {
		return false
	}
	for i := 0; i < len(value); i++ {
		ch := value[i]
		switch {
		case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z', ch == '_':
		case ch >= '0' && ch <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}
