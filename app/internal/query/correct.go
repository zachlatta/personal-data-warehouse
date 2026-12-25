package query

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// Correcting a statement.
//
// Agents guess a column before reading the relation, and a hint only repairs
// the next call. So when Postgres refuses a statement for a name or type that
// has exactly one meaning here, the server runs the statement that was meant
// and says what it changed. The rules that keep that honest:
//
//   - Only the token at the position Postgres reports is touched, never a
//     string or a comment, and only once the relation it belongs to is certain.
//   - A column is replaced only by one holding the same fact (the catalog's
//     column_synonyms, `id` for the relation's own key, or the same letters
//     with the underscores moved). A name with two possible meanings, or one
//     the statement defines itself, keeps its error and hint.
//   - The corrected statement goes through the same read-only validator, login,
//     role and timeout as any other.
//   - Rows are returned only to a caller that shows the correction beside them
//     (AllowCorrections). Any other caller gets the error with the corrected
//     statement in it.

// maxCorrectionSteps bounds the corrections in one statement: Postgres reports
// one bad name at a time, and refusing one costs only a parse.
const maxCorrectionSteps = 24

// maxCorrectedSQLInError bounds the corrected statement quoted in an error.
const maxCorrectedSQLInError = 4000

type sqlTokenKind int

const (
	tokenWord sqlTokenKind = iota
	tokenQuotedWord
	tokenString
	tokenNumber
	tokenSymbol
)

type sqlToken struct {
	kind sqlTokenKind
	// text is the lower-cased word, the unquoted identifier, the symbol, or a
	// string as written.
	text       string
	start, end int
	// parent is the index of the "(" this token sits in, or -1. A "(" and its
	// ")" belong to the group around them.
	parent int
}

func (t sqlToken) isName() bool { return t.kind == tokenWord || t.kind == tokenQuotedWord }

func (t sqlToken) is(words ...string) bool {
	return (t.kind == tokenWord || t.kind == tokenSymbol) && slices.Contains(words, t.text)
}

const sqlOperatorBytes = "+-*/<>=~!@#%^&|?"

// tokenizeSQL splits a statement into tokens with byte offsets, skipping
// comments with the same rules as sqlCode.
func tokenizeSQL(sql string) []sqlToken {
	tokens := make([]sqlToken, 0, len(sql)/4)
	parent := -1
	add := func(kind sqlTokenKind, text string, start, end int) {
		tokens = append(tokens, sqlToken{kind: kind, text: text, start: start, end: end, parent: parent})
	}
	for i := 0; i < len(sql); {
		c := sql[i]
		switch {
		case strings.HasPrefix(sql[i:], "--"):
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
		case strings.HasPrefix(sql[i:], "/*"):
			i = skipBlockComment(sql, i)
		case c == '\'':
			escapes := i > 0 && (sql[i-1] == 'E' || sql[i-1] == 'e') && (i < 2 || !isIdentByte(sql[i-2]))
			end := skipQuoted(sql, i, '\'', escapes)
			add(tokenString, sql[i:end], i, end)
			i = end
		case c == '"':
			end := skipQuoted(sql, i, '"', false)
			text := strings.TrimSuffix(sql[i+1:end], `"`)
			add(tokenQuotedWord, strings.ReplaceAll(text, `""`, `"`), i, end)
			i = end
		case c == '$':
			if tag, ok := dollarTag(sql[i:]); ok {
				end := len(sql)
				if at := strings.Index(sql[i+len(tag):], tag); at >= 0 {
					end = i + 2*len(tag) + at
				}
				add(tokenString, sql[i:end], i, end)
				i = end
				continue
			}
			add(tokenSymbol, "$", i, i+1)
			i++
		case c >= '0' && c <= '9':
			end := i
			for end < len(sql) && (isIdentByte(sql[end]) || sql[end] == '.') {
				end++
			}
			add(tokenNumber, sql[i:end], i, end)
			i = end
		case isIdentByte(c) || c >= 0x80:
			end := i
			for end < len(sql) && (isIdentByte(sql[end]) || sql[end] >= 0x80 || sql[end] == '$') {
				end++
			}
			add(tokenWord, strings.ToLower(sql[i:end]), i, end)
			i = end
		case c == '(':
			add(tokenSymbol, "(", i, i+1)
			parent = len(tokens) - 1
			i++
		case c == ')':
			if parent >= 0 {
				parent = tokens[parent].parent
			}
			add(tokenSymbol, ")", i, i+1)
			i++
		case strings.HasPrefix(sql[i:], "::"):
			add(tokenSymbol, "::", i, i+2)
			i += 2
		case strings.IndexByte(sqlOperatorBytes, c) >= 0:
			end := i + 1
			for end < len(sql) && strings.IndexByte(sqlOperatorBytes, sql[end]) >= 0 &&
				!strings.HasPrefix(sql[end:], "--") && !strings.HasPrefix(sql[end:], "/*") {
				end++
			}
			add(tokenSymbol, sql[i:end], i, end)
			i = end
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			i++
		default:
			add(tokenSymbol, string(c), i, i+1)
			i++
		}
	}
	return tokens
}

// skipBlockComment returns the index just past the (nestable) comment at i.
func skipBlockComment(sql string, i int) int {
	depth := 0
	for i < len(sql) {
		switch {
		case strings.HasPrefix(sql[i:], "/*"):
			depth++
			i += 2
		case strings.HasPrefix(sql[i:], "*/"):
			depth--
			i += 2
			if depth == 0 {
				return i
			}
		default:
			i++
		}
	}
	return i
}

// nameChain is a dotted name: tokens first..last, with its parts unquoted.
type nameChain struct {
	parts       []string
	first, last int
}

func nameChainAt(tokens []sqlToken, i int) (nameChain, bool) {
	if i < 0 || i >= len(tokens) || !tokens[i].isName() {
		return nameChain{}, false
	}
	chain := nameChain{parts: []string{tokens[i].text}, first: i, last: i}
	for chain.last+2 < len(tokens) && tokens[chain.last+1].is(".") && tokens[chain.last+2].isName() {
		chain.last += 2
		chain.parts = append(chain.parts, tokens[chain.last].text)
	}
	return chain, true
}

// fromItem is one entry of a FROM list. known is false for a CTE, a subquery
// or any function but a timeline search, whose columns are not known here.
type fromItem struct {
	alias string
	ref   tableRef
	known bool
	// at is the item's first token. name is set when it is one bare name (a
	// CTE's, if one is in scope), open is the "(" of a parenthesized item and
	// columnList that of `AS alias(a, b)`; -1 without one.
	at, open, columnList int
	name                 string
}

var fromListEnd = []string{"where", "group", "order", "having", "limit", "offset", "fetch", "window", "for", "union", "intersect", "except", "select"}

var notAnAlias = append([]string{"on", "using", "join", "inner", "left", "right", "full", "cross", "natural", "as", "tablesample", "with", "lateral"}, fromListEnd...)

// armMembers returns the tokens in group that belong to the same
// UNION/INTERSECT/EXCEPT arm as token pos.
func armMembers(tokens []sqlToken, group, pos int) []int {
	members := []int{}
	for j := range tokens {
		if tokens[j].parent == group {
			members = append(members, j)
		}
	}
	return armOf(tokens, members, pos)
}

// armOf is armMembers for a group whose members are at hand.
func armOf(tokens []sqlToken, members []int, pos int) []int {
	at := slices.Index(members, pos)
	if at < 0 {
		return members
	}
	from, to := 0, len(members)
	for k, j := range members {
		if tokens[j].is("union", "intersect", "except") {
			if k < at {
				from = k + 1
			} else if k > at {
				to = k
				break
			}
		}
	}
	return members[from:to]
}

// selectScope returns the FROM items of the innermost SELECT around token i
// and the "(" to continue outward from (-1 at the top). ok is false when no
// SELECT encloses the token.
func selectScope(tokens []sqlToken, i int) (items []fromItem, outer int, ok bool) {
	for {
		group := tokens[i].parent
		members := armMembers(tokens, group, i)
		if slices.ContainsFunc(members, func(j int) bool { return tokens[j].is("select") }) {
			return fromItems(tokens, members), group, true
		}
		if group < 0 {
			return nil, -1, false
		}
		i = group
	}
}

// definesName reports whether the SELECT around token i, or one enclosing it,
// names an output column name: `thread_ts AS ts ... WHERE ts` asks about the
// thread, whatever else the relation has. A subquery in a FROM list or a CTE
// cannot be asking for the output of the SELECT that reads it.
func definesName(tokens []sqlToken, i int, name string) bool {
	for i >= 0 {
		group := tokens[i].parent
		if slices.Contains(outputNames(tokens, group, i), name) {
			return true
		}
		if group > 0 && tokens[group-1].is("from", "join", "as", "materialized", "lateral") {
			return false
		}
		i = group
	}
	return false
}

// notBeforeAlias are the words that can stand before a column in a select
// list, where the end of an expression would make the next name its alias.
var notBeforeAlias = []string{"select", "distinct", "all", "and", "or", "not", "is", "in", "like", "ilike", "between", "similar", "to", "when", "then", "else", "case", "from", "collate", "interval"}

// outputNames lists the aliases in the select list of the UNION arm around
// token pos inside group, with AS or without it.
func outputNames(tokens []sqlToken, group, pos int) []string {
	names := []string{}
	inList, previous := false, -1
	for _, j := range armMembers(tokens, group, pos) {
		token := tokens[j]
		switch {
		case token.is("select"):
			inList = true
		case token.is("from", "union", "intersect", "except", "where") && !(previous >= 0 && tokens[previous].is("distinct")):
			inList = false
		case inList && token.isName() && previous >= 0 && endsExpression(tokens, previous):
			names = append(names, token.text)
		}
		previous = j
	}
	return names
}

// endsExpression reports whether a name after token i is an alias.
func endsExpression(tokens []sqlToken, i int) bool {
	token := tokens[i]
	if token.is("as") {
		return true
	}
	if token.is(")") {
		// DISTINCT ON (...) is followed by the first column, not an alias.
		open := i - 1
		for open >= 0 && (!tokens[open].is("(") || tokens[open].parent != token.parent) {
			open--
		}
		return open < 2 || !tokens[open-1].is("on") || !tokens[open-2].is("distinct")
	}
	return token.is("]") || (token.kind != tokenSymbol && !token.is(notBeforeAlias...))
}

func fromItems(tokens []sqlToken, members []int) []fromItem {
	items := []fromItem{}
	inFrom, expectItem := false, false
	for k := 0; k < len(members); k++ {
		token := tokens[members[k]]
		switch {
		case token.is("from") && (k == 0 || !tokens[members[k-1]].is("distinct")):
			inFrom, expectItem = true, true
			continue
		case !inFrom:
			continue
		case token.is(fromListEnd...):
			inFrom, expectItem = false, false
			continue
		case token.is(",") || token.is("join"):
			expectItem = true
			continue
		case !expectItem || token.is("lateral", "only"):
			continue
		}
		expectItem = false
		item := fromItem{at: members[k], open: -1, columnList: -1}
		if chain, ok := nameChainAt(tokens, members[k]); ok {
			k += chain.last - chain.first
			call := k+1 < len(members) && tokens[members[k+1]].is("(")
			item.alias = chain.parts[len(chain.parts)-1]
			if len(chain.parts) == 2 && (!call || (chain.parts[0] == "timeline" && searchFunctionSignatures[chain.parts[1]] != "")) {
				item.ref, item.known = tableRef{Schema: chain.parts[0], Name: chain.parts[1]}, true
			}
			if call {
				k += 2
			} else if len(chain.parts) == 1 {
				item.name = chain.parts[0]
			}
		} else if token.is("(") {
			if k+1 < len(members) && tokens[members[k+1]].is(")") {
				item.open = members[k]
			}
			k++
		}
		if k+2 < len(members) && tokens[members[k+1]].is("with") && tokens[members[k+2]].is("ordinality") {
			k += 2
		}
		if k+1 < len(members) && tokens[members[k+1]].is("as") {
			k++
		}
		if k+1 < len(members) {
			if next := tokens[members[k+1]]; next.isName() && !next.is(notAnAlias...) {
				item.alias = next.text
				k++
				if k+2 < len(members) && tokens[members[k+1]].is("(") && tokens[members[k+2]].is(")") {
					item.columnList = members[k+1]
				}
			}
		}
		items = append(items, item)
	}
	return items
}

// sqlEdit replaces sql[start:end].
type sqlEdit struct {
	start, end int
	text       string
	// note says what changed, for the caller.
	note string
	// alternatives is true when the replacement has another candidate (the
	// same instant stored as a second type).
	alternatives bool
}

// sqlCorrector corrects one statement, remembering each relation's columns.
type sqlCorrector struct {
	service *Service
	columns map[tableRef][]string
	// variant picks the nth candidate where a name has more than one.
	variant int
}

// searchHitSynonyms are the wrong names for a search function's columns, which
// are not a catalog relation's.
var searchHitSynonyms = map[string][]string{
	"actor": {"who"}, "sender": {"who"},
	"body_text": {"text"},
	"event_ts":  {"occurred_at"}, "event_time": {"occurred_at"}, "event_at": {"occurred_at"},
	"timestamp": {"occurred_at"}, "ts": {"occurred_at"},
}

func (c *sqlCorrector) relationColumns(ctx context.Context, ref tableRef) []string {
	if ref.Schema == "timeline" && searchFunctionSignatures[ref.Name] != "" {
		return strings.Split(searchHitColumns, ", ")
	}
	if columns, ok := c.columns[ref]; ok {
		return columns
	}
	columns := c.service.relationColumnNames(ctx, ref)
	c.columns[ref] = columns
	return columns
}

var (
	missingColumnRe     = regexp.MustCompile(`^column (?:"([^"]+)"|(\S+)) does not exist$`)
	missingRelationRe   = regexp.MustCompile(`^relation "([^"]+)" does not exist$`)
	integerAsBooleanRe  = regexp.MustCompile(`^argument of .+ must be type boolean, not type (?:bigint|integer|smallint)$`)
	booleanInIntegerRe  = regexp.MustCompile(`^(?:COALESCE|CASE) types (?:bigint|integer|smallint) and boolean cannot be matched$`)
	integerEqBooleanRe  = regexp.MustCompile(`^operator does not exist: (?:bigint|integer|smallint) (?:=|<>) boolean$`)
	textJSONOperatorRe  = regexp.MustCompile(`^operator does not exist: text (?:->>?|#>>?) \w+$`)
	jsonbTextOperatorRe = regexp.MustCompile(`^operator does not exist: jsonb !?(?:~~\*?|~\*?) \w+$`)
	regexRepeatMessage  = "invalid repetition count"
	regexRepeatCountRe  = regexp.MustCompile(`^\{(\d+)(,(\d*))?\}`)
	// regexPlainFlagsRe is a flags argument that leaves the pattern's syntax
	// alone; x, q, b and e do not.
	regexPlainFlagsRe = regexp.MustCompile(`^'[cgimnpstw]*'$`)
	// regexModeRe is a pattern that opens by changing its own syntax.
	regexModeRe          = regexp.MustCompile(`^(?:'|\$\w*\$)(?:\*\*\*|\(\?[a-z]*[xqbe])`)
	booleanLiteralNumber = map[string]string{"true": "1", "false": "0"}
)

// correct returns the edits that answer one Postgres error, or none when the
// answer is not certain.
func (c *sqlCorrector) correct(ctx context.Context, sql string, pgErr *pgconn.PgError) []sqlEdit {
	tokens := tokenizeSQL(sql)
	if pgErr.Code == "2201B" && strings.Contains(pgErr.Message, regexRepeatMessage) {
		return regexRepeatEdits(sql, tokens)
	}
	at := tokenAtPosition(sql, tokens, int(pgErr.Position))
	if at < 0 {
		return nil
	}
	var edit sqlEdit
	var ok bool
	switch pgErr.Code {
	case "42703":
		edit, ok = c.columnEdit(ctx, tokens, at, pgErr.Message)
	case "42P01":
		edit, ok = relationEdit(tokens, at, pgErr.Message)
	case "42804":
		edit, ok = booleanEdit(sql, tokens, at, pgErr.Message)
	case "42883":
		edit, ok = operatorEdit(sql, tokens, at, pgErr.Message)
	}
	if !ok {
		return nil
	}
	return []sqlEdit{edit}
}

// tokenAtPosition finds the token starting at a Postgres error position, which
// counts characters from 1.
func tokenAtPosition(sql string, tokens []sqlToken, position int) int {
	if position <= 0 {
		return -1
	}
	offset, chars := len(sql), 0
	for i := range sql {
		if chars++; chars == position {
			offset = i
			break
		}
	}
	return slices.IndexFunc(tokens, func(t sqlToken) bool { return t.start == offset })
}

func (c *sqlCorrector) columnEdit(ctx context.Context, tokens []sqlToken, at int, message string) (sqlEdit, bool) {
	match := missingColumnRe.FindStringSubmatch(message)
	chain, ok := nameChainAt(tokens, at)
	if match == nil || !ok || len(chain.parts) > 2 {
		return sqlEdit{}, false
	}
	missing := chain.parts[len(chain.parts)-1]
	if named := match[1] + match[2]; named != strings.Join(chain.parts, ".") && named != missing {
		return sqlEdit{}, false
	}
	last := tokens[chain.last]
	replace := func(ref tableRef, qualifier string, candidates []string) (sqlEdit, bool) {
		if len(candidates) > 1 && readAsText(tokens, chain) {
			return sqlEdit{}, false
		}
		column := candidates[min(c.variant, len(candidates)-1)]
		return sqlEdit{
			start: last.start, end: last.end, text: qualifier + column,
			note:         fmt.Sprintf("%s -> %s (%s)", missing, column, ref.DisplayName()),
			alternatives: len(candidates) > 1,
		}, true
	}

	if len(chain.parts) == 2 {
		for i := at; i >= 0; {
			items, outer, ok := selectScope(tokens, i)
			if !ok {
				return sqlEdit{}, false
			}
			if n := slices.IndexFunc(items, func(item fromItem) bool { return item.alias == chain.parts[0] }); n >= 0 {
				if !items[n].known {
					return sqlEdit{}, false
				}
				if candidates := columnSynonyms(items[n].ref, missing, c.relationColumns(ctx, items[n].ref)); len(candidates) > 0 {
					return replace(items[n].ref, "", candidates)
				}
				return sqlEdit{}, false
			}
			i = outer
		}
		return sqlEdit{}, false
	}

	if definesName(tokens, at, missing) {
		return sqlEdit{}, false
	}
	// An unqualified name belongs to this SELECT's own relations, all of them
	// known, and to exactly one of them.
	items, _, ok := selectScope(tokens, at)
	if !ok || len(items) == 0 {
		return sqlEdit{}, false
	}
	owner, candidates := -1, []string(nil)
	for n, item := range items {
		if !item.known {
			return sqlEdit{}, false
		}
		columns := c.relationColumns(ctx, item.ref)
		found := columnSynonyms(item.ref, missing, columns)
		if len(found) == 0 && !mayMean(item.ref, missing, columns) {
			continue
		}
		if owner >= 0 || len(found) == 0 {
			return sqlEdit{}, false
		}
		owner, candidates = n, found
	}
	if owner < 0 {
		return sqlEdit{}, false
	}
	qualifier := ""
	if len(items) > 1 {
		if !postgresRoleIdentifier.MatchString(items[owner].alias) {
			return sqlEdit{}, false
		}
		qualifier = items[owner].alias + "."
	}
	return replace(items[owner].ref, qualifier, candidates)
}

// readAsText reports a name cast to text. One instant stored as two types
// (Slack's message_datetime and message_ts) reads differently there.
func readAsText(tokens []sqlToken, chain nameChain) bool {
	next := chain.last + 1
	if next+1 >= len(tokens) || !tokens[next+1].is("text", "varchar", "char", "character") {
		return false
	}
	return tokens[next].is("::") || (tokens[next].is("as") && chain.first >= 2 && tokens[chain.first-1].is("(") && tokens[chain.first-2].is("cast"))
}

// mayMean reports a relation that could be the one a missing name is about even
// though columnSynonyms names no column of it: the catalog lists the name there
// (an empty list refuses it), every relation has an id of some kind, or its
// columns could not be read. Another joined relation is not the sole owner then.
func mayMean(ref tableRef, missing string, columns []string) bool {
	_, listed := listedSynonyms(ref, missing)
	return listed || len(columns) == 0 || strings.EqualFold(missing, "id")
}

func listedSynonyms(ref tableRef, missing string) ([]string, bool) {
	synonyms := warehouse.ColumnSynonyms[ref.DisplayName()]
	if searchFunctionSignatures[ref.Name] != "" && ref.Schema == "timeline" {
		synonyms = searchHitSynonyms
	}
	listed, ok := synonyms[strings.ToLower(missing)]
	return listed, ok
}

// columnSynonyms names the columns of ref that hold the fact a missing name
// asks for: the catalog's column_synonyms, the relation's own key for a bare
// `id`, or the one column spelled the same but for underscores. A plural is not
// the same name: it is as often the count of the thing (error, errors).
func columnSynonyms(ref tableRef, missing string, columns []string) []string {
	missing = strings.ToLower(missing)
	if len(columns) == 0 || slices.Contains(columns, missing) {
		return nil
	}
	var out []string
	if listed, ok := listedSynonyms(ref, missing); ok {
		// An empty list marks a near-identical name that is another fact.
		for _, column := range listed {
			if slices.Contains(columns, column) {
				out = append(out, column)
			}
		}
		return out
	}
	if missing == "id" {
		if key := relationKeyColumn(ref.Name, columns); key != "" {
			return []string{key}
		}
		return nil
	}
	// Every warehouse relation with a write timestamp names it either synced_at
	// or ingested_at, never both (enforced by test_sql_corrections.py).
	if missing == "ingested_at" && slices.Contains(columns, "synced_at") {
		return []string{"synced_at"}
	}
	if missing == "synced_at" && slices.Contains(columns, "ingested_at") {
		return []string{"ingested_at"}
	}
	flat := strings.ReplaceAll(missing, "_", "")
	for _, column := range columns {
		if strings.ReplaceAll(strings.ToLower(column), "_", "") == flat {
			out = append(out, column)
		}
	}
	if len(out) != 1 {
		return nil
	}
	return out
}

func relationEdit(tokens []sqlToken, at int, message string) (sqlEdit, bool) {
	match := missingRelationRe.FindStringSubmatch(message)
	chain, ok := nameChainAt(tokens, at)
	if match == nil || !ok || strings.Join(chain.parts, ".") != match[1] {
		return sqlEdit{}, false
	}
	target := sameRelation(match[1])
	if target == "" || target == match[1] {
		return sqlEdit{}, false
	}
	return sqlEdit{start: tokens[chain.first].start, end: tokens[chain.last].end, text: target, note: match[1] + " -> " + target}, true
}

// sameRelation names the one readable relation a wrong relation name can only
// mean: a rename the catalog or tableRemaps records, or the relation of that
// name in the same domain (gmail.messages, marts_slack.messages). "" when there
// is none, or when a second relation of that domain has the same name, in
// another layer or another source.
func sameRelation(name string) string {
	schema, relation, qualified := strings.Cut(name, ".")
	readable := []tableRef{}
	for _, obj := range warehouse.Objects {
		if obj.IsRelation() && obj.QueryAccess != "denied" && (obj.Discoverable || obj.QueryAccess == "app_only") {
			readable = append(readable, tableRef{Schema: obj.Schema, Name: obj.Name})
		}
	}
	// only is the target when no other relation of its name shares its domain,
	// and it is not every source's where one source's was asked for.
	only := func(target tableRef) string {
		if qualified && strings.HasSuffix(schemaOrDomain(schema), "_"+schemaOrDomain(target.Schema)) {
			return ""
		}
		for _, other := range readable {
			if other.Name == target.Name && other.Schema != target.Schema &&
				(sameDomain(other.Schema, target.Schema) || (qualified && sameDomain(other.Schema, schema))) {
				return ""
			}
		}
		return target.DisplayName()
	}
	candidates := []string{name}
	if qualified {
		candidates = append(candidates, strings.TrimPrefix(schema, "base_")+"_"+relation)
		if schema == "ops" {
			// The bare name alone says which relation only inside ops.
			candidates = append(candidates, relation)
		}
	}
	for _, candidate := range candidates {
		// A remap can explain itself after the name: "ops.x (one row per ...)".
		target, _, _ := strings.Cut(tableRemaps[candidate], " ")
		if n := slices.IndexFunc(readable, func(ref tableRef) bool { return ref.DisplayName() == target }); n >= 0 {
			return only(readable[n])
		}
	}
	for _, ref := range readable {
		if qualified && ref.Name == relation && sameDomain(ref.Schema, schema) {
			return only(ref)
		}
	}
	return ""
}

// sameDomain reports whether two schemas are one domain in different layers.
// Nothing looser holds: marts_photos has every source's photos and
// base_android_photos one source's, so neither answers for the other.
func sameDomain(a, b string) bool { return schemaOrDomain(a) == schemaOrDomain(b) }

// schemaOrDomain is a schema without its layer: finance for marts_finance, and
// for a bare finance.
func schemaOrDomain(schema string) string {
	if domain := schemaDomain(schema); domain != "" {
		return domain
	}
	return schema
}

// booleanEdit gives an integer 0/1 flag the boolean reading the statement
// asked for: NOT flag -> NOT (flag <> 0), COALESCE(flag, false) -> COALESCE(flag, 0).
func booleanEdit(sql string, tokens []sqlToken, at int, message string) (sqlEdit, bool) {
	if booleanInIntegerRe.MatchString(message) {
		return booleanLiteralEdit(tokens, at)
	}
	if !integerAsBooleanRe.MatchString(message) {
		return sqlEdit{}, false
	}
	chain, ok := nameChainAt(tokens, at)
	if !ok || tokens[at].is("case") {
		return sqlEdit{}, false
	}
	last := chain.last
	if last+1 < len(tokens) && tokens[last+1].is("(") {
		// A call: its own closing bracket is the next one in the same group.
		for last += 2; last < len(tokens) && (!tokens[last].is(")") || tokens[last].parent != tokens[at].parent); last++ {
		}
	}
	if last >= len(tokens) {
		return sqlEdit{}, false
	}
	// Anything but the end of the operand means the flag is part of a larger
	// expression, which this would change.
	if last+1 < len(tokens) && !tokens[last+1].is(")", ",", ";", "and", "or", "then", "is", "group", "order", "limit", "having", "offset", "union", "from", "as") {
		return sqlEdit{}, false
	}
	operand := sql[tokens[at].start:tokens[last].end]
	text := "(" + operand + " <> 0)"
	return sqlEdit{start: tokens[at].start, end: tokens[last].end, text: text, note: operand + " -> " + text + " (an integer 0/1 flag)"}, true
}

func booleanLiteralEdit(tokens []sqlToken, at int) (sqlEdit, bool) {
	if at >= len(tokens) || tokens[at].kind != tokenWord {
		return sqlEdit{}, false
	}
	number, ok := booleanLiteralNumber[tokens[at].text]
	if !ok {
		return sqlEdit{}, false
	}
	return sqlEdit{start: tokens[at].start, end: tokens[at].end, text: number, note: tokens[at].text + " -> " + number + " (an integer 0/1 flag)"}, true
}

// operatorEdit handles an operator whose left side is a plain column of the
// wrong type: text holding JSON, jsonb matched as text, a flag compared to a
// boolean.
func operatorEdit(sql string, tokens []sqlToken, at int, message string) (sqlEdit, bool) {
	if integerEqBooleanRe.MatchString(message) {
		return booleanLiteralEdit(tokens, at+1)
	}
	cast := ""
	switch {
	case textJSONOperatorRe.MatchString(message):
		cast = "::jsonb"
	case jsonbTextOperatorRe.MatchString(message):
		cast = "::text"
	default:
		return sqlEdit{}, false
	}
	left := at - 1
	if left >= 0 && tokens[left].is("not") {
		left--
	}
	if left < 0 || !tokens[left].isName() {
		return sqlEdit{}, false
	}
	first := left
	for first >= 2 && tokens[first-1].is(".") && tokens[first-2].isName() {
		first -= 2
	}
	if first > 0 && tokens[first-1].kind == tokenSymbol && !tokens[first-1].is("(", ",") {
		return sqlEdit{}, false
	}
	column := sql[tokens[first].start:tokens[left].end]
	return sqlEdit{start: tokens[left].end, end: tokens[left].end, text: cast, note: column + " -> " + column + cast}, true
}

// regexRepeatEdits splits every {m,n} past Postgres' limit of 255 in the
// statement's regular expressions into repeats that match the same strings.
func regexRepeatEdits(sql string, tokens []sqlToken) []sqlEdit {
	var edits []sqlEdit
	for i, token := range tokens {
		if token.kind != tokenString || !isRegexArgument(tokens, i) {
			continue
		}
		if split, ok := splitRegexRepeats(token.text); ok && !regexModeRe.MatchString(token.text) {
			edits = append(edits, sqlEdit{start: token.start, end: token.end, text: split,
				note: "a regex repeat past 255 -> the same repeat in parts (Postgres' limit is 255)"})
		}
	}
	return edits
}

// isRegexArgument reports whether a string is the whole of a pattern written
// plainly: the right side of a regex operator, or the pattern argument of
// regexp_*() or substring(). A string with its own escapes (the E and U& forms),
// or one joined to another, says something its text does not, so it is not.
func isRegexArgument(tokens []sqlToken, i int) bool {
	if i == 0 || (i+1 < len(tokens) && (tokens[i+1].is("||") || tokens[i+1].kind == tokenString)) {
		return false
	}
	previous := tokens[i-1]
	if previous.is("~", "~*", "!~", "!~*") {
		return true
	}
	open := tokens[i].parent
	if open <= 0 || i+1 >= len(tokens) || !tokens[open-1].isName() {
		return false
	}
	function := tokens[open-1].text
	if function == "substring" && previous.is("from") {
		return tokens[i+1].is(")")
	}
	if !previous.is(",") || !tokens[i+1].is(",", ")") {
		return false
	}
	// Every one of these takes the pattern second and its flags last.
	flags := 2
	switch {
	case function == "substring":
	case function == "regexp_replace":
		flags = 3
	case !strings.HasPrefix(function, "regexp_"):
		return false
	}
	argument := 0
	for j := open + 1; j < len(tokens) && tokens[j].start < tokens[i].start; j++ {
		if tokens[j].parent == open && tokens[j].is(",") {
			argument++
		}
	}
	if argument != 1 {
		return false
	}
	for j, end := i+1, closingBracket(tokens, open); j < len(tokens) && tokens[j].start < end; j++ {
		if tokens[j].parent == open && tokens[j].is(",") {
			argument++
		} else if argument >= flags && (tokens[j].isName() || (tokens[j].kind == tokenString && !regexPlainFlagsRe.MatchString(tokens[j].text))) {
			return false
		}
	}
	return true
}

// closingBracket is the offset of the ")" that closes the "(" at open.
func closingBracket(tokens []sqlToken, open int) int {
	for j := open + 1; j < len(tokens); j++ {
		if tokens[j].is(")") && tokens[j].parent == tokens[open].parent {
			return tokens[j].start
		}
	}
	return tokens[len(tokens)-1].end
}

// maxSplitRepeat bounds a repeat worth splitting; a larger one is a mistake.
const maxSplitRepeat = 5000

// splitRegexRepeats rewrites x{m,n} with a bound past 255 as x{..}x{..} with
// the same total, which matches exactly the same strings. Only a single-
// character atom is split: a group would renumber its captures, and an escape
// that names a character by number has an end this does not work out.
func splitRegexRepeats(pattern string) (string, bool) {
	var out strings.Builder
	changed := false
	atom := ""
	for i := 0; i < len(pattern); {
		repeat := regexRepeatCountRe.FindStringSubmatch(pattern[i:])
		if repeat == nil || atom == "" {
			end, repeatable := regexAtomEnd(pattern, i)
			atom = ""
			if repeatable {
				atom = pattern[i:end]
			}
			out.WriteString(pattern[i:end])
			i = end
			continue
		}
		low, _ := strconv.Atoi(repeat[1])
		high, _ := strconv.Atoi(repeat[3])
		unbounded := repeat[2] != "" && repeat[3] == ""
		if repeat[2] == "" || unbounded {
			high = low
		}
		i += len(repeat[0])
		lazy := ""
		if i < len(pattern) && pattern[i] == '?' {
			lazy = "?"
			i++
		}
		if high <= 255 || high > maxSplitRepeat || low > high {
			out.WriteString(repeat[0] + lazy)
			atom = ""
			continue
		}
		changed = true
		for first := true; high > 0 || (unbounded && first); first = false {
			lowPart, highPart := min(low, 255), min(high, 255)
			if lowPart == 255 && low > 255 {
				highPart = 255
			}
			low, high = low-lowPart, high-highPart
			if !first {
				out.WriteString(atom)
			}
			switch {
			case unbounded && high == 0:
				fmt.Fprintf(&out, "{%d,}", lowPart)
			case repeat[2] == "" || lowPart == highPart:
				fmt.Fprintf(&out, "{%d}", highPart)
			default:
				fmt.Fprintf(&out, "{%d,%d}", lowPart, highPart)
			}
			out.WriteString(lazy)
		}
		atom = ""
	}
	return out.String(), changed
}

// regexAtomEnd is the end of the atom at i: an escape, a bracket expression, or
// one character. repeatable is false for anything but an atom that matches one
// character: syntax, an assertion, a back reference, or an escape that spells a
// character out (\u0041, \x41, \101, \cA), which is read to the end of its word.
func regexAtomEnd(pattern string, i int) (end int, repeatable bool) {
	switch pattern[i] {
	case '\\':
		if i+1 >= len(pattern) {
			return len(pattern), false
		}
		escaped := pattern[i+1]
		switch {
		case strings.IndexByte("dswDSWnrtfv", escaped) >= 0:
			return i + 2, true
		case strings.IndexByte("mMyYAZ", escaped) >= 0:
			return i + 2, false
		case isIdentByte(escaped):
			for end = i + 2; end < len(pattern) && isIdentByte(pattern[end]); end++ {
			}
			return end, false
		}
		// Before any other character, a backslash is that character itself.
		_, size := utf8.DecodeRuneInString(pattern[i+1:])
		return i + 1 + size, escaped != '\''
	case '[':
		j := i + 1
		if j < len(pattern) && pattern[j] == '^' {
			j++
		}
		for first := true; j < len(pattern); first = false {
			switch {
			case pattern[j] == '\\':
				j++
			case pattern[j] == '[' && j+1 < len(pattern) && strings.IndexByte(":.=", pattern[j+1]) >= 0:
				if end := strings.Index(pattern[j+2:], pattern[j+1:j+2]+"]"); end >= 0 {
					j += end + 3
				}
			case pattern[j] == ']' && !first:
				return j + 1, true
			}
			j++
		}
		return len(pattern), false
	}
	_, size := utf8.DecodeRuneInString(pattern[i:])
	return i + size, !strings.Contains("(){}|*+?^$'", pattern[i:i+size])
}

// correctedRun is what correcting a refused statement came to.
type correctedRun struct {
	sql   string
	notes []string
	raw   RawResult
	// err is nil when sql ran. With notes, it is what still failed after them.
	err error
}

// checkStatement plans a SELECT without running it, reporting any error at its
// position in the statement itself.
func (s *Service) checkStatement(ctx context.Context, sql string) (RawResult, error) {
	const prefix = "EXPLAIN "
	raw, err := s.runner.Query(ctx, prefix+sql, 1)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || int(pgErr.Position) <= len(prefix) {
		return raw, err
	}
	shifted := *pgErr
	shifted.Position -= int32(len(prefix))
	return raw, &postgresError{err: &shifted, text: err.Error()}
}

// runCorrected corrects a refused statement step by step, running each step
// with run, until one is accepted or the next error has no certain answer.
func (s *Service) runCorrected(ctx context.Context, sql string, refused error, run func(string) (RawResult, error)) correctedRun {
	if words := sqlWords(sql); len(words) == 0 || (words[0] != "SELECT" && words[0] != "WITH") {
		return correctedRun{sql: sql, err: refused}
	}
	corrector := &sqlCorrector{service: s, columns: map[tableRef][]string{}}
	var best correctedRun
	for corrector.variant = 0; corrector.variant < 2; corrector.variant++ {
		attempt := correctedRun{sql: sql, err: refused}
		alternatives := false
		for range maxCorrectionSteps {
			var pgErr *pgconn.PgError
			if !errors.As(attempt.err, &pgErr) {
				break
			}
			edits := corrector.correct(ctx, attempt.sql, pgErr)
			if len(edits) == 0 {
				break
			}
			next := applySQLEdits(attempt.sql, edits)
			if ValidateReadOnlySQL(next) != nil {
				break
			}
			for _, edit := range edits {
				alternatives = alternatives || edit.alternatives
				if !slices.Contains(attempt.notes, edit.note) {
					attempt.notes = append(attempt.notes, edit.note)
				}
			}
			attempt.sql = next
			if attempt.raw, attempt.err = run(next); attempt.err == nil {
				return attempt
			}
		}
		if corrector.variant == 0 {
			best = attempt
		}
		if !alternatives || !isTypeMismatch(attempt.err) {
			break
		}
	}
	return best
}

func applySQLEdits(sql string, edits []sqlEdit) string {
	for _, edit := range slices.Backward(edits) {
		sql = sql[:edit.start] + edit.text + sql[edit.end:]
	}
	return sql
}

// isTypeMismatch reports an error that says the value had the wrong type for
// the expression around it, which is when the same fact's other type may fit.
func isTypeMismatch(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && slices.Contains([]string{"42804", "42846", "42883", "22007", "22008", "22P02"}, pgErr.Code)
}

// correctionErrorSuffix tells a caller that got no rows what the correction
// found: the statement to send instead, or what still failed after it. shown is
// the first error's message, which the suffix follows.
func (s *Service) correctionErrorSuffix(ctx context.Context, shown string, corrected correctedRun) string {
	if len(corrected.notes) == 0 {
		return ""
	}
	changes := strings.Join(corrected.notes, "; ")
	if corrected.err != nil {
		return fmt.Sprintf(" (also corrected and retried with %s; that still failed: %s)", changes, s.queryErrorMessageAfter(ctx, shown, corrected.err, corrected.sql))
	}
	if len(corrected.sql) > maxCorrectedSQLInError {
		return fmt.Sprintf(" (corrected with %s, the statement is valid; it was not run.)", changes)
	}
	return fmt.Sprintf(" (corrected with %s, this statement is valid; it was not run, send it if it asks what you meant: %s)", changes, corrected.sql)
}
