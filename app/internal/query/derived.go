package query

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgconn"
)

// Answering a missing column of a CTE or a subquery.
//
// `x.ts does not exist` with x a CTE is not a question about a table: what x
// has is what its select list returns, and a column of the table under it is
// out of reach until x returns it too. This reads those names from the
// statement. It is not an SQL parser, so whatever it cannot read for certain
// is reported as unread, never guessed.

const (
	// maxDerivedTokens and maxDerivedWork bound the reading of one statement
	// (in tokens, and in tokens visited), and maxDerivedDepth how many CTEs or
	// subqueries deep it looks. Past them the columns count as unread.
	maxDerivedTokens = 20_000
	maxDerivedWork   = 200_000
	maxDerivedDepth  = 16
	// maxDerivedReferences bounds the uses of a name that are compared when
	// the error does not say which one it is about.
	maxDerivedReferences = 8
	// maxDerivedPaths bounds the ways down from one CTE or subquery to the
	// tables it reads.
	maxDerivedPaths = 64
)

// outputColumn is one column a query returns. known is false when it has a
// name this does not work out; a known column with no name ("?column?") cannot
// be asked for. source is the column it is a plain copy of, and from the FROM
// item that column was asked of, "" when the statement does not say.
type outputColumn struct {
	name, source, from string
	known              bool
}

// queryShape is what a parenthesized query returns.
type queryShape struct {
	columns []outputColumn
	// readable is false when there may be columns beyond these.
	readable bool
	// merged is true when a USING or NATURAL join folded columns together, so
	// their names are certain and their positions are not.
	merged bool
	// stars are the FROM items returned whole, by * or alias.*.
	stars []string
}

// cteDefinition is `name (columns) AS (body)`; columnList and body are the
// indexes of the two "(", columnList -1 without one.
type cteDefinition struct {
	name             string
	columnList, body int
	// extended is a SEARCH or CYCLE clause, which adds columns.
	extended bool
}

// withClause is the WITH list opening a group. main is the index in the
// group's members where its query starts.
type withClause struct {
	definitions []cteDefinition
	recursive   bool
	main        int
}

// derivedLevel is one CTE or subquery on the way down to a table: its own name,
// the alias it is read by, and what it returns.
type derivedLevel struct {
	name, alias string
	columns     []outputColumn
	readable    bool
	stars       []string
}

// readPath is one way down from a CTE or subquery: the items it goes through,
// outermost first, and the table at the end, if there is one.
type readPath struct {
	items []fromItem
	table *fromItem
}

// derivedPath is a readPath with what each level returns. columns are the
// table's, as the innermost level sees them.
type derivedPath struct {
	levels     []derivedLevel
	table      tableRef
	tableAlias string
	columns    []outputColumn
}

// derivedRelation is the CTE or subquery a missing column was asked of. Every
// path starts at it.
type derivedRelation struct {
	// label is the name the statement uses for it, and name its own.
	label, name string
	subquery    bool
	columns     []outputColumn
	readable    bool
	paths       []derivedPath
}

type statementReader struct {
	tokens  []sqlToken
	groups  map[int][]int
	columns map[tableRef][]string
	withs   map[int]*withClause
	shapes  map[int]queryShape
	depth   int
	work    int
}

func newStatementReader(sql string) *statementReader {
	r := &statementReader{
		tokens: tokenizeSQL(sql), groups: map[int][]int{}, columns: map[tableRef][]string{},
		withs: map[int]*withClause{}, shapes: map[int]queryShape{}, work: maxDerivedWork,
	}
	for i, token := range r.tokens {
		r.groups[token.parent] = append(r.groups[token.parent], i)
	}
	return r
}

// members returns the tokens directly inside group, and none once the
// statement has cost as much reading as it may.
func (r *statementReader) members(group int) []int {
	members := r.groups[group]
	r.work -= len(members) + 1
	if r.work < 0 || members == nil {
		return []int{}
	}
	return members
}

// relationsForAlias returns the known relations bound to alias anywhere in the
// statement.
func (r *statementReader) relationsForAlias(alias string) []tableRef {
	if alias == "" {
		return nil
	}
	var refs []tableRef
	for _, members := range r.groups {
		for _, item := range fromItems(r.tokens, members) {
			if item.known && item.alias == alias && !slices.Contains(refs, item.ref) {
				refs = append(refs, item.ref)
			}
		}
	}
	return refs
}

// missingFrom works out the CTE or subquery that qualifier names where the
// statement asks it for column missing. nil means it is something else.
func (r *statementReader) missingFrom(ctx context.Context, service *Service, sql string, err error, qualifier, missing string) *derivedRelation {
	if qualifier == "" || strings.Contains(qualifier, ".") {
		return nil
	}
	if len(r.tokens) > maxDerivedTokens {
		return r.namedCTE(qualifier)
	}
	var found *fromItem
	certain := true
	for n, i := range r.references(sql, err, qualifier, missing) {
		item := r.binding(i)
		if n > 0 && (item == nil) != (found == nil) || (item != nil && found != nil && item.at != found.at) {
			certain = false
		}
		if found == nil {
			found = item
		}
	}
	if found == nil {
		if len(r.relationsForAlias(qualifier)) > 0 {
			return nil
		}
		return r.namedCTE(qualifier)
	}
	derived := &derivedRelation{label: found.alias, name: found.alias, subquery: found.open >= 0}
	if !derived.subquery {
		derived.name = found.name
	}
	if !certain {
		return derived
	}
	paths := r.pathsUnder(*found, nil, nil)
	r.readColumns(ctx, service, paths)
	levels := map[int]derivedLevel{}
	levelOf := func(item fromItem) derivedLevel {
		level, ok := levels[item.at]
		if !ok {
			level = r.levelOf(item)
			levels[item.at] = level
		}
		return level
	}
	top := levelOf(*found)
	derived.columns, derived.readable = top.columns, top.readable
	for _, path := range paths {
		out := derivedPath{}
		for _, item := range path.items {
			out.levels = append(out.levels, levelOf(item))
		}
		if path.table != nil {
			out.table, out.tableAlias = path.table.ref, path.table.alias
			out.columns, _, _ = r.itemColumns(*path.table)
		}
		derived.paths = append(derived.paths, out)
	}
	return derived
}

func (r *statementReader) levelOf(item fromItem) derivedLevel {
	level := derivedLevel{name: item.alias, alias: item.alias}
	body := item.open
	if cte := r.cteOf(item); cte != nil {
		level.name, body = cte.name, cte.body
	}
	columns, _, readable := r.itemColumns(item)
	level.columns = columns
	level.readable = readable && !slices.ContainsFunc(columns, func(c outputColumn) bool { return !c.known })
	level.stars = r.shapeOf(body).stars
	return level
}

// references returns the uses of qualifier.missing the error can be about: the
// one at the position Postgres reports, else each of them.
func (r *statementReader) references(sql string, err error, qualifier, missing string) []int {
	matches := func(i int) bool {
		chain, ok := nameChainAt(r.tokens, i)
		return ok && len(chain.parts) == 2 && (i == 0 || !r.tokens[i-1].is(".")) &&
			strings.EqualFold(chain.parts[0], qualifier) && strings.EqualFold(chain.parts[1], missing)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if at := tokenAtPosition(sql, r.tokens, int(pgErr.Position)); at >= 0 && matches(at) {
			return []int{at}
		}
	}
	var found []int
	for i := range r.tokens {
		if matches(i) {
			if found = append(found, i); len(found) == maxDerivedReferences {
				break
			}
		}
	}
	return found
}

// binding returns the FROM item the qualifier at token i names, when that is a
// CTE or a subquery.
func (r *statementReader) binding(i int) *fromItem {
	qualifier := r.tokens[i].text
	for child := i; ; {
		group := r.tokens[child].parent
		arm := armOf(r.tokens, r.members(group), child)
		if slices.ContainsFunc(arm, func(j int) bool { return r.tokens[j].is("select") }) {
			for _, item := range fromItems(r.tokens, arm) {
				if item.alias != qualifier {
					continue
				}
				if r.isQuery(item.open) || r.cteOf(item) != nil {
					return &item
				}
				return nil
			}
		}
		// A CTE's body cannot see the FROM list of the query around it.
		if group < 0 || (group > 0 && r.tokens[group-1].is("as", "materialized")) {
			return nil
		}
		child = group
	}
}

// isQuery reports whether the "(" at open holds a query, not a joined table.
func (r *statementReader) isQuery(open int) bool {
	for open >= 0 && open+1 < len(r.tokens) && r.tokens[open+1].is("(") {
		open++
	}
	return open >= 0 && open+1 < len(r.tokens) && r.tokens[open+1].is("select", "with", "values")
}

// namedCTE is the answer when only the name can be told: the statement defines
// a CTE called name somewhere.
func (r *statementReader) namedCTE(name string) *derivedRelation {
	for i := 1; i+1 < len(r.tokens); i++ {
		if !r.tokens[i].isName() || r.tokens[i].text != name || !r.tokens[i-1].is("with", "recursive", ",") {
			continue
		}
		next := i + 1
		if r.tokens[next].is("(") {
			for next++; next < len(r.tokens) && r.tokens[next].parent == i+1; next++ {
			}
			next++
		}
		if next+1 < len(r.tokens) && r.tokens[next].is("as") && r.tokens[next+1].is("(", "not", "materialized") {
			return &derivedRelation{label: name, name: name}
		}
	}
	return nil
}

// withAt reads the WITH list that opens group, or returns nil without one.
func (r *statementReader) withAt(group int) *withClause {
	if with, ok := r.withs[group]; ok {
		return with
	}
	with := r.readWith(r.members(group))
	r.withs[group] = with
	return with
}

func (r *statementReader) readWith(members []int) *withClause {
	k := 0
	if len(members) > 0 && r.tokens[members[0]].is("explain") {
		for k < len(members) && !r.tokens[members[k]].is("with", "select") {
			k++
		}
	}
	at := func(k int, words ...string) bool { return k < len(members) && r.tokens[members[k]].is(words...) }
	if !at(k, "with") {
		return nil
	}
	k++
	with := &withClause{main: len(members)}
	if at(k, "recursive") {
		with.recursive = true
		k++
	}
	for k < len(members) && r.tokens[members[k]].isName() {
		definition := cteDefinition{name: r.tokens[members[k]].text, columnList: -1}
		k++
		if at(k, "(") && at(k+1, ")") {
			definition.columnList = members[k]
			k += 2
		}
		if !at(k, "as") {
			return with
		}
		for k++; at(k, "not", "materialized"); k++ {
		}
		if !at(k, "(") || !at(k+1, ")") {
			return with
		}
		definition.body = members[k]
		k += 2
		if at(k, "search", "cycle") {
			definition.extended = true
			for k < len(members) && !at(k, "select", "values", "(") {
				// A comma may belong to the clause's own column list, and only
				// a CTE's name is followed by AS or by a column list.
				if at(k, ",") && (at(k+2, "as") || (at(k+2, "(") && at(k+4, "as"))) {
					break
				}
				k++
			}
		}
		with.definitions = append(with.definitions, definition)
		if !at(k, ",") {
			with.main = k
			return with
		}
		k++
	}
	return with
}

// cteOf finds the CTE a FROM item names, by Postgres' rules: the innermost
// WITH that defines the name, where a CTE sees only the ones before it unless
// the list is RECURSIVE. nil when the name is not a CTE's.
func (r *statementReader) cteOf(item fromItem) *cteDefinition {
	if item.name == "" {
		return nil
	}
	for child := item.at; ; {
		group := r.tokens[child].parent
		if with := r.withAt(group); with != nil {
			r.work -= len(with.definitions)
			visible := with.definitions
			if !with.recursive {
				if self := slices.IndexFunc(visible, func(d cteDefinition) bool { return d.body == child }); self >= 0 {
					visible = visible[:self]
				}
			}
			if n := slices.IndexFunc(visible, func(d cteDefinition) bool { return d.name == item.name }); n >= 0 {
				return &visible[n]
			}
		}
		if group < 0 || r.work < 0 {
			return nil
		}
		child = group
	}
}

// shapeOf reads the query in the "(" at open.
func (r *statementReader) shapeOf(open int) queryShape {
	if shape, ok := r.shapes[open]; ok {
		return shape
	}
	if r.depth >= maxDerivedDepth || r.work < 0 {
		return queryShape{}
	}
	// A recursive CTE reading itself finds this and stops.
	r.shapes[open] = queryShape{}
	r.depth++
	shape := r.readShape(open)
	r.depth--
	r.shapes[open] = shape
	return shape
}

// readShape takes the columns from the first arm of a UNION, which names them.
func (r *statementReader) readShape(open int) queryShape {
	arms := r.arms(open)
	if len(arms) == 0 || len(arms[0]) == 0 {
		return queryShape{}
	}
	arm := arms[0]
	switch start := r.tokens[arm[0]]; {
	case start.is("("):
		return r.shapeOf(arm[0])
	case start.is("values") && len(arm) > 1 && r.tokens[arm[1]].is("("):
		shape := queryShape{readable: true}
		brackets := 0
		for n, j := range r.members(arm[1]) {
			switch {
			case r.tokens[j].is("["):
				brackets++
			case r.tokens[j].is("]"):
				brackets--
			}
			if n == 0 || (brackets == 0 && r.tokens[j].is(",")) {
				shape.columns = append(shape.columns, outputColumn{name: fmt.Sprintf("column%d", len(shape.columns)+1), known: true})
			}
		}
		return shape
	case start.is("select"):
		columns, stars, readable := r.selectList(arm, fromItems(r.tokens, arm))
		return queryShape{columns: columns, readable: readable, stars: stars,
			merged: slices.ContainsFunc(arm, func(j int) bool { return r.tokens[j].is("using", "natural") })}
	}
	return queryShape{}
}

// arms splits the query in the "(" at open, past its WITH list, at each UNION,
// INTERSECT and EXCEPT.
func (r *statementReader) arms(open int) [][]int {
	members := r.members(open)
	if with := r.withAt(open); with != nil {
		members = members[min(with.main, len(members)):]
	}
	arms := [][]int{{}}
	for k, j := range members {
		switch {
		case r.tokens[j].is("union", "intersect", "except"):
			arms = append(arms, []int{})
		case k > 0 && r.tokens[j].is("all", "distinct") && r.tokens[members[k-1]].is("union", "intersect", "except"):
		default:
			arms[len(arms)-1] = append(arms[len(arms)-1], j)
		}
	}
	return arms
}

var selectListEnd = []string{"where", "group", "having", "order", "limit", "offset", "fetch", "window", "for"}

// selectList reads the columns of one SELECT, and the FROM items it returns
// whole. ok is false when there may be columns it could not read.
func (r *statementReader) selectList(arm []int, reads []fromItem) (columns []outputColumn, stars []string, ok bool) {
	var item []int
	ok = true
	whole := func(read fromItem) {
		stars = append(stars, read.alias)
		found, _, readable := r.itemColumns(read)
		ok = ok && readable
		for _, column := range found {
			columns = append(columns, outputColumn{name: column.name, source: column.name, from: read.alias, known: column.known})
		}
	}
	flush := func() {
		selected := item
		item = nil
		switch {
		case len(selected) == 0:
			ok = false
		case !r.tokens[selected[len(selected)-1]].is("*"):
			columns = append(columns, r.selectedColumn(selected))
		case len(selected) > 1:
			// t.* or schema.t.*
			chain, named := nameChainAt(r.tokens, selected[0])
			if !named || chain.last != selected[len(selected)-1]-2 || !r.tokens[chain.last+1].is(".") {
				ok = false
				return
			}
			alias := chain.parts[len(chain.parts)-1]
			n := slices.IndexFunc(reads, func(read fromItem) bool { return read.alias == alias })
			if n < 0 {
				ok = false
				return
			}
			whole(reads[n])
		default:
			ok = ok && len(reads) > 0
			for _, read := range reads {
				whole(read)
			}
		}
	}
	k := 1
	if k < len(arm) && r.tokens[arm[k]].is("all", "distinct") {
		if k++; k+2 < len(arm) && r.tokens[arm[k]].is("on") {
			k += 3
		}
	}
	brackets, cases := 0, 0
	for ; k < len(arm); k++ {
		token, previous := r.tokens[arm[k]], r.tokens[arm[k-1]]
		switch {
		case previous.is("as", "."):
			// A name here is a name, whatever word it is.
		case token.is("["):
			brackets++
		case token.is("]"):
			brackets--
		case token.is("case"):
			cases++
		case token.is("end") && cases > 0:
			cases--
		case brackets > 0 || cases > 0:
		case token.is(","):
			flush()
			continue
		case (token.is("from") && !previous.is("distinct")) || (token.is(selectListEnd...) && !previous.is("within")):
			flush()
			return columns, stars, ok
		}
		item = append(item, arm[k])
	}
	flush()
	return columns, stars, ok
}

// notAliasAfter are the words, beyond notBeforeAlias, that end no expression.
var notAliasAfter = append([]string{"over", "at", "time", "zone", "with", "without", "within", "double", "character", "bit", "national", "symmetric", "escape", "operator", "end"}, notBeforeAlias...)

// notAColumn are the words that open an expression and are no column's name.
var notAColumn = []string{"null", "true", "false", "default", "not", "case", "array", "row", "interval", "distinct"}

// notNamedAfterCall are the calls whose column is not named for the function.
var notNamedAfterCall = []string{"cast", "trim", "treat", "any", "some", "all", "in", "values", "not", "interval", "collation", "case"}

// selectedColumn names one entry of a select list the way Postgres does, where
// that is certain.
func (r *statementReader) selectedColumn(item []int) outputColumn {
	tokens := r.tokens
	last := len(item) - 1
	named := func(name string, chain nameChain) outputColumn {
		out := outputColumn{name: name, source: chain.parts[len(chain.parts)-1], known: true}
		if len(chain.parts) > 1 {
			out.from = chain.parts[len(chain.parts)-2]
		}
		return out
	}
	aliased := func(name string, expression []int) outputColumn {
		chain, ok := nameChainAt(tokens, expression[0])
		if !ok || chain.last != expression[len(expression)-1] || tokens[chain.first].is(notAColumn...) {
			return outputColumn{name: name, known: true}
		}
		return named(name, chain)
	}
	if last >= 2 && tokens[item[last-1]].is("as") && tokens[item[last]].isName() {
		return aliased(tokens[item[last]].text, item[:last-1])
	}
	if slices.ContainsFunc(item, func(j int) bool { return tokens[j].is("operator", "interval") }) {
		return outputColumn{}
	}
	if last >= 1 && tokens[item[last]].isName() && !tokens[item[last]].is("end", "isnull", "notnull") {
		previous := item[last-1]
		// The end of a CASE does end an expression.
		if tokens[previous].is("end") || (endsExpression(tokens, previous) && !tokens[previous].is(notAliasAfter...)) {
			return aliased(tokens[item[last]].text, item[:last])
		}
	}
	if chain, ok := nameChainAt(tokens, item[0]); ok && !tokens[item[0]].is(notAColumn...) {
		name := chain.parts[len(chain.parts)-1]
		rest := item[chain.last-chain.first+1:]
		switch {
		case r.onlyCasts(rest):
			return named(name, chain)
		case len(rest) >= 2 && tokens[rest[0]].is("(") && !tokens[chain.last].is(notNamedAfterCall...) && r.onlyCallClauses(rest[2:]):
			return outputColumn{name: name, known: true}
		}
	}
	if last == 0 && (tokens[item[0]].kind == tokenString || tokens[item[0]].kind == tokenNumber) {
		return outputColumn{known: true}
	}
	// An operator outside brackets and CASE makes the whole of it "?column?".
	brackets, cases := 0, 0
	for _, j := range item {
		token := tokens[j]
		switch {
		case token.is("["):
			brackets++
		case token.is("]"):
			brackets--
		case token.is("case"):
			cases++
		case token.is("end"):
			cases--
		case brackets == 0 && cases == 0 && token.kind == tokenSymbol && token.text != "::" && strings.IndexByte(sqlOperatorBytes, token.text[0]) >= 0:
			return outputColumn{known: true}
		}
	}
	return outputColumn{}
}

// onlyCasts reports whether rest is nothing but `::type` casts.
func (r *statementReader) onlyCasts(rest []int) bool {
	if len(rest) > 0 && !r.tokens[rest[0]].is("::") {
		return false
	}
	return !slices.ContainsFunc(rest, func(j int) bool {
		token := r.tokens[j]
		if token.kind == tokenSymbol {
			return !token.is("::", "(", ")", "[", "]", ".")
		}
		return token.kind == tokenString || token.is("at", "collate", "is", "in", "like", "ilike", "between", "and", "or", "not", "similar", "isnull", "notnull", "overlaps")
	})
}

// onlyCallClauses reports whether rest is what may follow a call's arguments
// without renaming it: FILTER, WITHIN GROUP, OVER, then casts.
func (r *statementReader) onlyCallClauses(rest []int) bool {
	at := func(k int, words ...string) bool { return k < len(rest) && r.tokens[rest[k]].is(words...) }
	for len(rest) > 0 {
		switch {
		case at(0, "filter", "over") && at(1, "("):
			rest = rest[min(3, len(rest)):]
		case at(0, "within") && at(1, "group") && at(2, "("):
			rest = rest[min(4, len(rest)):]
		case at(0, "over") && len(rest) > 1 && r.tokens[rest[1]].isName():
			rest = rest[2:]
		default:
			return r.onlyCasts(rest)
		}
	}
	return true
}

// itemColumns returns the columns of one FROM item. When ok is false they are
// the ones that are certain, and there may be more.
func (r *statementReader) itemColumns(item fromItem) (columns []outputColumn, merged, ok bool) {
	switch cte := r.cteOf(item); {
	case item.known:
		names := r.columns[item.ref]
		for _, name := range names {
			columns = append(columns, outputColumn{name: name, source: name, known: true})
		}
		ok = len(names) > 0
	case cte != nil:
		shape := r.shapeOf(cte.body)
		columns, merged, ok = shape.columns, shape.merged, shape.readable && !cte.extended
		columns, ok = r.renamed(columns, merged, ok, cte.columnList)
	case item.open >= 0:
		shape := r.shapeOf(item.open)
		columns, merged, ok = shape.columns, shape.merged, shape.readable
	}
	columns, ok = r.renamed(columns, merged, ok, item.columnList)
	return columns, merged, ok
}

// renamed applies a column list, `x(a, b)`, whose "(" is at open: it names the
// first columns and leaves the rest. It goes by position, so columns that are
// not all read cannot be renamed.
func (r *statementReader) renamed(columns []outputColumn, merged, readable bool, open int) ([]outputColumn, bool) {
	if open < 0 {
		return columns, readable
	}
	if !readable {
		return nil, false
	}
	out := slices.Clone(columns)
	n := 0
	for _, j := range r.members(open) {
		if !r.tokens[j].isName() {
			continue
		}
		if merged || n >= len(out) {
			return nil, false
		}
		out[n].name, out[n].known = r.tokens[j].text, true
		n++
	}
	return out, n > 0
}

// pathsUnder lists the ways down from item to the tables it reads, itself or
// through other CTEs and subqueries. One that ends without a table counts too.
func (r *statementReader) pathsUnder(item fromItem, through []fromItem, open []int) []readPath {
	if item.known {
		return []readPath{{items: through, table: &item}}
	}
	body := item.open
	if cte := r.cteOf(item); cte != nil {
		body = cte.body
	}
	if body < 0 || slices.Contains(open, body) || len(open) > maxDerivedDepth {
		return nil
	}
	open = append(slices.Clone(open), body)
	// A parenthesized arm of a UNION is part of the query around it.
	if item.alias != "" {
		through = append(slices.Clone(through), item)
	}
	var out []readPath
	for _, read := range r.readsOf(body) {
		out = append(out, r.pathsUnder(read, through, open)...)
		if len(out) >= maxDerivedPaths {
			return out[:maxDerivedPaths]
		}
	}
	if len(out) == 0 && len(through) > 0 {
		out = append(out, readPath{items: through})
	}
	return out
}

// readsOf lists the FROM items of the query in the "(" at open, in every arm.
func (r *statementReader) readsOf(open int) []fromItem {
	var reads []fromItem
	for _, arm := range r.arms(open) {
		if len(arm) > 0 && r.tokens[arm[0]].is("(") {
			reads = append(reads, fromItem{at: arm[0], open: arm[0], columnList: -1})
			continue
		}
		reads = append(reads, fromItems(r.tokens, arm)...)
	}
	return reads
}

// readColumns fetches the columns of the tables under a CTE, all at once: an
// error that needed no lookup before must not wait for several in a row.
func (r *statementReader) readColumns(ctx context.Context, service *Service, paths []readPath) {
	var lookups []tableRef
	for _, path := range paths {
		if path.table == nil {
			continue
		}
		ref := path.table.ref
		if ref.Schema == "timeline" && searchFunctionSignatures[ref.Name] != "" {
			r.columns[ref] = strings.Split(searchHitColumns, ", ")
		} else if len(lookups) < maxHintRelations && !slices.Contains(lookups, ref) {
			lookups = append(lookups, ref)
		}
	}
	found := make([][]string, len(lookups))
	var wait sync.WaitGroup
	for i, ref := range lookups {
		wait.Add(1)
		go func() {
			defer wait.Done()
			found[i] = service.relationColumnNames(ctx, ref)
		}()
	}
	wait.Wait()
	for i, ref := range lookups {
		r.columns[ref] = found[i]
	}
}

// hint is the text that follows the error. columnsOf holds the columns of the
// tables under the relation.
func (d *derivedRelation) hint(shown, missing string, columnsOf map[tableRef][]string) string {
	what := d.label + " is a CTE of this statement, not a table"
	switch {
	case d.subquery:
		what = d.label + " is a subquery, not a table"
	case d.label != d.name:
		what = d.label + " is the CTE " + d.name + ", not a table"
	}
	returned := []string{}
	for _, column := range d.columns {
		if column.name != "" && !slices.Contains(returned, column.name) {
			returned = append(returned, column.name)
		}
	}
	switch {
	case !d.readable:
		what += "; the columns it returns cannot be told from the statement, so check its select list"
	case len(returned) == 0:
		what += "; no column it returns has a name, so give the one you need an alias inside it"
	case len(returned) > maxHintColumns:
		what += "; it returns only " + strings.Join(returned[:maxHintColumns], ", ") + ", ..."
	default:
		what += "; it returns only " + strings.Join(returned, ", ")
	}
	out := ""
	if !strings.Contains(shown, what) {
		out = " (hint: " + what + ".)"
	}

	suggestions, add := d.suggestions(missing, returned, columnsOf)
	if len(suggestions) > 0 {
		out += " (did you mean " + strings.Join(suggestions, " / ") + "?" + add + ")"
		return out
	}
	lists := []string{}
	listed := []tableRef{}
	for _, path := range d.paths {
		columns := columnsOf[path.table]
		heading := "columns on " + path.table.DisplayName() + ", which " + d.name + " reads: "
		if len(columns) == 0 || len(lists) == maxHintRelations || slices.Contains(listed, path.table) || strings.Contains(shown, heading) ||
			!slices.ContainsFunc(columns, func(column string) bool { return !slices.Contains(returned, column) }) {
			continue
		}
		listed = append(listed, path.table)
		if len(columns) > maxHintColumns {
			columns = append(slices.Clone(columns[:maxHintColumns]), "...")
		}
		lists = append(lists, heading+strings.Join(columns, ", "))
	}
	if len(lists) > 0 {
		out += " (" + strings.Join(lists, "; ") + ")"
	}
	return out
}

// columnTrace is where a column gets to on its way up a path.
type columnTrace struct {
	// names are the names the relation returns it by; none when it does not.
	names []string
	// holder is what has it, as a name to suggest.
	holder string
	// absent are the levels it has to be added in, and unread the ones that
	// may or may not return it, both innermost first.
	absent, unread []string
}

// trace follows a column up the path. It starts out as column of the table, or
// of the level at index from when that is not the table's (len(levels)).
func (p derivedPath) trace(from int, column string) columnTrace {
	var out columnTrace
	names, alias, renamed := []string{}, "", false
	if from == len(p.levels) {
		out.holder, alias = p.table.DisplayName()+"."+column, p.tableAlias
		for _, c := range p.columns {
			if c.source == column {
				names = append(names, c.name)
			}
		}
	} else {
		out.holder, alias, names = p.levels[from].name+"."+column, p.levels[from].alias, []string{column}
	}
	for n := from - 1; n >= 0; n-- {
		level := p.levels[n]
		copied, named := []string{}, []string{}
		for _, c := range level.columns {
			switch {
			case c.name == "":
			case slices.Contains(names, c.source) && (c.from == "" || c.from == alias):
				copied = append(copied, c.name)
			case slices.Contains(names, c.name):
				// Computed, max(sent) AS sent, or another column of that
				// name: either way a second one could not be asked for.
				named = append(named, c.name)
			}
		}
		computed := len(copied) == 0
		if computed {
			copied = named
		}
		whole := slices.Contains(level.stars, alias)
		alias = level.alias
		switch {
		case len(copied) > 0:
			// The table's name for it stays the clearest while it is the same.
			if renamed = renamed || computed || !slices.Contains(copied, column); renamed {
				out.holder = level.name + "." + copied[0]
			}
			names, out.absent, out.unread = copied, nil, nil
			if n == 0 {
				out.names = copied
			}
		case whole && len(out.absent)+len(out.unread) > 0:
			// It returns whatever the level below comes to return.
		case level.readable:
			out.absent = append(out.absent, level.name)
		default:
			out.unread = append(out.unread, level.name)
		}
	}
	return out
}

// steps is what a caller has to do about a column that is not returned yet.
func (t columnTrace) steps(label string) string {
	out := ""
	if len(t.absent) > 0 {
		out = " That column has to be added inside " + strings.Join(t.absent, ", then inside ") + ", before " + label + " can return it."
	}
	if len(t.unread) > 0 {
		out += " Check whether " + strings.Join(t.unread, " and ") + " already returns it, maybe under another name: that cannot be told from the statement."
	}
	return out
}

// suggestions names what missing most likely meant, best first: the same column
// of a table, or of a CTE, under the relation, then one holding the same fact,
// then one that shares its words. Whichever it is, the name the relation
// already returns it by is the answer when there is one; else steps says what
// has to change.
func (d *derivedRelation) suggestions(missing string, returned []string, columnsOf map[tableRef][]string) (names []string, steps string) {
	give := func(name string) {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	// answer takes the columns already returned, or without any the ones that
	// need the fewest changes.
	answer := func(traces []columnTrace) bool {
		fewest := -1
		for _, trace := range traces {
			for _, name := range trace.names {
				give(d.label + "." + name)
			}
			if changes := len(trace.absent) + len(trace.unread); fewest < 0 || changes < fewest {
				fewest = changes
			}
		}
		if len(names) > 0 {
			return true
		}
		for _, trace := range traces {
			if len(trace.absent)+len(trace.unread) != fewest {
				continue
			}
			give(trace.holder)
			if step := trace.steps(d.label); !strings.Contains(steps, step) {
				steps += step
			}
		}
		return len(names) > 0
	}
	fromTables := func(columnsFor func(tableRef, []string) []string) []columnTrace {
		var traces []columnTrace
		for _, path := range d.paths {
			for _, column := range columnsFor(path.table, columnsOf[path.table]) {
				traces = append(traces, path.trace(len(path.levels), column))
			}
		}
		return traces
	}

	for _, column := range d.columns {
		if column.name != "" && column.source == missing {
			give(d.label + "." + column.name)
		}
	}
	if len(names) > 0 {
		return names, ""
	}
	if answer(fromTables(func(_ tableRef, columns []string) []string {
		if slices.Contains(columns, missing) {
			return []string{missing}
		}
		return nil
	})) {
		return names, steps
	}
	var computed []columnTrace
	for _, path := range d.paths {
		for n := 1; n < len(path.levels); n++ {
			if slices.ContainsFunc(path.levels[n].columns, func(c outputColumn) bool { return c.name == missing }) {
				computed = append(computed, path.trace(n, missing))
				break
			}
		}
	}
	if answer(computed) {
		return names, steps
	}
	synonyms := fromTables(func(ref tableRef, columns []string) []string { return columnSynonyms(ref, missing, columns) })
	if !d.readable {
		synonyms = slices.DeleteFunc(synonyms, func(trace columnTrace) bool { return len(trace.names) == 0 })
	}
	if answer(synonyms) || !d.readable {
		return names, steps
	}
	for _, path := range d.paths {
		if listed, ok := listedSynonyms(path.table, missing); ok && len(listed) == 0 {
			return nil, ""
		}
	}
	for _, column := range similarColumns(missing, returned) {
		give(d.label + "." + column)
	}
	if len(names) == 0 {
		answer(fromTables(func(_ tableRef, columns []string) []string { return similarColumns(missing, columns) }))
	}
	return names, steps
}
