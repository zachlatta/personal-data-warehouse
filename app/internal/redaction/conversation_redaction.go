package redaction

// Two kinds masked in AI conversations only, mirrored in
// src/personal_data_warehouse/credential_redaction.py and pinned by
// tests/fixtures/credential_redaction_cases.json: the secret part of a
// 1Password share link, whose host and path stay in front of the marker, and
// US personal tax IDs (SSN, ITIN), whose fixed marker carries no hash because
// nine digits can be guessed back from one.

import (
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	shareLinkKind = "onepassword_share_link"
	taxIDKind     = "us_tax_id"
	taxIDMarker   = "[REDACTED:" + taxIDKind + "]"

	// Everything after '#' is the secret: it is never sent to the server, so
	// whoever holds it can read the item. The host names the link, so no label
	// is needed. The separators may be JSON-escaped inside non-JSON text or
	// URL-encoded (once or twice); a chat client's Markdown can put a backslash
	// before '_' or '-' inside the secret.
	shareLinkPrefix = `(?i:(?:https?(?::|%(?:25)?3a)(?:\\*/|%(?:25)?2f){2})?share\.1password\.com)` +
		`(?:\\*/|%(?:25)?2[fF])[A-Za-z0-9_.~/\\%?&=-]{0,64}?(?:#|%(?:25)?23|\\+u0023|&#35;)`
	shareLinkMin = 8

	// How far a label reaches, either way (see taxIDNear): on a form it can
	// stand most of a page column away. Nine digits in a row need it closer, and
	// a JSON field holding only the number closer still (a number: its own key).
	taxIDReach             = 400
	taxIDRunReach          = 200
	taxIDFieldReach        = 100
	taxIDNumericFieldReach = 20

	// Separators between groups: a short gap, and the longest one in text taken
	// from a form, where the groups can stand far apart. A field may hold two of
	// the longest, each character a six-character escape, and the digits.
	taxIDGapMax   = 3
	taxIDFarMax   = 200
	taxIDFieldMax = 12*taxIDFarMax + 11

	taxIDLabelSpace = `(?:[ \t\r\n_+\x{00a0}-]|%(?:25)*20|\\+[nrt]){0,4}`
	// Stands for a byte another rule masks, or an escape beside a number.
	taxIDBlank = 0x03
	// An escaped separator becomes one gap: this byte ('\n' for a line break),
	// then taxIDGapRest up to its length.
	taxIDGapByte = 0x01
	taxIDGapRest = 0x02

	// What a number can be named directly in front, and is then no tax ID.
	taxIDNames = `account|acct|case|confirmation|fax|invoice|isbn(?:[ -]?1[03])?|licen[sc]e|order|phone|policy|ref|reference|routing|rtn|serial|ticket|tracking`
	// These also stand before a person's own number ("please check",
	// "customer"), so for a dashed one they need a number word. "tel" is left
	// out there: a chat app links any dashed number as "tel:".
	taxIDWeakNames = `aba|check|cheque|customer|cusip|duns|ein|employer|member|zip`
)

// taxIDNamed matches a name directly in front of a number: nine digits in a row
// are then that even near a tax label, a dashed 3-2-4 only without one. The name
// starts a word or a camel-case part ("Klein" does not end in "EIN").
func taxIDNamed(names, numberWord string) string {
	camel := []string{}
	for name := range strings.SplitSeq(names, "|") {
		if !strings.ContainsAny(name, "([") {
			camel = append(camel, strings.ToUpper(name[:1])+name[1:], strings.ToUpper(name))
		}
	}
	return `(?:(?:^|[^A-Za-z]|\\[nrt])(?i:` + names + `)|[a-z](?:` + strings.Join(camel, "|") + `))(?i:(?:[ \t_-]{0,3}identification)?` +
		`(?:[ \t_-]{0,3}(?:id|numbers?|num|nbr|no|#))` + numberWord + `(?:[ \t]{1,3}(?:is|was))?)[^A-Za-z0-9\x03]{0,8}$`
}

var (
	shareLink = regexp.MustCompile(`(` + shareLinkPrefix + `)((?:[A-Za-z0-9_+/=~#-]|\\+[_~-]|%(?:25)?(?:2[3bBdDfF]|3[dD]|5[fF]|7[eE])|` +
		`\\+u00(?:2[3bBdDfF]|3[0-9dD]|5[fF]|7[eE]))+)`)
	shareLinkStub = regexp.MustCompile(`^` + shareLinkPrefix + `$`)

	// Numbers everyone uses as an example: counting up, counting down, the range
	// reserved for advertisements, and two printed on historic sample cards.
	taxIDExamples = []string{"123" + "45" + "6789", "987" + "65" + "432", "078" + "05" + "1120", "219" + "09" + "9999"}
	// The first group names a personal number. The others also head company
	// numbers or prose, so nine digits in a row, the shape every other ID has,
	// and groups far apart, the shape of a table's columns, do not accept them.
	taxIDLabel = regexp.MustCompile(`(?i)(ssns?|itins?|social` + taxIDLabelSpace + `security` + taxIDLabelSpace + `(?:numbers?|num|nbr|no|#)|tax` +
		taxIDLabelSpace + `payer(?:['\x{2019}]?s)?` + taxIDLabelSpace + `(?:identification|ident|id)|(?-i:TINs?))|` +
		`social` + taxIDLabelSpace + `security|tax` + taxIDLabelSpace + `(?:identification|id)|w-?9`)
	taxIDLabelQuick = []string{"ssn", "itin", "security", "tax", "tin", "w9", "w-9"}
	// Not counted in a label's distance: anything masking can change or a layout pads.
	taxIDUncounted = regexp.MustCompile(`\[REDACTED:[a-z0-9_]+(?::[0-9a-f]{6})?\]|\[card \*{4}[0-9]{4}\]|\[redacted\]|%(?:25)*2[0dD]|` +
		`["\\0-9 \t\x{00a0}\x{2010}-\x{2015}\x{2212}+-]+`)
	taxIDOtherDashed = regexp.MustCompile(taxIDNamed(taxIDNames, "?") + "|" + taxIDNamed(taxIDWeakNames, ""))
	// After a state nine digits are a ZIP+4 (Idaho is left out: "ID" also ends labels).
	taxIDOther = regexp.MustCompile(taxIDNamed(taxIDNames+"|"+taxIDWeakNames+"|tel", "?") +
		`|(?:^|[^A-Za-z])(?:A[KLRZ]|C[AOT]|D[CE]|FL|GA|HI|I[ALN]|K[SY]|LA|M[ADEINOST]|N[CDEHJMVY]|O[HKR]|P[AR]|RI|` +
		`S[CD]|T[NX]|UT|V[AT]|W[AIVY])[ ,.]{1,4}$`)
	taxIDDashedOnly = regexp.MustCompile(`^[0-9]{3}-[0-9]{2}-[0-9]{4}$`)
	taxIDEncodedEnd = regexp.MustCompile(`(?:%[0-9a-fA-F]{2}|\\u[0-9a-fA-F]{4})$`)
)

func shareLinkEdits(s string) []credentialCandidate {
	candidates := []credentialCandidate{}
	if !strings.Contains(strings.ToLower(s), "1password") {
		return candidates
	}
	for _, m := range shareLink.FindAllStringSubmatchIndex(s, -1) {
		secret := s[m[4]:m[5]]
		lower, upper, digit := 0, 0, 0
		for _, c := range []byte(secret) {
			switch {
			case c >= 'a' && c <= 'z':
				lower = 1
			case c >= 'A' && c <= 'Z':
				upper = 1
			case c >= '0' && c <= '9':
				digit = 1
			}
		}
		// Fewer characters than this are a cut copy's harmless start; words
		// ("your-secret-here") are placeholders. A real secret mixes cases.
		if len(secret) >= shareLinkMin && lower+upper+digit > 1 && !credentialPlaceholderValue(secret) {
			candidates = append(candidates, credentialCandidate{m[4], m[5], shareLinkKind})
		}
	}
	return candidates
}

// credentialMaskedStub: s[start:end] is a kept public prefix, an approval stub
// or a share link up to its '#'.
func credentialMaskedStub(s string, start, end int) bool {
	return credentialMaskedApprovalStub(s, start, end) || strings.HasPrefix(s[end:], "[REDACTED:"+shareLinkKind+":") ||
		shareLinkStub.MatchString(s[start:end])
}

// taxIDDigits: a number the agencies issue, an SSN or an ITIN (9xx, limited groups).
func taxIDDigits(digits string) bool {
	area, _ := strconv.Atoi(digits[:3])
	group, _ := strconv.Atoi(digits[3:5])
	if area == 0 || area == 666 || group == 0 || digits[5:] == "0000" || strings.Count(digits, digits[:1]) == len(digits) {
		return false
	}
	for _, example := range taxIDExamples {
		if strings.HasPrefix(digits, example) {
			return false
		}
	}
	return area < 900 || group >= 50 && group <= 65 || group >= 70 && group <= 88 || group >= 90 && group <= 92 || group >= 94 && group <= 99
}

type taxIDShape int

const (
	taxIDRun    taxIDShape = iota // nine digits in a row
	taxIDDashed                   // 3-2-4 with single dashes
	taxIDSpaced                   // any other separators, or digit by digit
	taxIDFar                      // 3-2-4 with a longer gap or a line break
)

// anyLabel: the shape accepts a label that also heads company numbers.
func (shape taxIDShape) anyLabel() bool { return shape == taxIDDashed || shape == taxIDSpaced }

type taxIDNumber struct {
	start, end int
	shape      taxIDShape
}

func hexByte(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

func hexAt(s string, start, n int) bool {
	if start+n > len(s) {
		return false
	}
	for _, c := range []byte(s[start : start+n]) {
		if !hexByte(c) {
			return false
		}
	}
	return true
}

// taxIDPercentHex returns where the hex pair of the URL escape at s[start] (a
// '%', encoded again or not) starts, or -1 when none follows.
func taxIDPercentHex(s string, start int) int {
	end := start + 1
	for strings.HasPrefix(s[end:], "25") {
		end += 2
	}
	if hexAt(s, end, 2) {
		return end
	}
	if end > start+1 { // '%25' alone is an encoded '%'
		return end - 2
	}
	return -1
}

// taxIDPercentUnit reads the URL escape at s[start]: its end (start when there is
// none) and the byte that stands for it.
func taxIDPercentUnit(s string, start int) (int, byte) {
	pair := taxIDPercentHex(s, start)
	if pair < 0 {
		return start, 0
	}
	end := pair + 2
	switch strings.ToLower(s[pair:end]) {
	case "20", "2d", "09":
		return end, taxIDGapByte
	case "0a", "0d":
		return end, '\n'
	case "c2": // the first byte of a no-break space, %C2%A0
		if end < len(s) && s[end] == '%' {
			if next := taxIDPercentHex(s, end); next >= 0 && strings.EqualFold(s[next:next+2], "a0") {
				return next + 2, taxIDGapByte
			}
		}
	}
	return end, taxIDBlank
}

// taxIDUnicodeUnit is the byte that stands for a \uXXXX escape.
func taxIDUnicodeUnit(code string) byte {
	c, _ := strconv.ParseUint(code, 16, 16)
	switch {
	case c == '\n' || c == '\r':
		return '\n'
	case taxIDSeparator(rune(c)) && c != '+':
		return taxIDGapByte
	}
	return taxIDBlank
}

// taxIDSeparator: a character that may stand between two groups on one line.
func taxIDSeparator(c rune) bool {
	return c == ' ' || c == '\t' || c == '+' || c == '-' || c == 0xa0 || c >= 0x2010 && c <= 0x2015 || c == 0x2212
}

// taxIDBlankUnits overwrites escapes in place, so their own hex digits never
// join a number: a separator's escape becomes one gap, any other 0x03s.
func taxIDBlankUnits(s string) string {
	if !strings.ContainsAny(s, `%\`) {
		return s
	}
	out := []byte(s)
	for i := 0; i < len(s); {
		end, first := i, byte(0)
		switch s[i] {
		case '%':
			end, first = taxIDPercentUnit(s, i)
		case '\\':
			slashes := i
			for slashes < len(s) && s[slashes] == '\\' {
				slashes++
			}
			if slashes == len(s) || s[slashes] != 'u' || !hexAt(s, slashes+1, 4) {
				i = slashes
				continue
			}
			end = slashes + 5
			first = taxIDUnicodeUnit(s[slashes+1 : end])
		}
		if end == i {
			i++
			continue
		}
		rest := byte(taxIDGapRest)
		if first == taxIDBlank {
			rest = taxIDBlank
		}
		out[i] = first
		for j := i + 1; j < end; j++ {
			out[j] = rest
		}
		i = end
	}
	return string(out)
}

func digitRunEnd(s string, i int) int {
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	return i
}

func skipByte(s string, i int, c byte) int {
	for i < len(s) && s[i] == c {
		i++
	}
	return i
}

// taxIDGapEnd skips the separators from start: at most limit of them, and line
// breaks and the escapes \n, \r and \t only where far is allowed. It returns
// start when there are none, and whether the gap is a short one.
func taxIDGapEnd(s string, start, limit int) (end int, short bool) {
	short = true
	units := 0
	for end = start; units < limit && end < len(s); units++ {
		c, width := utf8.DecodeRuneInString(s[end:])
		next := end + width
		switch {
		case c == taxIDGapByte && next < len(s) && s[next] == taxIDGapRest:
			next = skipByte(s, next, taxIDGapRest)
		case taxIDSeparator(c):
		case limit > taxIDGapMax && (c == '\n' || c == '\r'):
			next, short = skipByte(s, next, taxIDGapRest), false
		case limit > taxIDGapMax && c == '\\':
			next = skipByte(s, next, '\\')
			if next == len(s) || s[next] != 'n' && s[next] != 'r' && s[next] != 't' {
				return end, short && units <= taxIDGapMax
			}
			next++
			short = false
		default:
			return end, short && units <= taxIDGapMax
		}
		end = next
	}
	return end, short && units <= taxIDGapMax
}

// taxIDCandidates finds every number that could be issued. A longer row of
// single digits is a table.
func taxIDCandidates(s string) []taxIDNumber {
	text := taxIDBlankUnits(s)
	found := []taxIDNumber{}
	add := func(start, end int, digits string, shape taxIDShape) {
		if taxIDDigits(digits) {
			found = append(found, taxIDNumber{start, end, shape})
		}
	}
	for i := 0; i < len(text); {
		end := digitRunEnd(text, i)
		switch end - i {
		case 0:
			i++
			continue
		case 9:
			add(i, end, text[i:end], taxIDRun)
		case 3:
			group, shortBefore := taxIDGapEnd(text, end, taxIDFarMax)
			groupEnd := digitRunEnd(text, group)
			if group == end || groupEnd-group != 2 {
				break
			}
			serial, shortAfter := taxIDGapEnd(text, groupEnd, taxIDFarMax)
			serialEnd := digitRunEnd(text, serial)
			if serial > groupEnd && serialEnd-serial == 4 {
				shape := taxIDSpaced
				switch {
				case text[end:group] == "-" && text[groupEnd:serial] == "-":
					shape = taxIDDashed
				case !shortBefore || !shortAfter:
					shape = taxIDFar
				}
				add(i, serialEnd, text[i:end]+text[group:groupEnd]+text[serial:serialEnd], shape)
				end = serialEnd
			}
		case 1:
			digits := []byte{text[i]}
			for {
				next, _ := taxIDGapEnd(text, end, taxIDGapMax)
				if next == end || digitRunEnd(text, next) != next+1 {
					break
				}
				digits = append(digits, text[next])
				end = next + 1
			}
			if len(digits) == 9 {
				add(i, end, string(digits), taxIDSpaced)
			}
		}
		i = end
	}
	return found
}

type taxIDLabelSpan struct {
	start, end int
	strong     bool
}

func asciiLetter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }

// taxIDLabels finds each label standing as a word.
func taxIDLabels(s string) []taxIDLabelSpan {
	labels := []taxIDLabelSpan{}
	lower := strings.ToLower(s)
	quick := false
	for _, label := range taxIDLabelQuick {
		if strings.Contains(lower, label) {
			quick = true
			break
		}
	}
	if !quick {
		return labels
	}
	for _, m := range taxIDLabel.FindAllStringSubmatchIndex(s, -1) {
		start, end := m[0], m[1]
		var after byte
		if end < len(s) {
			after = s[end]
			if asciiLetter(after) || s[end-1] == '9' && after >= '0' && after <= '9' {
				continue
			}
		}
		if start > 0 && asciiLetter(s[start-1]) {
			escaped := strings.IndexByte("nrtbf", s[start-1]) >= 0 && start >= 2 && s[start-2] == '\\' ||
				taxIDEncodedEnd.MatchString(s[max(0, start-6):start])
			camel := s[start-1] >= 'a' && s[start-1] <= 'z' && s[start] >= 'A' && s[start] <= 'Z' &&
				end < len(s) && strings.IndexByte("[]'\":=_ \t", after) >= 0
			name := strings.ToLower(s[start:end])
			if !escaped && !(camel && (name == "ssn" || name == "ssns")) {
				continue
			}
		} else if start > 0 && s[start-1] == '\\' {
			// The scans' prefilter reads text without backslashes: a word split
			// only by one (path\ITIN) is one word here too.
			if before := strings.TrimRight(s[max(0, start-9):start], `\`); before != "" && asciiLetter(before[len(before)-1]) {
				continue
			}
		}
		if after == '\\' {
			joined := strings.TrimLeft(s[end:min(len(s), end+9)], `\`)
			if joined != "" && asciiLetter(joined[0]) && strings.IndexByte("nrtbfu", joined[0]) < 0 {
				continue
			}
		}
		if strings.HasSuffix(s[:start], "[REDACTED:us_") {
			continue
		}
		labels = append(labels, taxIDLabelSpan{start, end, m[2] >= 0})
	}
	return labels
}

// taxIDEdges: the number stands alone, not as a slice of a longer ID, path or
// URL. attached is whether a label touches it in front (one character may join
// them) and behind; maskedNext is where the next masked number starts.
func taxIDEdges(s string, n taxIDNumber, labelled bool, attached taxIDTouch, maskedNext int) bool {
	if n.start > 0 && !attached.front {
		before := s[max(0, n.start-6):n.start]
		c := before[len(before)-1]
		if unit := taxIDEncodedEnd.FindString(before); unit != "" {
			// %2D and %2F are the dash and slash they encode.
			if code := strings.ToLower(unit[1:]); unit[0] == '%' && (!labelled || code == "2d" || code == "2f") {
				return false
			}
		} else {
			escape := strings.IndexByte("nrtbf", c) >= 0 && len(before) > 1 && before[len(before)-2] == '\\'
			if cardWordByte(c) && !escape || strings.IndexByte("/%.-+", c) >= 0 || c == '=' && !labelled ||
				n.shape == taxIDRun && strings.IndexByte("#$*", c) >= 0 {
				return false
			}
		}
	}
	if n.end == len(s) {
		return true
	}
	c := s[n.end]
	if cardWordByte(c) {
		return attached.behind
	}
	if c == '%' {
		code := strings.ToLower(s[n.end+1 : min(len(s), n.end+3)])
		return labelled && code != "2d" && code != "2f"
	}
	return strings.IndexByte("-./+=~@", c) < 0 || n.end+1 >= len(s) || !cardWordByte(s[n.end+1]) || n.end+1 == maskedNext
}

type taxIDTouch struct{ front, behind bool }

// taxIDNear maps each number a label reaches to the ends a label touches.
//
// The distance counts characters a reader would: digits, separators, quotes,
// markers, the numbers and the spans being masked are zero, so masking one value
// never moves another into or out of reach and a second pass decides as the first.
func taxIDNear(s string, masked [][2]int, numbers []taxIDNumber, labels []taxIDLabelSpan, reaches []int) map[int]taxIDTouch {
	points := []int{}
	inside := map[int]int{}
	for _, m := range masked {
		points = append(points, m[0], m[1])
		inside[m[0]] = m[1]
	}
	for _, n := range numbers {
		points = append(points, n.start, n.end)
		inside[n.start] = n.end
	}
	for _, l := range labels {
		points = append(points, l.start, l.end)
	}
	sort.Ints(points)
	counted := make(map[int]int, len(points))
	total, previous := 0, points[0]
	for _, point := range points {
		if end, ok := inside[previous]; (!ok || end != point) && point > previous {
			total += utf8.RuneCountInString(taxIDUncounted.ReplaceAllString(s[previous:point], ""))
		}
		counted[point] = total
		previous = point
	}
	near := map[int]taxIDTouch{}
	for i, n := range numbers {
		_, width := utf8.DecodeLastRuneInString(s[:n.start])
		split := sort.Search(len(labels), func(j int) bool { return labels[j].start >= n.start })
		found, touch := false, taxIDTouch{}
		for j := split - 1; j >= 0 && counted[n.start]-counted[labels[j].end] <= reaches[i]; j-- {
			touch.front = touch.front || labels[j].end >= n.start-width
			if labels[j].strong || n.shape.anyLabel() {
				found = true
				break
			}
		}
		for j := split; j < len(labels) && counted[labels[j].start]-counted[n.end] <= reaches[i]; j++ {
			touch.behind = touch.behind || labels[j].start == n.end
			if labels[j].strong || n.shape.anyLabel() {
				found = true
				break
			}
		}
		if found {
			near[n.start] = touch
		}
	}
	return near
}

// runesBefore returns up to n runes of s ending at end.
func runesBefore(s string, end, n int) string {
	start := end
	for ; n > 0 && start > 0; n-- {
		_, width := utf8.DecodeLastRuneInString(s[:start])
		start -= width
	}
	return s[start:end]
}

// taxIDSpans finds US personal tax IDs in s. masked are the spans other rules
// mask. whole (JSON text) limits the numbers to fields holding nothing else,
// {span: quoted}, with labels anywhere around them:
// {"label": "SSN", "text": "<digits>"}.
func taxIDSpans(s string, masked [][2]int, whole map[[2]int]bool) [][2]int {
	if len(masked) > 0 {
		// What another rule masks is gone on the next pass, so it is not read here.
		blanked := []byte(s)
		for _, m := range masked {
			for i := m[0]; i < m[1]; i++ {
				blanked[i] = taxIDBlank
			}
		}
		s = string(blanked)
	}
	numbers := []taxIDNumber{}
	reaches := []int{}
	for _, n := range taxIDCandidates(s) {
		reach := taxIDReach
		if n.shape == taxIDRun {
			reach = taxIDRunReach
		}
		if whole != nil {
			quoted, ok := whole[[2]int{n.start, n.end}]
			if !ok {
				continue
			}
			reach = taxIDNumericFieldReach
			if quoted {
				reach = taxIDFieldReach
			}
		}
		numbers = append(numbers, n)
		reaches = append(reaches, reach)
	}
	if len(numbers) == 0 {
		return nil
	}
	near := map[int]taxIDTouch{}
	if labels := taxIDLabels(s); len(labels) > 0 {
		near = taxIDNear(s, masked, numbers, labels, reaches)
	}
	spans := [][2]int{}
	maskedNext := -1
	for i := len(numbers) - 1; i >= 0; i-- {
		n := numbers[i]
		attached, labelled := near[n.start]
		named := runesBefore(s, n.start, 64)
		if labelled && n.shape == taxIDRun && taxIDOther.MatchString(named) {
			labelled = false
		}
		accepted := labelled
		if whole == nil {
			accepted = (labelled || n.shape == taxIDDashed && !taxIDOtherDashed.MatchString(named)) &&
				taxIDEdges(s, n, labelled, attached, maskedNext)
		}
		if accepted {
			spans = append(spans, [2]int{n.start, n.end})
			maskedNext = n.start
		}
	}
	return spans
}

// textTaxIDEdits decodes escaped digits and separators first and maps the
// offsets back.
func textTaxIDEdits(s string, accepted []cardEdit) []cardEdit {
	decoded, bounds := decodeCardEscapeBounds(s)
	masked := make([][2]int, len(accepted))
	for i, e := range accepted {
		masked[i] = [2]int{e.start, e.end}
		if bounds != nil {
			masked[i] = [2]int{sort.SearchInts(bounds, e.start), sort.SearchInts(bounds, e.end)}
		}
	}
	edits := []cardEdit{}
	for _, span := range taxIDSpans(decoded, masked, nil) {
		if bounds != nil {
			span = [2]int{bounds[span[0]], bounds[span[1]]}
		}
		edits = append(edits, cardEdit{span[0], span[1], taxIDMarker})
	}
	return edits
}

// fieldTaxIDEdits masks JSON fields holding nothing but the number, named by
// their key or by the text of the fields beside them. fields maps each such
// span to whether it is quoted; an unquoted number becomes a string.
func fieldTaxIDEdits(s string, accepted []cardEdit, fields map[[2]int]bool) []cardEdit {
	if len(fields) == 0 {
		return nil
	}
	masked := make([][2]int, len(accepted))
	for i, e := range accepted {
		masked[i] = [2]int{e.start, e.end}
	}
	edits := []cardEdit{}
	for _, span := range taxIDSpans(s, masked, fields) {
		mark := taxIDMarker
		if !fields[span] {
			mark = `"` + taxIDMarker + `"`
		}
		edits = append(edits, cardEdit{span[0], span[1], mark})
	}
	return edits
}

func taxIDField(raw string) bool {
	return len(raw) >= 3 && asciiDigit(raw, 1) && asciiDigit(raw, len(raw)-2) && utf8.RuneCountInString(raw) <= taxIDFieldMax
}
