// Package screenguard decides whether a picture of a screen may be stored. A
// screen that shows a password, a token or a login code may not, and neither
// may one that cannot be checked: when the guard is unsure, it withholds.
//
// The app runs it on every screen image and accessibility tree before a byte
// is stored (server/screen_timelapse_ingest.go and the guarded
// artifacts of server/ingest.go), so no device and no old client can skip it.
// The screen timelapse uploader runs the tree half first, on the device, so a
// moment whose tree shows a secret never leaves it.
//
// A verdict names kinds, never text: nothing the screen showed may reach a
// log, a row or a response.
package screenguard

import (
	"image"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/zachlatta/personal-data-warehouse/app/internal/axtree"
	"github.com/zachlatta/personal-data-warehouse/app/internal/redaction"
)

// Kind is why a screen is withheld.
type Kind string

const (
	Password        Kind = "password"
	Token           Kind = "token"
	LoginCode       Kind = "login code"
	PrivateBrowsing Kind = "private browsing"
	// Unreadable is a file that could not be checked, so may hold any of them.
	Unreadable Kind = "unreadable"
)

// Segment is one run of text on a screen: words that read as one line of one
// column, or one element of an accessibility tree. Box is empty when its place
// is not known; the segments' order then stands in for it.
type Segment struct {
	Text   string
	Box    image.Rectangle
	Secure bool // a password field, by the platform's own word
}

// Scan names the kinds of secret the segments show, sorted, once each.
func Scan(segments []Segment) []Kind {
	kept := make([]Segment, 0, len(segments))
	lines := make([]string, 0, len(segments))
	for _, s := range segments {
		s.Text = meetingLink.ReplaceAllString(strings.Join(strings.Fields(s.Text), " "), "")
		if s.Text == "" {
			continue
		}
		kept = append(kept, s)
		lines = append(lines, s.Text)
	}
	s := scanner{segments: joinDigitBoxes(kept)}
	found := map[Kind]bool{}
	for _, kind := range redaction.CredentialKinds(strings.Join(lines, "\n")) {
		if strings.Contains(kind, "password") {
			found[Password] = true
		} else {
			found[Token] = true
		}
	}
	authenticator := authenticatorScreen.MatchString(strings.Join(lines, "\n"))
	for i, segment := range s.segments {
		if s.showsPassword(i) {
			found[Password] = true
		}
		if s.showsToken(i) {
			found[Token] = true
		}
		if s.showsLoginCode(i) || authenticator && groupedCode.MatchString(segment.Text) {
			found[LoginCode] = true
		}
		if privateBrowsing.MatchString(segment.Text) {
			found[PrivateBrowsing] = true
		}
	}
	kinds := make([]Kind, 0, len(found))
	for kind := range found {
		kinds = append(kinds, kind)
	}
	slices.Sort(kinds)
	return kinds
}

// ScanTree names the kinds of secret an accessibility tree file shows. A tree
// that cannot be read is Unreadable.
func ScanTree(content []byte) []Kind {
	text, _, err := axtree.Text(content)
	if err != nil {
		return []Kind{Unreadable}
	}
	if len(strings.TrimSpace(string(text))) == 0 {
		return nil
	}
	segments, ok := treeSegments(text)
	if !ok {
		return []Kind{Unreadable}
	}
	return Scan(segments)
}

func treeSegments(text []byte) ([]Segment, bool) {
	root, _, ok := axtree.Parse(text)
	if !ok {
		return nil, false
	}
	var segments []Segment
	axtree.Walk(root, func(n *axtree.Node) {
		var box image.Rectangle
		if n.Frame != nil {
			box = *n.Frame
		}
		for _, t := range n.Texts {
			if slices.Contains(n.Names, t) {
				continue
			}
			for _, line := range strings.Split(t, "\n") {
				segments = append(segments, Segment{Text: line, Box: box, Secure: n.Secure && t == n.Value})
			}
		}
	})
	return segments, true
}

type scanner struct{ segments []Segment }

// --- where one segment is from another ---------------------------------------

const (
	// How far below its label a value may start, and how far right of it, in
	// label heights.
	belowHeights = 3
	rightHeights = 30
	// The tallest a field around its label may be.
	fieldHeights = 4
	// A login code stands apart from the sentence that announces it.
	codeHeights = 9
	// Without boxes, the segments that follow a label stand in for "near it".
	orderReach = 2
	minHeight  = 12
	maxHeight  = 64
)

func height(r image.Rectangle) int { return min(max(r.Dy(), minHeight), maxHeight) }

func sameRow(a, b image.Rectangle) bool {
	return 2*absInt((a.Min.Y+a.Max.Y)-(b.Min.Y+b.Max.Y)) <= 3*min(height(a), height(b))
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

// after returns the segments a reader takes as belonging to label i: the next
// one to its right on its row, and the nearest ones below it within reach
// label heights.
func (s scanner) after(i, reach int) []Segment {
	label := s.segments[i]
	if label.Box.Empty() {
		end := min(i+1+orderReach, len(s.segments))
		return s.segments[i+1 : end]
	}
	h := height(label.Box)
	right := -1
	var out []Segment
	for j, other := range s.segments {
		if j == i || other.Box.Empty() {
			continue
		}
		if other.Box.In(label.Box) || label.Box.In(other.Box) {
			// One element's own strings (a hint beside its value), or a field
			// drawn around its label; not the window around them all.
			if max(label.Box.Dy(), other.Box.Dy()) <= fieldHeights*h {
				out = append(out, other)
			}
			continue
		}
		if sameRow(label.Box, other.Box) {
			gap := other.Box.Min.X - label.Box.Max.X
			if gap >= -h && gap <= rightHeights*h && (right < 0 || other.Box.Min.X < s.segments[right].Box.Min.X) {
				right = j
			}
			continue
		}
		drop := other.Box.Min.Y - label.Box.Max.Y
		if drop < -h/2 || drop > reach*h {
			continue
		}
		overlaps := other.Box.Min.X < label.Box.Max.X+4*h && other.Box.Max.X > label.Box.Min.X-4*h
		if overlaps {
			out = append(out, other)
		}
	}
	if right >= 0 {
		out = append(out, s.segments[right])
	}
	return out
}

// joinDigitBoxes reads a row of single digits (one box per digit of a login
// code) as one number.
func joinDigitBoxes(segments []Segment) []Segment {
	out := make([]Segment, 0, len(segments))
	for i := 0; i < len(segments); {
		j := i
		for j < len(segments) && singleDigit.MatchString(segments[j].Text) && (j == i || rowContinues(segments[j-1].Box, segments[j].Box)) {
			j++
		}
		if j-i < 4 {
			out = append(out, segments[i])
			i++
			continue
		}
		joined := Segment{Box: segments[i].Box}
		for _, s := range segments[i:j] {
			joined.Text += s.Text
			joined.Box = joined.Box.Union(s.Box)
		}
		out = append(out, joined)
		i = j
	}
	return out
}

func rowContinues(a, b image.Rectangle) bool {
	return a.Empty() || b.Empty() || sameRow(a, b) && b.Min.X-a.Max.X <= 4*height(a)
}

// --- passwords ---------------------------------------------------------------

const passwordLabel = `(?:pass ?words?|pass ?codes?|pass ?phrases?|passwd|pwd)`

var (
	// "Password: value", "password is value", "Wi-Fi password – value".
	passwordInline = regexp.MustCompile(`(?i)\b` + passwordLabel + `\b["']?\s*(:|=|–|—|->|\bis\b:?|\bwas\b:?)\s*(.+)$`)
	// "password value", with nothing between: only a value that could be
	// nothing else counts.
	passwordBare = regexp.MustCompile(`(?i)\b` + passwordLabel + `\s+(\S+)`)
	// The whole segment is a field's name.
	passwordField = regexp.MustCompile(`(?i)^(?:[\w'’&./-]+\s+){0,4}` + passwordLabel + `\s*(?:\(.{0,30}\))?\s*[*:]?$`)

	// A video call's join link carries the meeting's own passcode. It is an
	// address everyone invited holds, and it stays on screen for a whole call.
	// Wrapped, its last line is that passcode alone, with a version after a dot.
	meetingLink = regexp.MustCompile(`(?i)\S*(?:\bzoom\b\S*|\b\d{9,11})\?(?:[^\s?]*&)?pwd=\S*|\bpwd=\w{20,}\.\d\b`)

	masked       = regexp.MustCompile(`^[•●○◦∙·⬤*＊.\-_xX]+$`)
	emailAddress = regexp.MustCompile(`(?i)^(?:mailto:)?[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[a-z]{2,12}$`)
	webAddress   = regexp.MustCompile(`(?i)://|^www\.|^[\w-]+(?:\.[\w-]+)*\.(?:com|org|net|io|dev|app|co|edu|gov|me|ai|us|uk|tv|fm|sh|so|gg)(?:[/:?#].*)?$`)
	filePath     = regexp.MustCompile(`^(?:~|\.{1,2})?/|^[A-Za-z]:\\|^[\w./-]+\.(?:go|py|js|ts|tsx|md|json|yml|yaml|sh|sql|txt|html|css|env|toml|png|jpg|pdf)(?::\d+)?$`)
	// Code, not a value: a call, an attribute, a type, an interpolation.
	codeValue  = regexp.MustCompile(`[(){}<>\[\]$|\\]|^\W*$|^[#@][A-Za-z_-]+$|::|=>|^(?:self|this|process|os|env|config|cfg|settings|opts|req|args)\.`)
	identifier = regexp.MustCompile(`(?i)^[a-z]+(?:[_.][a-z]+)+$|(?:pass|secret|token|key|user|auth)[a-z]*[_.-]|[_.-](?:pass|secret|token|key|user|auth)`)
	// A UUID, or the start of one a narrow column cut short.
	uuid       = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{1,4}(?:-[0-9a-f]{1,12}){0,3}…?$`)
	dateOrTime = regexp.MustCompile(`(?i)^\d{1,4}[-/.:]\d{1,2}(?:[-/.:]\d{1,4})?(?:am|pm)?$|^\d+(?:st|nd|rd|th|s|m|h|d|w|y|k|mb|gb|kb|px|ms|min|am|pm|x|%)$`)
)

// notValues are words that follow "Password:" on a form, in an error, in code
// or in prose without being one.
var notValues = wordSet(`required optional incorrect invalid wrong missing none hidden changed saved reset
	expired updated forgot forgotten show hide copy copied edit change update enter confirm confirmed new current
	old strong weak medium fair good very too must should cannot can not the a an at and or to for your you this
	that it with is are was be in on of from if when by as please never don't dont string str text bool boolean
	int null nil true false undefined unset empty default example placeholder password passwords passcode
	passphrase username email login log sign continue next submit cancel done ok okay manager managers protected
	generator generated authentication field fields input label value type name settings security account
	unchanged stored encrypted hashed plaintext redacted withheld masked unknown see same sent created
	verified set yes no n/a`)

func wordSet(words string) map[string]bool {
	set := map[string]bool{}
	for _, word := range strings.Fields(words) {
		set[word] = true
	}
	return set
}

func (s scanner) showsPassword(i int) bool {
	segment := s.segments[i]
	if segment.Secure && !maskedValue(segment.Text) && !fieldHint(segment.Text) {
		return true
	}
	if m := passwordInline.FindStringSubmatch(segment.Text); m != nil {
		words := strings.Fields(m[2])
		value := trimValue(words[0])
		stated := m[1] != "is" && m[1] != "was" // punctuation introduces a value; "is" may only describe
		if couldBePassword(value) && (strongValue(value) || stated && plainWord(value) && len(words) <= 2) {
			return true
		}
	}
	for _, m := range passwordBare.FindAllStringSubmatch(segment.Text, -1) {
		if value := trimValue(m[1]); couldBePassword(value) && mixedValue(value) && len(value) >= 8 {
			return true
		}
	}
	if !passwordField.MatchString(segment.Text) {
		return false
	}
	for _, other := range s.after(i, belowHeights) {
		words := strings.Fields(other.Text)
		if len(words) > 2 { // the value, and at most a "Copy" beside it
			continue
		}
		if value := trimValue(words[0]); couldBePassword(value) && strongValue(value) && utf8.RuneCountInString(value) >= 6 {
			return true
		}
	}
	return false
}

func trimValue(s string) string {
	return strings.TrimRight(strings.Trim(s, "\"'`“”‘’"), ".,;\"'`“”‘’")
}

// captureMask is what the Mac's capture loop writes in place of a secure field.
const captureMask = "[redacted: secure field]"

// maskedValue is a hidden password: dots or stars, or what text recognition
// makes of them (a run of one or two repeated characters).
func maskedValue(s string) bool {
	if s == captureMask {
		return true
	}
	s = strings.ReplaceAll(s, " ", "")
	if s == "" || masked.MatchString(s) {
		return true
	}
	distinct := map[rune]bool{}
	for _, r := range s {
		distinct[r] = true
	}
	return utf8.RuneCountInString(s) >= 5 && len(distinct) <= 2
}

// fieldHint is what an empty field shows in place of a value ("Enter password").
func fieldHint(s string) bool {
	return !slices.ContainsFunc(strings.Fields(strings.ToLower(s)), func(word string) bool {
		return !notValues[strings.Trim(word, ".:*…")]
	})
}

func couldBePassword(s string) bool {
	n := utf8.RuneCountInString(s)
	return n >= 4 && n <= 128 && !notValues[strings.ToLower(s)] && !maskedValue(s) &&
		!emailAddress.MatchString(s) && !webAddress.MatchString(s) && !filePath.MatchString(s) &&
		!codeValue.MatchString(s) && !identifier.MatchString(s) && !dateOrTime.MatchString(s) && !uuid.MatchString(s)
}

type valueShape struct{ upper, lower, digit, symbol bool }

func shapeOf(s string) valueShape {
	var shape valueShape
	for _, r := range s {
		switch {
		case unicode.IsUpper(r):
			shape.upper = true
		case unicode.IsLetter(r):
			shape.lower = true
		case unicode.IsDigit(r):
			shape.digit = true
		case strings.ContainsRune("!@#%^&*?+=~_-.,:;/", r):
			shape.symbol = true
		}
	}
	return shape
}

// mixedValue holds letters and digits, as a word never does.
func mixedValue(s string) bool {
	shape := shapeOf(s)
	return (shape.upper || shape.lower) && shape.digit
}

// strongValue reads as a chosen secret rather than a word: letters with
// digits, letters with a mark inside, digits alone, or three hyphenated words.
func strongValue(s string) bool {
	shape := shapeOf(s)
	letters := shape.upper || shape.lower
	if letters && shape.digit || !letters && shape.digit {
		return true
	}
	if letters && strings.ContainsAny(s[:len(s)-1], "!@#%^&*?+=~") {
		return true
	}
	return strings.Count(s, "-") >= 2
}

// plainWord is one word that would be an odd thing to state after "Password:"
// unless it is the password.
func plainWord(s string) bool {
	if utf8.RuneCountInString(s) < 6 {
		return false
	}
	for _, r := range s {
		if !unicode.IsLetter(r) && r != '-' {
			return false
		}
	}
	return true
}

// --- tokens ------------------------------------------------------------------

var (
	tokenField = regexp.MustCompile(`(?i)^(?:[\w'’&./-]+\s+){0,4}(?:(?:api|access|secret|private|recovery|license|signing|encryption|bearer|auth|personal access|refresh|client)[ _-]*(?:key|token|secret|code)s?(?: id)?|secret|token)\s*[*:]?$`)
	tokenValue = regexp.MustCompile(`^[A-Za-z0-9_\-.+/=]{20,}$`)
	// A name made of words, with a number or a short id after them, as branches
	// and files have.
	slug      = regexp.MustCompile(`^[a-z]+(?:[-_.][a-z]+)+(?:[-_.][0-9a-z]{1,12})*$`)
	hexDigest = regexp.MustCompile(`^[0-9a-f]{40}$|^[0-9a-f]{64}$`)
)

// showsToken is a field named for a token with a long value in it. Tokens in a
// known format, and labelled ones on one line, are redaction.CredentialKinds'.
func (s scanner) showsToken(i int) bool {
	if !tokenField.MatchString(s.segments[i].Text) {
		return false
	}
	for _, other := range s.after(i, belowHeights) {
		words := strings.Fields(other.Text)
		if len(words) > 2 {
			continue
		}
		value := trimValue(words[0])
		if tokenValue.MatchString(value) && mixedValue(value) && !hexDigest.MatchString(value) && !slug.MatchString(value) &&
			!webAddress.MatchString(value) && !filePath.MatchString(value) && !identifier.MatchString(value) {
			return true
		}
	}
	return false
}

// --- login codes -------------------------------------------------------------

const codeNoun = `(?:codes?|pins?|passcodes?|passwords?)`

var (
	codeContext = regexp.MustCompile(`(?i)\b(?:` +
		`(?:verification|security|confirmation|authenticat(?:ion|or)|log[ -]?in|sign[ -]?in|one[ -]time|single[ -]use|two[ -]factor|2[ -]step|2fa|mfa|otp|temporary|backup|recovery|device|pairing|activation|access)[ -]*` + codeNoun +
		`|otp|totp|passcode` +
		`|(?:your|enter (?:the|this|your)|use (?:the|this))\b[^.!?]{0,40}\bcode` +
		`|code (?:is|to (?:log|sign|verify|confirm|finish|continue))` +
		`)\b`)
	otherCode = regexp.MustCompile(`(?i)\b(?:promo|coupon|discount|referral|gift|zip|postal|area|country|error|exit|status|source|qr|bar|dress|product|booking|reservation|record locator|tracking|diagnosis|billing|class|join|invite)\b`)

	numericCode = regexp.MustCompile(`(?:^|[^\w$€£#.,:/+*•-])((?:[A-Z]{1,3}-)?\d{4,8}|\d{3}[ -]\d{3})(?:$|[^\w,:/%*•-])`)
	onlyCode    = regexp.MustCompile(`(?i)^(?:code:? ?)?((?:[A-Z]{1,3}-)?\d{4,8}|\d{3}[ -]\d{3}|[A-Z0-9]{4}-[A-Z0-9]{4}|[A-Z0-9]{6,8})[.,]?(?: (?:copy|copied|copy code))?$`)
	leadingCode = regexp.MustCompile(`^(\d{5,8}|\d{3}[ -]\d{3})\b(?:[.,]? |[.,]?$)`)
	letterCode  = regexp.MustCompile(`(?i)\bcode(?: is)?:? ["']?([A-Z0-9]{4}-[A-Z0-9]{4}|[A-Z0-9]{6,8})\b`)
	groupedCode = regexp.MustCompile(`^\d{3} \d{3}(?: \d{1,2})?$`)
	singleDigit = regexp.MustCompile(`^\d$`)
	yearNumber  = regexp.MustCompile(`^(?:19|20)\d\d$`)
	cutPhone    = regexp.MustCompile(`(?i)(?:ending(?: in| with)?|last (?:four|4)(?: digits)?|\(\d{3}\)|\+\d)\W*[\d •*-]*$`)

	authenticatorScreen = regexp.MustCompile(`(?i)\bauthenticator\b|\bone-time codes\b|\bverification codes\b`)
)

// announcementWords is the longest line that can announce a code given apart
// from it. A longer one is prose, and its code, if any, is inside it.
const announcementWords = 30

// codeChars is how far from the words that announce it, in one line, a code
// may be.
const codeChars = 90

func (s scanner) showsLoginCode(i int) bool {
	text := s.segments[i].Text
	contexts := codeContext.FindAllStringIndex(text, -1)
	if len(contexts) == 0 || otherCode.MatchString(text) {
		return false
	}
	announced := func(from, to int) bool {
		return slices.ContainsFunc(contexts, func(c []int) bool { return from <= c[1]+codeChars && to >= c[0]-codeChars })
	}
	for _, m := range numericCode.FindAllStringSubmatchIndex(text, -1) {
		if code := text[m[2]:m[3]]; announced(m[2], m[3]) && !yearNumber.MatchString(code) && !cutPhone.MatchString(text[:m[2]]) {
			return true
		}
	}
	for _, m := range letterCode.FindAllStringSubmatch(text, -1) {
		if codeLike(m[1]) {
			return true
		}
	}
	if len(strings.Fields(text)) > announcementWords {
		return false
	}
	for _, other := range s.after(i, codeHeights) {
		if m := onlyCode.FindStringSubmatch(other.Text); m != nil && codeLike(m[1]) {
			return true
		}
		if m := leadingCode.FindStringSubmatch(other.Text); m != nil && codeLike(m[1]) && !otherCode.MatchString(other.Text) {
			return true
		}
	}
	return false
}

// codeLike holds a digit, is not a year, and is not a lowercase word with one.
func codeLike(s string) bool {
	shape := shapeOf(s)
	return shape.digit && !shape.lower && !yearNumber.MatchString(s)
}

// --- private windows ---------------------------------------------------------

// privateBrowsing is what a browser itself writes in a private window, not
// prose about one.
var privateBrowsing = regexp.MustCompile(`(?i)you['’]ve gone incognito|\(incognito\)$|^new incognito tab$|^inprivate(?: browsing)?$|browsing inprivate|^private browsing$|— private browsing$|this is a private window`)
