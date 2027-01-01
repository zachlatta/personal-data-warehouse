package redaction

// Credential boundary for conversation storage, mirrored in
// src/personal_data_warehouse/credential_redaction.py and pinned by
// tests/fixtures/credential_redaction_cases.json. Each secret becomes
// [REDACTED:<kind>:<first 6 hex of sha256(secret)>], so one leaked value stays
// matchable across rows without being stored. Masking is not revocation.
//
// Rules run in priority order; a lower-priority edit overlapping an accepted
// one is dropped. Valid JSON is walked leaf by leaf (decoded strings at every
// nesting level), and a "password": "<value>"-style field masks its value.
// Lengths count runes, as Python counts characters. US tax IDs and 1Password
// share links, masked in conversations only, are in conversation_redaction.go.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

const credentialIdentifierWalk = 128

// A backslash ends a run too: escaped JSON quoted inside non-JSON text.
const credentialDelimiters = " \t\n\r\f\v\"'=:,;()[]{}<>|`\\"

const credentialLabel = `(?:secret[ _-]?access[ _-]?key|client[ _-]?secret|secret[ _-]?key|private[ _-]?key|` +
	`api[ _-]?key|apikey|passphrase|password|passwd|secret|token)`

const credentialProseLabelPattern = `(?i)(?:access[ _-]?key|` + credentialLabel + `)`

const (
	credentialProseMin      = 24
	credentialProseMaxWords = 6
	credentialProseMaxChunk = 512
)

var (
	credentialURL = regexp.MustCompile(`(?i)(?:postgres(?:ql)?|mysql|mariadb|rediss?|amqps?|mongodb(?:\+srv)?|https?)://([^ \t\n\r\f\v/@:?#'"<>\[\]\\]*):([^ \t\n\r\f\v/@?#'"<>\[\]\\]+)@`)
	credentialPDW = regexp.MustCompile(`(pdw_[a-z0-9]{12,24}_)([A-Za-z0-9_-]{30,})`)
	// Intelligence V2 credentials: the prefix and exactly 32 random bytes as
	// unpadded URL-safe base64 (43 characters). The run is taken whole, so a
	// prefix inside a longer encoded value never matches a slice of it.
	credentialIntelligence = regexp.MustCompile(`(irt|igt|isql|iaptc?)_[A-Za-z0-9_-]{43,}`)
	// PDW mutation approval tokens and claim secrets: the prefix, a 16-character
	// lowercase base32 public id, '_' and 64 lowercase hex. The id is kept.
	credentialPDWApproval = regexp.MustCompile(`pdwa([tc])_[a-z2-7]{16}_([0-9a-f]{64})`)
	// A second pass leaves exactly one public stub alone: an approval
	// credential's kept prefix and id, followed by its own kind's marker.
	credentialApprovalStub   = regexp.MustCompile(`^pdwa([tc])_[a-z2-7]{16}_$`)
	credentialApprovalMarker = regexp.MustCompile(`^\[REDACTED:pdw_approval_(token|claim):[0-9a-f]{6}\]`)
	credentialSlack          = regexp.MustCompile(`xox[abcdepr](?:\.xox[a-z])?-[A-Za-z0-9%-]{10,}`)
	credentialGitHub         = regexp.MustCompile(`gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{22,}`)
	// Hack Club CDN API keys: the prefix alone is distinctive, so no boundary check,
	// and 16 hex characters mask a copy cut short (a title or a log truncation).
	credentialCDN = regexp.MustCompile(`sk_cdn_[0-9a-f]{16,}`)
	// `apx_` API keys: random URL-safe base64. Mixed case and a digit are required,
	// so a name such as apx_client_configuration_value stays; 20 characters mask a
	// copy cut short.
	credentialAPX     = regexp.MustCompile(`apx_[A-Za-z0-9_-]{20,}`)
	credentialSK      = regexp.MustCompile(`sk-[A-Za-z0-9_-]{20,}`)
	credentialAWSID   = regexp.MustCompile(`(?:AKIA|ASIA)[A-Z0-9]{16}`)
	credentialAWSRun  = regexp.MustCompile(`[A-Za-z0-9/+=]+`)
	credentialPEMHead = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`)
	credentialPEMFoot = regexp.MustCompile(`-----END [A-Z0-9 ]*PRIVATE KEY-----`)
	credentialPEMTail = regexp.MustCompile(`^[A-Za-z0-9+/=\r\n\\]*`)
	credentialBase64  = regexp.MustCompile(`[A-Za-z0-9+/]`)
	credentialBearer  = regexp.MustCompile(`(?i)bearer[ \t]+([A-Za-z0-9._~+/=-]{16,})`)
	// The label is matched alone and its identifier found by a bounded walk
	// back, as Python does (a lazy prefix is quadratic in Python's engine).
	credentialLabelled = regexp.MustCompile(`(?i)(` + credentialLabel + `)[ \t]*\\*["']?[ \t]*[:=][ \t]*\\*["']?[ \t]*` +
		"([^ \\t\\n\\r\\f\\v\"'\\\\`,;&|<>(){}\\[\\]]+)")
	credentialProseLabel = regexp.MustCompile(credentialProseLabelPattern)
	credentialUUID       = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	credentialLabelKey   = regexp.MustCompile(`(?i)^(?:[A-Za-z0-9_. -]*?` + credentialLabel + `)$`)
	credentialNotSecret  = regexp.MustCompile(`(?i)(?:^|[_. 0-9-])(?:page|next|prev|previous|continuation|sync|cursor|csrf|xsrf|idempotency|pagination|max|min|num|total|input|output|cache|count|reasoning|completion|prompt|email|visit|client|set)[ _-]?token$`)
	// camelCase identifiers (nextPageToken) are split before the check above.
	credentialCamel = regexp.MustCompile(`([a-z0-9])([A-Z])`)
	// RFC 2606 example hosts: a URL pointing at one is an example, not a login.
	credentialURLHost     = regexp.MustCompile(`^[^:/?#@ \t\n\r\f\v'"<>\[\]\\]*`)
	credentialEnvName     = regexp.MustCompile(`^[A-Z0-9_]*_[A-Z0-9_]*$`)
	credentialPlaceholder = []string{"...", "***", "xxxx", "redacted", "example", "placeholder", "changeme", "your", "dummy"}
	credentialWeakURLPass = map[string]bool{"password": true, "pass": true, "passwd": true, "pwd": true, "secret": true, "changeme": true, "admin": true, "root": true, "guest": true}
)

func credentialMarker(kind, value string) string {
	if kind == taxIDKind {
		return taxIDMarker
	}
	sum := sha256.Sum256([]byte(value))
	return "[REDACTED:" + kind + ":" + hex.EncodeToString(sum[:])[:6] + "]"
}

func hasLetterAndDigit(s string) bool {
	letter, digit := false, false
	for _, c := range []byte(s) {
		letter = letter || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
		digit = digit || c >= '0' && c <= '9'
	}
	return letter && digit
}

func credentialPlaceholderValue(s string) bool {
	first, _ := utf8.DecodeRuneInString(s)
	if strings.ContainsRune("$%<{*[.~/=#", first) {
		return true
	}
	same := true
	for _, c := range s {
		if c != first {
			same = false
			break
		}
	}
	if same {
		return true
	}
	lower := strings.ToLower(s)
	for _, word := range credentialPlaceholder {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}

func credentialSecretValue(s string) bool {
	return utf8.RuneCountInString(s) >= 8 && hasLetterAndDigit(s) && !credentialPlaceholderValue(s) && !credentialEnvName.MatchString(s)
}

func isProseSecretToken(s string) bool {
	if len(s) < credentialProseMin {
		return false
	}
	hasUpper, hasLower, hasDigit, allHex := false, false, false, true
	for _, c := range []byte(s) {
		switch {
		case c >= 'A' && c <= 'Z':
			hasUpper = true
			if c > 'F' {
				allHex = false
			}
		case c >= 'a' && c <= 'z':
			hasLower = true
			if c > 'f' {
				allHex = false
			}
		case c >= '0' && c <= '9':
			hasDigit = true
		case c == '_' || c == '-':
			allHex = false
		default:
			return false
		}
	}
	if credentialPlaceholderValue(s) || credentialEnvName.MatchString(s) || credentialUUID.MatchString(s) {
		return false
	}
	if hasUpper && hasLower && hasDigit {
		return true
	}
	return len(s) >= 32 && len(s) != 40 && len(s) != 64 && allHex && (hasUpper || hasLower) && hasDigit
}

// Real Slack tokens are 40+ characters; shorter ones are test or doc fakes.
const credentialSlackMin = 40

func credentialNotSecretLabel(label string) bool {
	return credentialNotSecret.MatchString(credentialCamel.ReplaceAllString(label, "${1}_${2}"))
}

func credentialExampleHost(host string) bool {
	host = strings.ToLower(host)
	for _, h := range []string{"example", "example.com", "example.net", "example.org"} {
		if host == h || strings.HasSuffix(host, "."+h) {
			return true
		}
	}
	return false
}

func credentialBoundary(s string, start int, extra string) bool {
	return start == 0 || !cardWordByte(s[start-1]) && !strings.ContainsRune(extra, rune(s[start-1]))
}

type credentialCandidate struct {
	start, end int
	kind       string
}

const (
	credentialIntelligenceBody = 43
	// 32 bytes leave the last character's two low bits zero (strict decoding).
	credentialIntelligenceLast = "AEIMQUYcgkosw048"
)

// credentialMaskedApprovalStub: s[start:end] is a kept approval stub whose own
// marker follows it.
func credentialMaskedApprovalStub(s string, start, end int) bool {
	stub := credentialApprovalStub.FindStringSubmatch(s[start:end])
	mark := credentialApprovalMarker.FindStringSubmatch(s[end:])
	return stub != nil && mark != nil && (mark[1] == "token") == (stub[1] == "t")
}

var credentialIntelligenceKinds = map[string]string{
	"irt": "intelligence_run_token", "igt": "intelligence_gateway_token", "isql": "intelligence_sql_token",
	"iapt": "intelligence_agent_token", "iaptc": "intelligence_agent_claim",
}

func base64URLByte(c byte) bool { return cardWordByte(c) || c == '-' }

// credentialEncodedStart: not inside a longer URL-safe base64 run; a JSON
// escape letter (\n) ends one.
func credentialEncodedStart(s string, start int) bool {
	return start == 0 || !base64URLByte(s[start-1]) ||
		strings.IndexByte("nrtbf", s[start-1]) >= 0 && start >= 2 && s[start-2] == '\\'
}

func credentialEncodedEnd(s string, end int) bool { return end == len(s) || !base64URLByte(s[end]) }

func credentialRepeated(s string) bool { return strings.Count(s, s[:1]) == len(s) }

func mixedCaseAndDigit(s string) bool {
	upper, lower, digit := false, false, false
	for _, c := range []byte(s) {
		upper = upper || c >= 'A' && c <= 'Z'
		lower = lower || c >= 'a' && c <= 'z'
		digit = digit || c >= '0' && c <= '9'
	}
	return upper && lower && digit
}

// credentialDistinctEdits: unlabelled Intelligence V2 and PDW approval
// credentials, complete formats only.
func credentialDistinctEdits(s string) []credentialCandidate {
	candidates := []credentialCandidate{}
	for _, m := range credentialIntelligence.FindAllStringSubmatchIndex(s, -1) {
		body := s[m[3]+1 : m[1]]
		if len(body) == credentialIntelligenceBody && strings.IndexByte(credentialIntelligenceLast, body[len(body)-1]) >= 0 &&
			!credentialRepeated(body) && credentialEncodedStart(s, m[0]) {
			candidates = append(candidates, credentialCandidate{m[0], m[1], credentialIntelligenceKinds[s[m[2]:m[3]]]})
		}
	}
	for _, m := range credentialPDWApproval.FindAllStringSubmatchIndex(s, -1) {
		if credentialEncodedStart(s, m[0]) && credentialEncodedEnd(s, m[1]) && !credentialRepeated(s[m[4]:m[5]]) {
			kind := "pdw_approval_claim"
			if s[m[2]:m[3]] == "t" {
				kind = "pdw_approval_token"
			}
			candidates = append(candidates, credentialCandidate{m[4], m[5], kind})
		}
	}
	return candidates
}

func credentialTextEdits(s string, conversationOnly bool) []cardEdit {
	candidates := []credentialCandidate{}
	for _, head := range credentialPEMHead.FindAllStringIndex(s, -1) {
		end := head[1] + len(credentialPEMTail.FindString(s[head[1]:]))
		if foot := credentialPEMFoot.FindStringIndex(s[head[1]:]); foot != nil {
			end = head[1] + foot[0]
		}
		if len(credentialBase64.FindAllStringIndex(s[head[1]:end], -1)) >= 64 {
			candidates = append(candidates, credentialCandidate{head[1], end, "private_key"})
		}
	}
	if conversationOnly {
		candidates = append(candidates, shareLinkEdits(s)...)
	}
	candidates = append(candidates, credentialDistinctEdits(s)...)
	for _, m := range credentialURL.FindAllStringSubmatchIndex(s, -1) {
		user, password := s[m[2]:m[3]], s[m[4]:m[5]]
		if utf8.RuneCountInString(password) >= 6 && password != user && !credentialPlaceholderValue(password) &&
			!credentialWeakURLPass[strings.ToLower(password)] && !credentialExampleHost(credentialURLHost.FindString(s[m[1]:])) {
			candidates = append(candidates, credentialCandidate{m[4], m[5], "url_password"})
		}
	}
	for _, m := range credentialPDW.FindAllStringSubmatchIndex(s, -1) {
		candidates = append(candidates, credentialCandidate{m[4], m[5], "pdw_token"})
	}
	for _, m := range credentialSlack.FindAllStringIndex(s, -1) {
		token := s[m[0]:m[1]]
		if len(token) >= credentialSlackMin && credentialBoundary(s, m[0], "") && hasLetterAndDigit(token[5:]) && !credentialPlaceholderValue(token) {
			candidates = append(candidates, credentialCandidate{m[0], m[1], "slack_token"})
		}
	}
	for _, m := range credentialGitHub.FindAllStringIndex(s, -1) {
		token := s[m[0]:m[1]]
		if credentialBoundary(s, m[0], "-") && hasLetterAndDigit(token) && !credentialPlaceholderValue(token) {
			candidates = append(candidates, credentialCandidate{m[0], m[1], "github_token"})
		}
	}
	for _, m := range credentialCDN.FindAllStringIndex(s, -1) {
		candidates = append(candidates, credentialCandidate{m[0], m[1], "hack_club_cdn_key"})
	}
	for _, m := range credentialAPX.FindAllStringIndex(s, -1) {
		token := s[m[0]:m[1]]
		if credentialEncodedStart(s, m[0]) && mixedCaseAndDigit(token[4:]) && !credentialPlaceholderValue(token) {
			candidates = append(candidates, credentialCandidate{m[0], m[1], "apx_key"})
		}
	}
	for _, m := range credentialSK.FindAllStringIndex(s, -1) {
		token := s[m[0]:m[1]]
		// OpenSSH security-key algorithms (sk-ssh-ed25519@openssh.com) are names.
		if credentialBoundary(s, m[0], "-/.") && (m[1] == len(s) || s[m[1]] != '@') && hasLetterAndDigit(token[3:]) && !credentialPlaceholderValue(token) {
			kind := "openai_key"
			if strings.HasPrefix(token, "sk-ant-") {
				kind = "anthropic_key"
			}
			candidates = append(candidates, credentialCandidate{m[0], m[1], kind})
		}
	}
	awsID := false
	for _, m := range credentialAWSID.FindAllStringIndex(s, -1) {
		if credentialBoundary(s, m[0], "") && (m[1] == len(s) || !cardWordByte(s[m[1]])) {
			awsID = true
			break
		}
	}
	if awsID {
		for _, m := range credentialAWSRun.FindAllStringIndex(s, -1) {
			run := s[m[0]:m[1]]
			upper, lower := false, false
			for _, c := range []byte(run) {
				upper = upper || c >= 'A' && c <= 'Z'
				lower = lower || c >= 'a' && c <= 'z'
			}
			// The run must stand alone: one cut out of a URL path or encoding
			// (.com/..., -2B..., %2F...) is part of a longer value.
			if len(run) == 40 && !strings.Contains(run, "=") &&
				(m[0] == 0 || strings.IndexByte(credentialDelimiters, s[m[0]-1]) >= 0) &&
				(m[1] == len(s) || strings.IndexByte(credentialDelimiters, s[m[1]]) >= 0) && upper && lower && hasLetterAndDigit(run) && !credentialPlaceholderValue(run) {
				candidates = append(candidates, credentialCandidate{m[0], m[1], "aws_secret_key"})
			}
		}
	}
	for _, m := range credentialBearer.FindAllStringSubmatchIndex(s, -1) {
		if credentialBoundary(s, m[0], "") && credentialSecretValue(s[m[2]:m[3]]) && !credentialMaskedStub(s, m[2], m[3]) {
			candidates = append(candidates, credentialCandidate{m[2], m[3], "bearer_token"})
		}
	}
	for _, m := range credentialLabelled.FindAllStringSubmatchIndex(s, -1) {
		start := m[2]
		for start > 0 && start > m[2]-credentialIdentifierWalk && (cardWordByte(s[start-1]) || s[start-1] == '.' || s[start-1] == '-') {
			start--
		}
		label, secret := s[start:m[3]], s[m[4]:m[5]]
		// A label ending a path component (/etc/passwd:) names a file.
		if credentialNotSecretLabel(label) || !credentialSecretValue(secret) || start > 0 && s[start-1] == '/' || m[1] < len(s) && s[m[1]] == '(' ||
			credentialMaskedStub(s, m[4], m[5]) {
			continue
		}
		kind := "secret"
		if strings.Contains(strings.ToLower(label), "pass") {
			kind = "password"
		}
		candidates = append(candidates, credentialCandidate{m[4], m[5], kind})
	}
	for _, m := range credentialProseLabel.FindAllStringIndex(s, -1) {
		if m[1] < len(s) && (cardWordByte(s[m[1]]) || strings.ContainsRune(".-:=/(!?;", rune(s[m[1]]))) {
			continue
		}
		if !credentialBoundary(s, m[0], "-./") {
			continue
		}
		checkStart := m[0]
		if checkStart > 0 && s[checkStart-1] == ' ' {
			w := checkStart - 1
			for w > 0 && w > checkStart-1-credentialIdentifierWalk && (cardWordByte(s[w-1]) || s[w-1] == '.' || s[w-1] == '-') {
				w--
			}
			if w < checkStart-1 {
				checkStart = w
			}
		}
		if credentialNotSecretLabel(s[checkStart:m[1]]) {
			continue
		}
		pos := m[1]
		for pos < len(s) && strings.IndexByte(",)]\"'`", s[pos]) >= 0 {
			pos++
		}
		for words := 0; pos < len(s) && words <= credentialProseMaxWords; words++ {
			for pos < len(s) && strings.IndexByte(" \t\f\v", s[pos]) >= 0 {
				pos++
			}
			if pos >= len(s) || s[pos] == '\n' || s[pos] == '\r' {
				break
			}
			rawStart := pos
			limit := rawStart + credentialProseMaxChunk
			if limit > len(s) {
				limit = len(s)
			}
			for pos < limit && strings.IndexByte(" \t\n\r\f\v", s[pos]) < 0 {
				pos++
			}
			if pos == limit && pos < len(s) && strings.IndexByte(" \t\n\r\f\v", s[pos]) < 0 {
				break
			}
			rawEnd := pos
			if strings.Contains(s[rawStart:rawEnd], "[REDACTED:") {
				break
			}
			tokStart, tokEnd := rawStart, rawEnd
			for tokStart < tokEnd && strings.IndexByte("\"'`([", s[tokStart]) >= 0 {
				tokStart++
			}
			sentenceEnd := false
			for tokEnd > tokStart && strings.IndexByte("\"'`)],;!?", s[tokEnd-1]) >= 0 {
				if strings.IndexByte(";!?", s[tokEnd-1]) >= 0 {
					sentenceEnd = true
				}
				tokEnd--
			}
			if tokEnd > tokStart && s[tokEnd-1] == '.' {
				sentenceEnd = true
				tokEnd--
				for tokEnd > tokStart && strings.IndexByte("\"'`)]", s[tokEnd-1]) >= 0 {
					tokEnd--
				}
			}
			if tokStart < tokEnd && isProseSecretToken(s[tokStart:tokEnd]) {
				candidates = append(candidates, credentialCandidate{tokStart, tokEnd, "labelled"})
				break
			}
			if sentenceEnd {
				break
			}
		}
	}
	accepted := []cardEdit{}
	for _, c := range candidates {
		overlaps := false
		for _, a := range accepted {
			if c.start < a.end && c.end > a.start {
				overlaps = true
				break
			}
		}
		if !overlaps {
			accepted = append(accepted, cardEdit{c.start, c.end, credentialMarker(c.kind, s[c.start:c.end])})
		}
	}
	if conversationOnly {
		accepted = append(accepted, textTaxIDEdits(s, accepted)...)
	}
	sort.Slice(accepted, func(i, j int) bool { return accepted[i].start < accepted[j].start })
	return accepted
}

// credentialEdits returns spans in s; JSON lexemes outside them are untouched.
func credentialEdits(s string) []cardEdit {
	return credentialEditsFor(s, true)
}

func credentialEditsFor(s string, conversationOnly bool) []cardEdit {
	tokens, valid := cardJSONTokens(s)
	if !valid {
		return credentialTextEdits(s, conversationOnly)
	}
	edits := []cardEdit{}
	taxIDFields := map[[2]int]bool{}
	for i, token := range tokens {
		raw := s[token[0]:token[1]]
		if !strings.HasPrefix(raw, `"`) {
			if conversationOnly && len(raw) == 9 && digitRunEnd(raw, 0) == 9 {
				taxIDFields[[2]int{token[0], token[1]}] = false
			}
			continue
		}
		var decoded string
		_ = json.Unmarshal([]byte(raw), &decoded)
		inner := credentialEditsFor(decoded, conversationOnly)
		var key string
		keyed := i >= 2 && s[tokens[i-1][0]:tokens[i-1][1]] == ":" && strings.HasPrefix(s[tokens[i-2][0]:tokens[i-2][1]], `"`)
		if keyed {
			_ = json.Unmarshal([]byte(s[tokens[i-2][0]:tokens[i-2][1]]), &key)
		}
		if conversationOnly && len(inner) > 0 && keyed && taxIDDashedOnly.MatchString(decoded) && taxIDOtherDashed.MatchString(runesBefore(key, len(key), 64)) {
			inner = nil // its key names it; a tax label beside the field still counts below
		}
		if len(inner) == 0 && keyed {
			if len(key) <= credentialIdentifierWalk && credentialLabelKey.MatchString(key) && !credentialNotSecretLabel(key) &&
				!strings.ContainsAny(decoded, " \t\n\r\f\v") && credentialSecretValue(decoded) {
				kind := "secret"
				if strings.Contains(strings.ToLower(key), "pass") {
					kind = "password"
				}
				inner = []cardEdit{{0, len(decoded), credentialMarker(kind, decoded)}}
			}
		}
		if len(inner) > 0 {
			bounds := cardJSONStringBounds(raw)
			for _, e := range inner {
				encoded, err := json.Marshal(e.replacement)
				if err != nil || len(encoded) < 2 {
					continue // unreachable: a string always marshals
				}
				edits = append(edits, cardEdit{token[0] + bounds[e.start], token[0] + bounds[e.end], string(encoded[1 : len(encoded)-1])})
			}
		} else if conversationOnly && taxIDField(raw) {
			taxIDFields[[2]int{token[0] + 1, token[1] - 1}] = true
		}
	}
	if conversationOnly {
		if found := fieldTaxIDEdits(s, edits, taxIDFields); len(found) > 0 {
			edits = append(edits, found...)
			sort.Slice(edits, func(i, j int) bool { return edits[i].start < edits[j].start })
		}
	}
	return edits
}

// ContainsSecret reports whether s holds a credential or a card number, by the
// same rules that redact stored conversations.
func ContainsSecret(s string) bool {
	return len(withCredentials(s, cardRedactionEdits(s, false))) > 0
}

// withCredentials composes card edits with credential edits: a credential owns
// its whole span, so overlapping card edits are dropped.
func withCredentials(s string, cards []cardEdit) []cardEdit {
	credentials := credentialEdits(s)
	edits := append([]cardEdit{}, credentials...)
	for _, card := range cards {
		overlaps := false
		for _, c := range credentials {
			if card.start < c.end && card.end > c.start {
				overlaps = true
				break
			}
		}
		if !overlaps {
			edits = append(edits, card)
		}
	}
	sort.Slice(edits, func(i, j int) bool { return edits[i].start < edits[j].start })
	return edits
}

// CredentialKinds names the credentials s holds ("password", "github_token",
// "url_password", ...), once each and never the values. Conversation-only kinds
// (US tax IDs and 1Password share links, conversation_redaction.go) are
// excluded so non-conversation callers such as internal/screenguard keep only
// the credential rules.
func CredentialKinds(s string) []string {
	kinds := []string{}
	seen := map[string]bool{}
	for _, edit := range credentialEditsFor(s, false) {
		kind, _, _ := strings.Cut(strings.TrimSuffix(strings.TrimPrefix(edit.replacement, "[REDACTED:"), "]"), ":")
		if !seen[kind] {
			seen[kind] = true
			kinds = append(kinds, kind)
		}
	}
	return kinds
}
