package redaction

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// Mirrors tests/credential_redaction_properties.py: the same fixture, LCG,
// wrappers and order build the same corpus, pinned by corpus_sha256.
type credentialFixture struct {
	Secrets map[string][]string
	Cases   []struct {
		Name     string
		Input    string
		Expected *string
	}
	Property struct {
		Seed         uint32
		Prefixes     []string
		Suffixes     []string
		Wrappers     []string
		Iterations   int
		CorpusSHA256 string `json:"corpus_sha256"`
	}
	Conversation struct {
		Seed           uint32
		Count          int
		MaxPieces      int `json:"max_pieces"`
		Shapes         map[string]string
		Pieces         []string
		Wrappers       []string
		RedactedSHA256 string `json:"redacted_sha256"`
	}
	WideGaps struct {
		Seed   uint32
		Gaps   orderedGaps
		Stay   orderedGaps
		Masked []string
		Alone  []string
	} `json:"wide_gaps"`
	Distinct struct {
		Seed           uint32
		Count          int
		Masked         []string
		Lookalike      []string
		RedactedSHA256 string `json:"redacted_sha256"`
	}
}

// orderedGaps keeps the fixture's order, which the generated digits follow.
type orderedGaps []struct{ name, text string }

func (g *orderedGaps) UnmarshalJSON(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if _, err := decoder.Token(); err != nil {
		return err
	}
	for decoder.More() {
		name, err := decoder.Token()
		if err != nil {
			return err
		}
		var units [][2]any
		if err := decoder.Decode(&units); err != nil {
			return err
		}
		text := ""
		for _, unit := range units {
			separator, isText := unit[0].(string)
			count, isNumber := unit[1].(float64)
			if !isText || !isNumber {
				return fmt.Errorf("gap %v is not [separator, count]", name)
			}
			text += strings.Repeat(separator, int(count))
		}
		*g = append(*g, struct{ name, text string }{fmt.Sprint(name), text})
	}
	return nil
}

var credentialTemplate = regexp.MustCompile(`<<(?:mask:([a-z_]+):)?([a-z0-9]+)>>`)
var testCredentialMarker = regexp.MustCompile(`\[REDACTED:(?:[a-z_]+:[0-9a-f]{6}|us_tax_id)\]`)
var testConversationPiece = regexp.MustCompile(`\{(n|s)(?::([a-z]+))?\}`)

func loadCredentialFixture(t *testing.T) credentialFixture {
	t.Helper()
	data, err := os.ReadFile("../../../tests/fixtures/credential_redaction_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture credentialFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func (f credentialFixture) expand(template string) string {
	return credentialTemplate.ReplaceAllStringFunc(template, func(m string) string {
		parts := credentialTemplate.FindStringSubmatch(m)
		value := strings.Join(f.Secrets[parts[2]], "")
		if parts[1] == "" {
			return value
		}
		if parts[1] == "us_tax_id" {
			return "[REDACTED:us_tax_id]"
		}
		sum := sha256.Sum256([]byte(value))
		return "[REDACTED:" + parts[1] + ":" + hex.EncodeToString(sum[:])[:6] + "]"
	})
}

func testJSONQuoteRune(c rune) string {
	switch {
	case c == '\\':
		return `\\`
	case c == '"':
		return `\"`
	case c == '\n':
		return `\n`
	case c == '\t':
		return `\t`
	case c == '\r':
		return `\r`
	case c < 0x20:
		return fmt.Sprintf(`\u%04x`, c)
	}
	return string(c)
}

func testJSONQuote(s string) string {
	var out strings.Builder
	out.WriteByte('"')
	for _, c := range s {
		out.WriteString(testJSONQuoteRune(c))
	}
	out.WriteByte('"')
	return out.String()
}

func testEscapeLetters(s string, keepMarkers bool) string {
	var out strings.Builder
	spans := [][]int{}
	if keepMarkers {
		spans = testCredentialMarker.FindAllStringIndex(s, -1)
	}
	spans = append(spans, []int{len(s), len(s)})
	cursor := 0
	for _, span := range spans {
		for _, c := range s[cursor:span[0]] {
			if c < 0x80 && (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
				fmt.Fprintf(&out, `\u%04x`, c)
			} else {
				out.WriteString(testJSONQuoteRune(c))
			}
		}
		out.WriteString(s[span[0]:span[1]])
		cursor = span[1]
	}
	return out.String()
}

func testCredentialWrap(kind, text string, expected bool) string {
	switch kind {
	case "plain":
		return text
	case "json_text":
		return `{"type":"tool_result","text":` + testJSONQuote(text) + `}`
	case "nested_json":
		return `{"message":` + testJSONQuote(testCredentialWrap("json_text", text, expected)) + `}`
	case "escaped_json":
		return `{"text":"` + testEscapeLetters(text, expected) + `"}`
	}
	panic(kind)
}

func credentialCount(s string) int { return len(credentialEdits(s)) }

func redactCredentials(s string) string { return applyCardEdits(s, credentialEdits(s)) }

type credentialCorpusItem struct{ name, input, expected string }

func (f credentialFixture) corpus() []credentialCorpusItem {
	config := f.Property
	state := config.Seed
	rand := func(n int) int { state = 1664525*state + 1013904223; return int(state % uint32(n)) }
	items := []credentialCorpusItem{}
	for _, c := range f.Cases {
		raw := f.expand(c.Input)
		want := raw
		if c.Expected != nil {
			want = f.expand(*c.Expected)
		}
		for _, kind := range config.Wrappers {
			if kind == "escaped_json" && strings.Contains(raw, "[REDACTED") {
				continue
			}
			for i := 0; i < config.Iterations; i++ {
				prefix := config.Prefixes[rand(len(config.Prefixes))]
				suffix := config.Suffixes[rand(len(config.Suffixes))]
				items = append(items, credentialCorpusItem{c.Name,
					testCredentialWrap(kind, prefix+raw+suffix, false),
					testCredentialWrap(kind, prefix+want+suffix, true)})
			}
		}
	}
	return items
}

// Mirrors conversation_corpus() in tests/credential_redaction_properties.py.
func (f credentialFixture) conversationCorpus() []string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-"
	config := f.Conversation
	state := config.Seed
	rand := func(n int) int {
		state = 1664525*state + 1013904223
		return int((state >> 16) % uint32(n))
	}
	digit := func() byte { return byte('0' + rand(10)) }
	items := []string{}
	for range config.Count {
		parts := []string{}
		for range 1 + rand(config.MaxPieces) {
			piece := config.Pieces[rand(len(config.Pieces))]
			parts = append(parts, testConversationPiece.ReplaceAllStringFunc(piece, func(m string) string {
				match := testConversationPiece.FindStringSubmatch(m)
				var out strings.Builder
				if match[1] == "s" {
					for range 43 {
						out.WriteByte(alphabet[rand(64)])
					}
					return out.String()
				}
				for _, c := range config.Shapes[match[2]] {
					if c == 'd' {
						out.WriteByte(digit())
					} else {
						out.WriteRune(c)
					}
				}
				return out.String()
			}))
		}
		text := strings.Join(parts, "")
		switch config.Wrappers[rand(len(config.Wrappers))] {
		case "json_text":
			text = `{"type":"tool_result","text":` + testJSONQuote(text) + `}`
		case "field":
			number := make([]byte, 9)
			for i := range number {
				number[i] = digit()
			}
			quoted := "1" + string(number[1:])
			if rand(2) == 1 {
				quoted = testJSONQuote(string(number))
			}
			text = `{"label":` + testJSONQuote(text) + `,"value":` + quoted + `}`
		case "list":
			quoted := []string{}
			for _, part := range parts {
				quoted = append(quoted, testJSONQuote(part))
			}
			text = "[" + strings.Join(quoted, ",") + "]"
		}
		items = append(items, text)
	}
	return items
}

func TestGeneratedConversationTextMasksIdenticallyToPythonAndOnlyOnce(t *testing.T) {
	t.Parallel()
	fixture := loadCredentialFixture(t)
	corpus := fixture.conversationCorpus()
	masked := make([]string, len(corpus))
	checks := newPropertyChecks()
	for i, value := range corpus {
		checks.add(func() error {
			cleaned := redactCredentials(value)
			masked[i] = cleaned
			if redactCredentials(cleaned) != cleaned {
				return fmt.Errorf("%d: not idempotent", i)
			}
			if both := redactCardText(value, false); redactCardText(both, false) != both {
				return fmt.Errorf("%d: not idempotent with cards", i)
			}
			return nil
		})
	}
	checks.wait(t)
	digest := sha256.New()
	for _, cleaned := range masked {
		digest.Write([]byte(cleaned))
		digest.Write([]byte{0})
	}
	if got := hex.EncodeToString(digest.Sum(nil)); got != fixture.Conversation.RedactedSHA256 {
		t.Fatalf("masked text digest %s differs from the shared fixture", got)
	}
}

// Mirrors wide_gap_corpus() in tests/credential_redaction_properties.py.
func (f credentialFixture) wideGapCorpus() []credentialCorpusItem {
	config := f.WideGaps
	state := config.Seed
	digits := func(n int) string {
		out := make([]byte, n)
		for i := range out {
			state = 1664525*state + 1013904223
			out[i] = byte('1' + (state>>16)%5)
		}
		return string(out)
	}
	items := []credentialCorpusItem{}
	for kind, gaps := range []orderedGaps{config.Gaps, config.Stay} {
		for _, first := range gaps {
			for _, second := range config.Gaps {
				for i, context := range slices.Concat(config.Masked, config.Alone) {
					number := digits(3) + first.text + digits(2) + second.text + digits(4)
					input := strings.ReplaceAll(context, "{n}", number)
					expected := input
					if kind == 0 && i < len(config.Masked) {
						expected = strings.ReplaceAll(context, "{n}", taxIDMarker)
					}
					items = append(items, credentialCorpusItem{first.name + " / " + second.name + ": " + context, input, expected})
				}
			}
		}
	}
	return items
}

func TestDigitGroupsFarApartNeedALabelAndNothingElse(t *testing.T) {
	t.Parallel()
	masked := 0
	checks := newPropertyChecks()
	for _, item := range loadCredentialFixture(t).wideGapCorpus() {
		value, expected := item.input, item.expected
		for range 3 {
			// Each check keeps its own pair: the loop wraps value and expected again.
			input, want := value, expected
			checks.add(func() error {
				if got := redactCredentials(input); got != want {
					return fmt.Errorf("%s: got %q want %q", item.name, got, want)
				}
				if redactCredentials(want) != want {
					return fmt.Errorf("%s: not idempotent", item.name)
				}
				return nil
			})
			if value != expected {
				masked++
			}
			value, expected = `{"text":`+testJSONQuote(value)+`}`, `{"text":`+testJSONQuote(expected)+`}`
		}
	}
	checks.wait(t)
	if masked < 5000 {
		t.Fatalf("only %d masked", masked)
	}
}

func TestAFieldHoldingOnlyANumberFarApartIsNamedByItsKey(t *testing.T) {
	t.Parallel()
	for _, gap := range loadCredentialFixture(t).WideGaps.Gaps {
		number := testJSONQuote("512" + gap.text + "34" + gap.text + "5678")
		if got := redactCredentials(`{"ssn":` + number + `}`); got != `{"ssn":"`+taxIDMarker+`"}` {
			t.Errorf("%s: got %q", gap.name, got)
		}
		if other := `{"total":` + number + `}`; redactCredentials(other) != other {
			t.Errorf("%s: masked without a label", gap.name)
		}
	}
}

// cpuTime is the processor time the test's own thread has used; the caller holds
// the thread with runtime.LockOSThread. Unlike the clock it stands still while a
// busy machine runs something else, and unlike the time of the whole process it
// leaves out the tests that run beside this one.
func cpuTime(t *testing.T) time.Duration {
	t.Helper()
	var used unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_THREAD_CPUTIME_ID, &used); err != nil {
		t.Fatal(err)
	}
	return time.Duration(used.Nano())
}

// The mirror of WORST_CASES in tests/test_credential_redaction.py.
func TestLongRunsOfSeparatorsAndDigitsAreLinear(t *testing.T) {
	gap := strings.Repeat(" ", 199)
	for name, build := range map[string]func(n int) string{
		"spaces":                          func(n int) string { return "512" + strings.Repeat(" ", n) },
		"a group, then spaces":            func(n int) string { return "512 34" + strings.Repeat(" ", n) + "x" },
		"groups between long gaps":        func(n int) string { return strings.Repeat("512"+gap, n/202) },
		"two groups between long gaps":    func(n int) string { return strings.Repeat("512"+gap+"34"+gap, n/403) },
		"single digits between long gaps": func(n int) string { return strings.Repeat("5"+gap, n/200) },
		"single digits":                   func(n int) string { return strings.Repeat("5 ", n/2) },
		"one digit run":                   func(n int) string { return strings.Repeat("5", n) },
		"numbers under a label":           func(n int) string { return strings.Repeat("512   34   5678 ", n/16) },
		"line breaks":                     func(n int) string { return "512" + strings.Repeat("\n", n) + "34" },
		"encoded spaces":                  func(n int) string { return "512" + strings.Repeat("%20", n/3) },
		"encoded twice":                   func(n int) string { return "512" + strings.Repeat("%2520", n/5) + "34" },
		"encoded percent signs":           func(n int) string { return "512" + strings.Repeat("%25", n/3) },
		"encoded no-break spaces":         func(n int) string { return "512" + strings.Repeat("%C2%A0", n/6) + "x" },
		"escaped spaces":                  func(n int) string { return "512" + strings.Repeat(`\u0020`, n/6) },
		"escaped tabs":                    func(n int) string { return "512" + strings.Repeat(`\t`, n/2) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			seconds := func(n int) float64 {
				value, best := "SSN "+build(n), math.Inf(1)
				for range 3 {
					started := cpuTime(t)
					textTaxIDEdits(value, nil)
					best = min(best, (cpuTime(t) - started).Seconds())
				}
				return best
			}
			small, large := seconds(40_000), seconds(320_000)
			// Eight times the text: about 8 times the work, 64 if any part were quadratic.
			if large > 1 || large > 24*max(small, 0.004) {
				t.Errorf("%s: %.4fs, then %.4fs for eight times the text", name, small, large)
			}
		})
	}
}

func TestJSONFieldsHoldingOnlyATaxID(t *testing.T) {
	t.Parallel()
	fixture := loadCredentialFixture(t)
	number := fixture.expand("<<taxrun>>")
	for value, want := range map[string]string{
		`{"ssn":` + number + `,"n":1}`:                                         `{"ssn":"[REDACTED:us_tax_id]","n":1}`,
		`{"body":"{\"ssn\": ` + number + `}"}`:                                 `{"body":"{\"ssn\": \"[REDACTED:us_tax_id]\"}"}`,
		`[{"element":"Social security number field","text":"` + number + `"}]`: `[{"element":"Social security number field","text":"[REDACTED:us_tax_id]"}]`,
		`{"text":"about SSN rules","duration":{"nanos":` + number + `}}`:       `{"text":"about SSN rules","duration":{"nanos":` + number + `}}`,
		`{"ssn":null,"routing_number":"` + number + `"}`:                       `{"ssn":null,"routing_number":"` + number + `"}`,
	} {
		got := redactCredentials(value)
		if got != want || !json.Valid([]byte(got)) || redactCredentials(got) != got {
			t.Errorf("got %q want %q", got, want)
		}
	}
}

func TestCredentialCorpusMatchesThePythonCorpus(t *testing.T) {
	t.Parallel()
	fixture := loadCredentialFixture(t)
	digest := sha256.New()
	for _, item := range fixture.corpus() {
		digest.Write([]byte(item.input))
		digest.Write([]byte{0})
	}
	if got := hex.EncodeToString(digest.Sum(nil)); got != fixture.Property.CorpusSHA256 {
		t.Fatalf("corpus digest %s differs from the shared fixture", got)
	}
}

func TestEachCredentialShapeMasksOnlyTheSecret(t *testing.T) {
	t.Parallel()
	fixture := loadCredentialFixture(t)
	for _, c := range fixture.Cases {
		value := fixture.expand(c.Input)
		want := value
		if c.Expected != nil {
			want = fixture.expand(*c.Expected)
		}
		if got := redactCredentials(value); got != want {
			t.Errorf("%s: got %q", c.Name, got)
		}
		added := len(testCredentialMarker.FindAllString(want, -1)) - len(testCredentialMarker.FindAllString(value, -1))
		if n := credentialCount(value); n != added {
			t.Errorf("%s: counted %d, masked %d", c.Name, n, added)
		}
		if credentialCount(want) != 0 || redactCredentials(want) != want {
			t.Errorf("%s: masking is not idempotent", c.Name)
		}
	}
}

func TestGeneratedCredentialWrappersMaskIdentically(t *testing.T) {
	t.Parallel()
	checks := newPropertyChecks()
	for _, item := range loadCredentialFixture(t).corpus() {
		checks.add(func() error {
			if got := redactCredentials(item.input); got != item.expected {
				return fmt.Errorf("%s: got %q want %q", item.name, got, item.expected)
			}
			if redactCredentials(item.expected) != item.expected {
				return fmt.Errorf("%s: not idempotent", item.name)
			}
			return nil
		})
	}
	checks.wait(t)
}

func TestCardAndCredentialBoundariesCompose(t *testing.T) {
	t.Parallel()
	fixture := loadCredentialFixture(t)
	slack := fixture.expand("<<slack>>")
	value := `{"text":"card: 4111111111111111 CVV: 987 ` + slack + `"}`
	cleaned := redactCardText(value, false)
	if !strings.Contains(cleaned, "[card ****1111]") || !strings.Contains(cleaned, "[redacted]") ||
		strings.Contains(cleaned, slack) || !strings.Contains(cleaned, fixture.expand("<<mask:slack_token:slack>>")) {
		t.Fatal(cleaned)
	}
	if redactCardText("password=Pw4111111111111111x", true) == "password=Pw4111111111111111x" ||
		strings.Contains(redactCardText("password=Pw4111111111111111x", true), "[card") {
		t.Fatal("a credential must own its digits")
	}
}

// The upload boundary: every fixture shape inside a JSONL batch is stored
// with markers only.
func TestConversationBatchMasksEveryCredentialShape(t *testing.T) {
	t.Parallel()
	fixture := loadCredentialFixture(t)
	lines := []string{}
	wants := []string{}
	for _, c := range fixture.Cases {
		if c.Expected == nil {
			continue
		}
		lines = append(lines, `{"type":"user","message":{"content":`+testJSONQuote(fixture.expand(c.Input))+`}}`)
		wants = append(wants, `{"type":"user","message":{"content":`+testJSONQuote(fixture.expand(*c.Expected))+`}}`)
	}
	batch, err := ConversationBatch(conversationTestBatch(strings.Join(lines, "\n")), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	r, err := gzip.NewReader(bytes.NewReader(batch))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != strings.Join(wants, "\n") {
		t.Fatalf("batch was not masked to the expected markers")
	}
	for name := range fixture.Secrets {
		secret := strings.Join(fixture.Secrets[name], "")
		if name != "awsid" && name != "pemhead" && name != "pemfoot" && bytes.Contains(raw, []byte(secret)) {
			t.Fatalf("secret %s survived the batch", name)
		}
	}
}
