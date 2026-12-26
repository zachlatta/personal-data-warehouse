package redaction

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Mirrors distinct_corpus in tests/credential_redaction_properties.py:
// Intelligence V2 and PDW approval credentials minted in their real formats
// from fixed-seed LCG bytes at test time (no value is stored), placed in each
// shared context. Both languages must produce the same masked bytes.
var distinctCredentialKinds = [][2]string{
	{"irt_", "intelligence_run_token"}, {"igt_", "intelligence_gateway_token"},
	{"isql_", "intelligence_sql_token"}, {"iapt_", "intelligence_agent_token"},
	{"iaptc_", "intelligence_agent_claim"},
	{"pdwat_", "pdw_approval_token"}, {"pdwac_", "pdw_approval_claim"},
}

type distinctCredentialItem struct {
	input, secret, kind string
	masked              bool
}

func (f credentialFixture) distinctCorpus() []distinctCredentialItem {
	config := f.Distinct
	state := config.Seed
	// The high bits: an LCG's low byte repeats every 256 steps.
	rand := func(n int) int { state = 1664525*state + 1013904223; return int((state >> 16) % uint32(n)) }
	randomBytes := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rand(256))
		}
		return b
	}
	type context struct {
		template string
		masked   bool
	}
	contexts := []context{}
	for _, c := range config.Masked {
		contexts = append(contexts, context{c, true})
	}
	for _, c := range config.Lookalike {
		contexts = append(contexts, context{c, false})
	}
	items := []distinctCredentialItem{}
	for i := 0; i < config.Count; i++ {
		k := distinctCredentialKinds[rand(len(distinctCredentialKinds))]
		var credential, secret string
		if strings.HasPrefix(k[0], "pdwa") {
			public := strings.ToLower(base32.StdEncoding.EncodeToString(randomBytes(10)))
			secret = hex.EncodeToString(randomBytes(32))
			credential = k[0] + public + "_" + secret
		} else {
			credential = k[0] + base64.RawURLEncoding.EncodeToString(randomBytes(32))
			secret = credential
		}
		c := contexts[rand(len(contexts))]
		items = append(items, distinctCredentialItem{strings.ReplaceAll(c.template, "{t}", credential), secret, k[1], c.masked})
	}
	return items
}

func TestGeneratedDistinctCredentialsMaskInPlaceIdenticallyToPython(t *testing.T) {
	t.Parallel()
	fixture := loadCredentialFixture(t)
	items := fixture.distinctCorpus()
	maskedKinds, lookalikeKinds, secrets := map[string]bool{}, map[string]bool{}, map[string]bool{}
	digest := sha256.New()
	for i, item := range items {
		secrets[item.secret] = true
		cleaned := redactCredentials(item.input)
		digest.Write([]byte(cleaned))
		digest.Write([]byte{0})
		if item.masked {
			maskedKinds[item.kind] = true
			if strings.Contains(cleaned, item.secret) || !strings.Contains(cleaned, credentialMarker(item.kind, item.secret)) {
				t.Errorf("item %d (%s) was not masked in place", i, item.kind)
			}
			if credentialCount(item.input) != 1 || redactCredentials(cleaned) != cleaned {
				t.Errorf("item %d (%s): count or idempotence differs", i, item.kind)
			}
		} else {
			lookalikeKinds[item.kind] = true
			if cleaned != item.input {
				t.Errorf("item %d (%s): a lookalike was changed", i, item.kind)
			}
		}
	}
	if len(secrets) != len(items) || len(maskedKinds) != len(distinctCredentialKinds) || len(lookalikeKinds) != len(distinctCredentialKinds) {
		t.Fatalf("corpus covers %d masked and %d lookalike kinds", len(maskedKinds), len(lookalikeKinds))
	}
	if got := hex.EncodeToString(digest.Sum(nil)); got != fixture.Distinct.RedactedSHA256 {
		t.Fatalf("masked digest %s differs from the Python digest", got)
	}
}

func TestGeneratedCredentialsMaskTheSameInsideOneLongInput(t *testing.T) {
	t.Parallel()
	values, cleaned := []string{}, []string{}
	for _, item := range loadCredentialFixture(t).distinctCorpus() {
		values = append(values, item.input)
		cleaned = append(cleaned, redactCredentials(item.input))
	}
	if redactCredentials(strings.Join(values, " ")) != strings.Join(cleaned, " ") {
		t.Fatal("one long input masked differently from its parts")
	}
	var many, manyCleaned []string
	for i := 0; i < 20; i++ {
		many = append(many, values...)
		manyCleaned = append(manyCleaned, cleaned...)
	}
	if redactCredentials(strings.Join(many, "\n")) != strings.Join(manyCleaned, "\n") {
		t.Fatal("a long multi-line input masked differently from its parts")
	}
}

func TestV2PrefixesInsideLongEncodedPayloadsStay(t *testing.T) {
	// One URL-safe base64 run dense with prefixes, and space-separated runs
	// one character too long: neither is a complete credential.
	unit := "Qx9-irt_" + strings.Repeat("aB3_", 11) + "igt_isql_iaptc_pdwat_" + "abcdefghijklmnop_" + strings.Repeat("0a", 32)
	blob := strings.Repeat(unit, 500)
	spaced := make([]string, 2000)
	for i := range spaced {
		spaced[i] = "irt_" + strings.Repeat("aB3_", 11)
	}
	quoted, err := json.Marshal(map[string]string{"tool_result": blob})
	if err != nil {
		t.Fatal(err)
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	started := cpuTime(t)
	for _, value := range []string{blob, string(quoted), strings.Join(spaced, " "), "payload=" + blob} {
		if redactCredentials(value) != value {
			t.Fatal("an encoded payload was changed")
		}
	}
	if used := cpuTime(t) - started; used > 3*time.Second {
		t.Fatalf("used %s of processor time", used)
	}
}

// Mirrors test_only_an_approval_stub_with_its_own_marker_survives_a_second_pass.
func TestOnlyAnApprovalStubWithItsOwnMarkerSurvivesASecondPass(t *testing.T) {
	t.Parallel()
	stub := "pdw" + "at_" + "fakeidfakeid2345" + "_"
	claimStub := "pdw" + "ac_" + "fakeidfakeid2345" + "_"
	own := credentialMarker("pdw_approval_token", "x")
	kept := map[string]string{"token own marker": stub + own, "claim own marker": claimStub + credentialMarker("pdw_approval_claim", "x")}
	masked := map[string]string{
		"claim marker on token stub": stub + credentialMarker("pdw_approval_claim", "x"),
		"unrelated marker":           stub + credentialMarker("secret", "x"), "marker opening": stub + "[REDACTED:",
		"malformed marker": stub + own[:len(own)-2] + "]", "stub in a longer value": "z" + stub + own,
	}
	for _, label := range []string{"Authorization: Bearer ", "token=", "password: "} {
		for name, tail := range kept {
			if credentialCount(label+tail) != 0 || redactCredentials(label+tail) != label+tail {
				t.Errorf("%q %s: a kept stub was masked", label, name)
			}
		}
		for name, tail := range masked {
			value := label + tail
			cleaned := redactCredentials(value)
			if credentialCount(value) != 1 || redactCredentials(cleaned) != cleaned {
				t.Errorf("%q %s: not masked once", label, name)
			}
		}
	}
}

// The compressed upload boundary: generated credentials inside tool results
// are stored with markers only, and lookalikes keep their bytes.
func TestConversationBatchMasksGeneratedDistinctCredentials(t *testing.T) {
	t.Parallel()
	items := loadCredentialFixture(t).distinctCorpus()
	lines, wants := []string{}, []string{}
	for _, item := range items {
		content := testJSONQuote(item.input)
		lines = append(lines, `{"type":"user","message":{"content":[{"type":"tool_result","content":`+content+`}]}}`)
		wants = append(wants, `{"type":"user","message":{"content":[{"type":"tool_result","content":`+testJSONQuote(redactCredentials(item.input))+`}]}}`)
	}
	batch, err := ConversationBatch(conversationTestBatch(strings.Join(lines, "\n")), 1<<22)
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
		t.Fatal("batch was not masked to the expected markers")
	}
	for i, item := range items {
		if item.masked && bytes.Contains(raw, []byte(item.secret)) {
			t.Fatalf("item %d (%s) survived the batch", i, item.kind)
		}
	}
}
