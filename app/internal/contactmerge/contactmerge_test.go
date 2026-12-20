package contactmerge

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

// Every card here is synthetic: example.com addresses, 555-01xx numbers.
const (
	keepID  = "00000000-0000-4000-8000-000000000001:ABPerson"
	otherID = "00000000-0000-4000-8000-000000000002:ABPerson"
	thirdID = "00000000-0000-4000-8000-000000000003:ABPerson"
)

func card(id, given, family string, emails, phones []string) Card {
	return Card{ID: id, Scalars: map[string]string{"given_name": given, "family_name": family}, Emails: emails, Phones: phones}
}

func TestAMatchingNameAloneIsNotEvidence(t *testing.T) {
	keep := card(keepID, "Test", "Person", []string{"test.person@example.com"}, nil)
	other := card(otherID, "Test", "Person", []string{"someone.else@example.com"}, []string{"+1 802 555 0101"})
	check := Evaluate(keep, []Card{other}, nil, nil)
	if check.OK() || len(check.Problems) != 1 || !strings.Contains(check.Problems[0], "matching name is not evidence") ||
		!strings.Contains(check.Problems[0], otherID) {
		t.Fatalf("check = %+v", check)
	}
}

func TestASharedEmailOrPhoneIsEvidenceWhateverItsSpelling(t *testing.T) {
	keep := card(keepID, "Test", "Person", []string{"Test.Person@Example.com"}, []string{"(802) 555-0100"})
	other := card(otherID, "T", "Person", []string{" test.person@example.com"}, []string{"+18025550100"})
	check := Evaluate(keep, []Card{other}, nil, nil)
	if !check.OK() {
		t.Fatalf("problems = %v", check.Problems)
	}
	shared := check.Cards[0].Shared
	if !reflect.DeepEqual(shared.Emails, []string{"test.person@example.com"}) || !reflect.DeepEqual(shared.Phones, []string{"+18025550100"}) {
		t.Fatalf("shared = %+v", shared)
	}
}

// TestPhoneKeyCases pins the subscriber key. A key under MinPhoneDigits is ""
// because a short code is never evidence. Synthetic 555 and documentation
// numbers only.
func TestPhoneKeyCases(t *testing.T) {
	for _, c := range []struct{ name, input, want string }{
		{"formatted_us", "+1 (555) 555-0100", "15555550100"},
		{"bare_ten_digits_is_nanp", "5555550100", "15555550100"},
		{"formatted_ten_digits_is_nanp", "(555) 555-0100", "15555550100"},
		{"uri_with_plus", "tel:+15555550100", "15555550100"},
		{"international_twelve_digits", "+447700900123", "447700900123"},
		{"explicit_international_ten_digits", "+4930123456", "4930123456"},
		{"explicit_international_ten_digits_formatted", "+49 30 123456", "4930123456"},
		{"semicolon_extension", "(555) 555-0100;123", "15555550100"},
		{"comma_pause", "5555550100,123", "15555550100"},
		{"conference_dial_string", "(555) 555-0100,,,1,1,5555550199#,1", "15555550100"},
		{"eleven_digits_with_dial_string", "15555550100,,,5555550199#,1", "15555550100"},
		{"hash_suffix", "+1 555 555 0100 #12", "15555550100"},
		{"star_suffix", "555-555-0100*9", "15555550100"},
		{"ext_word", "555.555.0100 ext. 12", "15555550100"},
		{"ext_upper", "555-555-0100 EXT 12", "15555550100"},
		{"x_extension", "555-555-0100 x12", "15555550100"},
		{"pause_p", "5555550100p123", "15555550100"},
		{"wait_w", "5555550100W123", "15555550100"},
		{"international_with_extension", "+44 7700 900123 ext 4", "447700900123"},
		{"short_code", "72975", ""},
		{"star_short_code", "*86", ""},
		{"no_digits", "Test", ""},
	} {
		if got := PhoneKey(c.input); got != c.want {
			t.Errorf("%s: PhoneKey(%q) = %q, want %q", c.name, c.input, got, c.want)
		}
	}
}

// TestPhoneKeyIsTheContactPointsKeyWithShortCodesDropped runs the shared
// fixture marts_contacts.contact_points and warehouse.ContactPhoneKey are held
// to: PhoneKey gives the view's key, except that a key under MinPhoneDigits is
// never evidence.
func TestPhoneKeyIsTheContactPointsKeyWithShortCodesDropped(t *testing.T) {
	data, err := os.ReadFile("../../../tests/fixtures/contact_phone_keys.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Cases []struct {
			Name     string
			Input    string
			Expected string
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.Cases) == 0 {
		t.Fatalf("invalid shared fixture: %v", err)
	}
	for _, c := range fixture.Cases {
		want := c.Expected
		if len(want) < MinPhoneDigits {
			want = ""
		}
		if got := PhoneKey(c.Input); got != want {
			t.Errorf("%s: PhoneKey(%q) = %q, want %q", c.Name, c.Input, got, want)
		}
	}
}

func TestPhonesInDifferentCountriesWithTheSameLastTenDigitsAreNotEvidence(t *testing.T) {
	// The last ten digits of both are 7700900123; the full numbers are an Ofcom
	// drama mobile and a North American number no exchange can hold (0xx).
	keep := card(keepID, "Test", "Person", nil, []string{"+44 7700 900123"})
	other := card(otherID, "Test", "Person", nil, []string{"+1 770 090 0123"})
	if PhoneKey("+44 7700 900123") == PhoneKey("+1 770 090 0123") {
		t.Fatal("different explicit country codes must give different keys")
	}
	check := Evaluate(keep, []Card{other}, nil, nil)
	if check.OK() || !strings.Contains(check.Problems[0], "matching name is not evidence") {
		t.Fatalf("problems = %v", check.Problems)
	}
	// The same North American number, written with and without its +1, is.
	same := card(otherID, "Test", "Person", nil, []string{"(770) 090-0123"})
	if check := Evaluate(card(keepID, "Test", "Person", nil, []string{"+1 770 090 0123"}), []Card{same}, nil, nil); !check.OK() {
		t.Fatalf("problems = %v", check.Problems)
	}
	// A number recorded at proposal time must still match in full at execution.
	recorded := map[string]Evidence{otherID: {CardID: otherID, Phones: []string{"+1 770 090 0123"}}}
	changed := card(otherID, "Test", "Person", []string{"test.person@example.com"}, []string{"+44 7700 900123"})
	keepBoth := card(keepID, "Test", "Person", []string{"test.person@example.com"}, []string{"+44 7700 900123"})
	if check := Evaluate(keepBoth, []Card{changed}, nil, recorded); check.OK() || !strings.Contains(check.Problems[0], "phone +1 770 090 0123") {
		t.Fatalf("problems = %v", check.Problems)
	}
}

func TestPostDialDigitsAreNeverAnotherSubscribersNumber(t *testing.T) {
	// The kept card dials a conference bridge whose access code is another
	// person's number; that person's card must not match it.
	keep := card(keepID, "Test", "Person", nil, []string{"+1 802 555 0100,,8025550199#"})
	other := card(otherID, "Test", "Person", nil, []string{"802-555-0199"})
	if check := Evaluate(keep, []Card{other}, nil, nil); check.OK() {
		t.Fatal("digits after a pause are not part of the number")
	}
	for _, spelling := range []string{"802-555-0100 x0199", "802.555.0100 ext. 0199", "(802) 555-0100;0199", "8025550100p0199", "8025550100w0199", "+1 802 555 0100 #0199", "802-555-0100*0199"} {
		if got := PhoneKey(spelling); got != "18025550100" {
			t.Errorf("PhoneKey(%q) = %q, want the subscriber 18025550100", spelling, got)
		}
		check := Evaluate(card(keepID, "T", "P", nil, []string{spelling}), []Card{card(otherID, "T", "P", nil, []string{"802-555-0199"})}, nil, nil)
		if check.OK() {
			t.Errorf("%q must not match 802-555-0199", spelling)
		}
	}
}

func TestDialKeyKeepsTheExtensionThatPhoneKeyDrops(t *testing.T) {
	for _, c := range []struct{ input, phone, dial string }{
		{"802-555-0100", "18025550100", "18025550100"},
		{"+1 (802) 555-0100", "18025550100", "18025550100"},
		{"802-555-0100 x0123", "18025550100", "18025550100/x0123"},
		{"(802) 555-0100 ext. 0123", "18025550100", "18025550100/x0123"},
		{"+1 802 555 0100 EXT 0123", "18025550100", "18025550100/x0123"},
		{"802-555-0100 x0456", "18025550100", "18025550100/x0456"},
		{"802-555-0100;0123", "18025550100", "18025550100/;0123"},
		{"802-555-0100,,0123#", "18025550100", "18025550100/,,0123#"},
		{"+44 20 7946 0018 ext 4", "442079460018", "442079460018/x4"},
		{"1234", "", ""},
	} {
		if got := PhoneKey(c.input); got != c.phone {
			t.Errorf("PhoneKey(%q) = %q, want %q", c.input, got, c.phone)
		}
		if got := DialKey(c.input); got != c.dial {
			t.Errorf("DialKey(%q) = %q, want %q", c.input, got, c.dial)
		}
	}
}

func TestExtensionsOnOneOfficeLineAreNotEvidence(t *testing.T) {
	// A main line and an extension on it, or two extensions, reach different
	// people at one office; none of them alone lets a merge delete a card.
	for _, pair := range [][2]string{
		{"802-555-0100", "802-555-0100 x0123"},
		{"802-555-0100 x0123", "802-555-0100"},
		{"802-555-0100 x0123", "802-555-0100 x0456"},
		{"802-555-0100;0123", "802-555-0100;0456"},
	} {
		check := Evaluate(card(keepID, "T", "P", nil, []string{pair[0]}), []Card{card(otherID, "T", "P", nil, []string{pair[1]})}, nil, nil)
		if check.OK() || !strings.Contains(check.Problems[0], "matching name is not evidence") {
			t.Errorf("%q vs %q: problems = %v", pair[0], pair[1], check.Problems)
		}
	}
	// The same extension, however it is spelled, is the same value.
	check := Evaluate(card(keepID, "T", "P", nil, []string{"(802) 555-0100 ext. 0123"}), []Card{card(otherID, "T", "P", nil, []string{"+1 802 555 0100 x0123"})}, nil, nil)
	if !check.OK() || strings.Join(check.Cards[0].Shared.Phones, ",") != "+1 802 555 0100 x0123" {
		t.Fatalf("check = %+v", check)
	}
	// Recorded evidence on an extension no longer holds once that extension
	// is gone, even though the main line is still on both cards.
	recorded := map[string]Evidence{otherID: {CardID: otherID, Phones: []string{"802-555-0100 x0123"}}}
	keep := card(keepID, "T", "P", nil, []string{"802-555-0100", "802-555-0100 x0123"})
	other := card(otherID, "T", "P", nil, []string{"802-555-0100"})
	if check := Evaluate(keep, []Card{other}, nil, recorded); check.OK() || !strings.Contains(strings.Join(check.Problems, " "), "phone 802-555-0100 x0123 is no longer on both cards") {
		t.Fatalf("problems = %v", check.Problems)
	}
}

func TestAShortNumberIsNotEvidence(t *testing.T) {
	keep := card(keepID, "Test", "Person", nil, []string{"x1234"})
	other := card(otherID, "Test", "Person", nil, []string{"1234"})
	if check := Evaluate(keep, []Card{other}, nil, nil); check.OK() {
		t.Fatal("a four-digit extension must not count as a shared phone")
	}
}

func TestEvidenceThatLeftACardSinceTheProposalStopsTheMerge(t *testing.T) {
	keep := card(keepID, "Test", "Person", []string{"test.person@example.com"}, []string{"802 555 0100"})
	recorded := map[string]Evidence{otherID: {CardID: otherID, Emails: []string{"test.person@example.com"}, Phones: []string{"802 555 0100"}}}

	unchanged := card(otherID, "Test", "Person", []string{"TEST.PERSON@example.com"}, []string{"+1 802-555-0100"})
	if check := Evaluate(keep, []Card{unchanged}, nil, recorded); !check.OK() {
		t.Fatalf("problems = %v", check.Problems)
	}

	// The phone is still shared, so the name rule alone would pass; the email
	// the proposal relied on is gone, so the merge stops.
	changed := card(otherID, "Test", "Person", nil, []string{"802 555 0100"})
	check := Evaluate(keep, []Card{changed}, nil, recorded)
	if check.OK() || len(check.Problems) != 1 || !strings.Contains(check.Problems[0], "changed after the merge was proposed") ||
		!strings.Contains(check.Problems[0], "email test.person@example.com") {
		t.Fatalf("problems = %v", check.Problems)
	}

	if check := Evaluate(keep, []Card{unchanged}, nil, map[string]Evidence{}); check.OK() ||
		!strings.Contains(check.Problems[0], "no shared email or phone was recorded") {
		t.Fatalf("a merge with no recorded evidence must stop, got %v", check.Problems)
	}
}

func TestDataTheMergeCannotCopyBlocksTheDeletion(t *testing.T) {
	keep := card(keepID, "Test", "Person", []string{"test.person@example.com"}, nil)
	keep.Addresses = []string{"1 Example St, Testville, VT, 05401"}
	keep.Birthday = "2000-01-01"
	other := card(otherID, "Test", "Person", []string{"test.person@example.com"}, nil)
	other.Addresses = []string{"1 example st., testville VT 05401", "2 Sample Rd, Testville"}
	other.Birthday = "2000-01-01"
	other.Dates = []string{"anniversary 2010-06-01"}
	other.RelatedNames = []string{"Sample Relative"}
	other.SocialProfiles = []string{"example handle"}
	other.InstantMessages = []string{"example im"}
	other.HasPhoto = true

	losses := Losses(keep, other)
	want := []string{"1 address", "1 date", "1 related name", "1 social profile", "1 instant message account", "photo"}
	if !reflect.DeepEqual(losses, want) {
		t.Fatalf("losses = %v, want %v (the same address in another spelling and the same birthday are not losses)", losses, want)
	}
	check := Evaluate(keep, []Card{other}, nil, nil)
	if check.OK() || !strings.Contains(check.Problems[0], "would lose its 1 address, 1 date") || !strings.Contains(check.Problems[0], "keep "+otherID+" instead") {
		t.Fatalf("problems = %v", check.Problems)
	}

	keep.HasPhoto = true
	check = Evaluate(keep, []Card{card(otherID, "Test", "Person", []string{"test.person@example.com"}, nil)}, nil, nil)
	if !check.OK() {
		t.Fatalf("a photo on the kept card alone loses nothing: %v", check.Problems)
	}
	withPhoto := card(otherID, "Test", "Person", []string{"test.person@example.com"}, nil)
	withPhoto.HasPhoto = true
	check = Evaluate(keep, []Card{withPhoto}, nil, nil)
	if check.OK() || !strings.Contains(check.Problems[0], "both cards have a photo") {
		t.Fatalf("problems = %v", check.Problems)
	}

	differentBirthday := card(otherID, "Test", "Person", []string{"test.person@example.com"}, nil)
	differentBirthday.Birthday = "2000-02-02"
	if losses := Losses(Card{ID: keepID}, differentBirthday); !reflect.DeepEqual(losses, []string{"birthday"}) {
		t.Fatalf("losses = %v", losses)
	}
}

func TestDifferingNamesAreConflictsKeptInTheNoteAndEmptyFieldsAreFilled(t *testing.T) {
	keep := card(keepID, "Test", "Person", []string{"test.person@example.com"}, nil)
	keep.Scalars["organization"] = "Example Org"
	other := card(otherID, "test", "Persona", []string{"test.person@example.com"}, nil)
	other.Scalars["organization"] = "Sample Co"
	other.Scalars["job_title"] = "Tester"
	third := card(thirdID, "Test", "Person", []string{"test.person@example.com"}, nil)
	third.Scalars["job_title"] = "Engineer"

	check := Evaluate(keep, []Card{other, third}, map[string]string{"family_name": "Person-Example"}, nil)
	if !check.OK() {
		t.Fatalf("problems = %v", check.Problems)
	}
	if !reflect.DeepEqual(check.Fill, map[string]string{"job_title": "Tester"}) {
		t.Fatalf("fill = %v (the first card with a value fills an empty field)", check.Fill)
	}
	wantOther := []Conflict{
		{Field: "family_name", Kept: "Person-Example", Other: "Persona"},
		{Field: "organization", Kept: "Example Org", Other: "Sample Co"},
	}
	if !reflect.DeepEqual(check.Cards[0].Conflicts, wantOther) {
		t.Fatalf("conflicts = %+v (a case-only difference is not a conflict)", check.Cards[0].Conflicts)
	}
	wantThird := []Conflict{
		{Field: "family_name", Kept: "Person-Example", Other: "Person"},
		{Field: "job_title", Kept: "Tester", Other: "Engineer"},
	}
	if !reflect.DeepEqual(check.Cards[1].Conflicts, wantThird) {
		t.Fatalf("conflicts = %+v", check.Cards[1].Conflicts)
	}
	if note := PreservedNote(check.Cards[0].Conflicts); note != "Merged card: last name: Persona; organization: Sample Co" {
		t.Fatalf("note = %q", note)
	}
	if PreservedNote(nil) != "" {
		t.Fatal("no conflicts, no note line")
	}
}

func TestEvidenceRoundTripsThroughThePayload(t *testing.T) {
	evidence := Evidence{CardID: otherID, Emails: []string{"test.person@example.com"}, Phones: []string{}}
	payload := []any{map[string]any{"card_id": otherID, "emails": []any{"test.person@example.com"}, "phones": []any{}}}
	got := EvidenceFromPayload(payload)
	if !reflect.DeepEqual(got[otherID].Emails, evidence.Emails) || len(got[otherID].Phones) != 0 {
		t.Fatalf("got %+v", got)
	}
	if m := evidence.Map(); m["card_id"] != otherID || !reflect.DeepEqual(m["phones"], []string{}) {
		t.Fatalf("map %v", m)
	}
	if len(EvidenceFromPayload(nil)) != 0 {
		t.Fatal("no evidence key reads as none recorded")
	}
}

func TestNamePartsAndPronunciationsAreFilledOrKeptInTheNote(t *testing.T) {
	keep := card(keepID, "Test", "Person", []string{"test.person@example.com"}, nil)
	keep.Scalars["name_suffix"] = "Jr."
	keep.Scalars["phonetic_family_name"] = "PUR-sun"
	other := card(otherID, "Test", "Person", []string{"test.person@example.com"}, nil)
	for key, value := range map[string]string{
		"name_prefix": "Dr.", "name_suffix": "III", "maiden_name": "Example",
		"phonetic_given_name": "TEST", "phonetic_middle_name": "KYOO", "phonetic_family_name": "pur-SAHN",
	} {
		other.Scalars[key] = value
	}
	check := Evaluate(keep, []Card{other}, nil, nil)
	if !check.OK() {
		t.Fatalf("problems = %v", check.Problems)
	}
	wantFill := map[string]string{"name_prefix": "Dr.", "maiden_name": "Example", "phonetic_given_name": "TEST", "phonetic_middle_name": "KYOO"}
	if len(check.Fill) != len(wantFill) {
		t.Fatalf("fill = %v, want %v", check.Fill, wantFill)
	}
	for key, value := range wantFill {
		if check.Fill[key] != value {
			t.Fatalf("fill = %v, want %v", check.Fill, wantFill)
		}
	}
	want := []Conflict{
		{Field: "name_suffix", Kept: "Jr.", Other: "III"},
		{Field: "phonetic_family_name", Kept: "PUR-sun", Other: "pur-SAHN"},
	}
	if len(check.Cards[0].Conflicts) != 2 || check.Cards[0].Conflicts[0] != want[0] || check.Cards[0].Conflicts[1] != want[1] {
		t.Fatalf("conflicts = %+v", check.Cards[0].Conflicts)
	}
	if note := PreservedNote(check.Cards[0].Conflicts); note != "Merged card: name suffix: III; phonetic last name: pur-SAHN" {
		t.Fatalf("note = %q", note)
	}
	if m := check.Cards[0].Map(); len(m["conflicts"].([]map[string]any)) != 2 || m["conflicts"].([]map[string]any)[1]["label"] != "phonetic last name" {
		t.Fatalf("review shape = %v", m)
	}
}

func TestAPhoneticOrganizationNothingCanWriteBlocksTheDeletion(t *testing.T) {
	keep := card(keepID, "Test", "Person", []string{"test.person@example.com"}, nil)
	other := card(otherID, "Test", "Person", []string{"test.person@example.com"}, nil)
	other.PhoneticOrganization = "EG-zam-pul"
	check := Evaluate(keep, []Card{other}, nil, nil)
	if check.OK() || !strings.Contains(check.Problems[0], "would lose its phonetic organization") {
		t.Fatalf("problems = %v", check.Problems)
	}
	keep.PhoneticOrganization = "eg-ZAM-pul"
	if check := Evaluate(keep, []Card{other}, nil, nil); !check.OK() {
		t.Fatalf("the same phonetic organization on both cards loses nothing: %v", check.Problems)
	}
}
