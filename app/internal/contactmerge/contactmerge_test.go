package contactmerge

import (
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
