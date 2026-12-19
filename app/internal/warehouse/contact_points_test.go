package warehouse

import (
	"encoding/json"
	"os"
	"testing"
)

// TestContactPhoneKeyMatchesTheViewOnEverySharedCase runs the cases
// tests/test_contact_points.py runs through marts_contacts.contact_points and
// the Apple Messages handle join, so the Go lookups key a number exactly as
// the view does.
func TestContactPhoneKeyMatchesTheViewOnEverySharedCase(t *testing.T) {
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
		if got := ContactPhoneKey(c.Input); got != c.Expected {
			t.Errorf("%s: ContactPhoneKey(%q) = %q, want %q", c.Name, c.Input, got, c.Expected)
		}
	}
}

// TestContactPhonePartsReturnsTheDroppedPostDialText pins the text
// ContactPhoneKey drops, which the merge rule keeps so an extension is a value
// of its own.
func TestContactPhonePartsReturnsTheDroppedPostDialText(t *testing.T) {
	for _, c := range []struct{ input, key, postDial string }{
		{"(555) 555-0100", "15555550100", ""},
		{"555.555.0100 ext. 12", "15555550100", "ext. 12"},
		{"555-555-0100 x12", "15555550100", "x12"},
		{"(555) 555-0100,,,1,1,5555550199#,1", "15555550100", ",,,1,1,5555550199#,1"},
		{"+44 7700 900123 ext 4", "447700900123", "ext 4"},
		{"Sample", "", ""},
	} {
		key, postDial := ContactPhoneParts(c.input)
		if key != c.key || postDial != c.postDial {
			t.Errorf("ContactPhoneParts(%q) = %q, %q; want %q, %q", c.input, key, postDial, c.key, c.postDial)
		}
		if got := ContactPhoneKey(c.input); got != c.key {
			t.Errorf("ContactPhoneKey(%q) = %q, want %q", c.input, got, c.key)
		}
	}
}
