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
