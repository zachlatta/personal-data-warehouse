package applecontacts

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutationworkers/queue"
)

// editedPayload is what the review card's editor stores for one kind of
// request, from the file the editors' own test writes.
func editedPayload(t *testing.T, name string) queue.Mutation {
	t.Helper()
	raw, err := os.ReadFile("../../../../tests/fixtures/edited_mutations.json")
	if err != nil {
		t.Fatal(err)
	}
	var edited map[string]struct {
		Operation string         `json:"operation"`
		Payload   map[string]any `json:"payload_json"`
	}
	if err := json.Unmarshal(raw, &edited); err != nil || edited[name].Operation == "" {
		t.Fatalf("no edited %s: %v", name, err)
	}
	return mutation(edited[name].Operation, edited[name].Payload)
}

func TestAnEditedCardIsTheOneWritten(t *testing.T) {
	const kept, merged = "00000000-0000-4000-8000-0000000000A1:ABPerson", "00000000-0000-4000-8000-0000000000A2:ABPerson"
	wrote := kept + FieldSeparator + "Alex"
	email := func(address string) pair { return pair{"home", address} }
	for name, tc := range map[string]struct {
		results    []string
		want, lack []string
	}{
		"new card": {[]string{wrote}, []string{`"Alexis"`, `value:"alexis@example.com"`, `set note of newPerson to "Example"`}, []string{"job title", "alex@example.com"}},
		"changed card": {
			[]string{dump(kept, "Alex", "", "Example Org", "", "Before", []pair{email("old@example.com"), email("alex@example.com")}, nil, nil), wrote},
			[]string{`set last name of p to "Rivera"`, `value:"+1 555 555 0102"`, `value is "old@example.com"`, `"Before" & linefeed & "Example"`},
			[]string{"organization", `value is "alex@example.com"`},
		},
		"merged cards": {
			[]string{fakeCard{id: kept, first: "Alex", emails: []pair{email("alex@example.com")}}.dump(), fakeCard{id: merged, first: "Alex", emails: []pair{email("alex@example.com")}}.dump(), wrote},
			[]string{`set nickname of p to "Lex"`, `value:"https://example.com"`, `delete person id "` + merged + `"`}, nil,
		},
	} {
		runner := &fakeRunner{results: tc.results}
		result := NewExecutor(runner.run).Execute(editedPayload(t, name))
		if result.Status != queue.StatusSucceeded {
			t.Fatalf("%s: %q %q", name, result.Status, result.Error)
		}
		script := runner.scripts[len(runner.scripts)-1]
		for _, want := range tc.want {
			if !strings.Contains(script, want) {
				t.Errorf("%s lacks %q:\n%s", name, want, script)
			}
		}
		for _, lack := range tc.lack {
			if strings.Contains(script, lack) {
				t.Errorf("%s has %q:\n%s", name, lack, script)
			}
		}
	}
}
