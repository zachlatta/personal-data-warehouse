package applenotes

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

func TestAnEditedNoteIsTheOneWritten(t *testing.T) {
	for name, tc := range map[string]struct {
		results []string
		want    string
	}{
		"new note":        {[]string{"id\nname"}, "<h1>Edited note</h1></div><div>First line</div><div>Second line</div>"},
		"added to a note": {[]string{"<div>Before</div>", "id\nname"}, `"<div>Before</div><div>Two more lines</div>"`},
		"replaced note":   {[]string{"<div>Before</div>", "id\nname"}, `"<div>All of it, edited</div>"`},
	} {
		runner := &fakeRunner{results: tc.results}
		result := NewExecutor(runner.run, unreachableLookup(t)).Execute(editedPayload(t, name))
		if result.Status != queue.StatusSucceeded {
			t.Fatalf("%s: %q %q", name, result.Status, result.Error)
		}
		if script := runner.scripts[len(runner.scripts)-1]; !strings.Contains(script, tc.want) {
			t.Errorf("%s lacks %q:\n%s", name, tc.want, script)
		}
	}
}
