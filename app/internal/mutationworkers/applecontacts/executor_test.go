package applecontacts

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutationworkers/applescript"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutationworkers/queue"
)

const (
	keep  = "8537DF38-BF0D-4468-9061-D2D41468E05A:ABPerson"
	other = "44C1F82A-0000-4468-9061-D2D41468E05A:ABPerson"
)

type pair struct{ label, value string }

// dump is the Python test helper of the same name: a card read as the read
// script emits it.
func dump(cardID, first, last, org, title, note string, emails, phones, urls []pair) string {
	head := strings.Join([]string{"card", cardID, first, last, "", "", org, title, "", note}, FieldSeparator)
	records := []string{head}
	for _, e := range emails {
		records = append(records, strings.Join([]string{"email", e.label, e.value}, FieldSeparator))
	}
	for _, p := range phones {
		records = append(records, strings.Join([]string{"phone", p.label, p.value}, FieldSeparator))
	}
	for _, u := range urls {
		records = append(records, strings.Join([]string{"url", u.label, u.value}, FieldSeparator))
	}
	return strings.Join(records, RecordSeparator)
}

type fakeRunner struct {
	results []string
	err     error
	scripts []string
}

func (f *fakeRunner) run(script string) (string, error) {
	f.scripts = append(f.scripts, script)
	if f.err != nil {
		return "", f.err
	}
	if len(f.results) == 0 {
		return "", errors.New("fake runner: no result left")
	}
	result := f.results[0]
	f.results = f.results[1:]
	return result, nil
}

func mutation(operation string, payload map[string]any) queue.Mutation {
	return queue.Mutation{ID: "mut-1", Provider: Provider, Operation: operation, Account: "you@example.com", Payload: payload}
}

func entryList(entries ...pair) []any {
	out := make([]any, 0, len(entries))
	for _, e := range entries {
		out = append(out, map[string]any{"label": e.label, "value": e.value})
	}
	return out
}

func TestNormalizeLabelStripsTheContactsWrapper(t *testing.T) {
	for raw, want := range map[string]string{"_$!<Work>!$_": "work", "_$!<Mobile>!$_": "mobile", "Outlook": "Outlook", "missing value": ""} {
		if got := NormalizeLabel(raw); got != want {
			t.Fatalf("%q: got %q want %q", raw, got, want)
		}
	}
}

func TestParseCardDumpReadsScalarsAndLists(t *testing.T) {
	card, err := ParseCardDump(dump(keep, "Test", "Person", "Hack Club", "", "hi",
		[]pair{{"_$!<Home>!$_", "test.person@example.com"}}, []pair{{"_$!<Other>!$_", "(802) 555-0143"}}, nil))
	if err != nil {
		t.Fatal(err)
	}
	if card.CardID != keep || card.Scalars["given_name"] != "Test" || card.Scalars["organization"] != "Hack Club" || card.Note != "hi" {
		t.Fatalf("card %+v", card)
	}
	if !reflect.DeepEqual(card.Lists["emails"], []Entry{{"home", "test.person@example.com"}}) ||
		!reflect.DeepEqual(card.Lists["phones"], []Entry{{"other", "(802) 555-0143"}}) ||
		len(card.Lists["urls"]) != 0 {
		t.Fatalf("lists %+v", card.Lists)
	}
	// The result_json shape the reviewer reads back.
	m := card.Map()
	if m["card_id"] != keep || m["given_name"] != "Test" || !reflect.DeepEqual(m["urls"], []map[string]any{}) ||
		!reflect.DeepEqual(m["emails"], []map[string]any{{"label": "home", "value": "test.person@example.com"}}) {
		t.Fatalf("map %v", m)
	}
	if _, err := ParseCardDump(""); !errors.Is(err, ErrCardNotFound) {
		t.Fatalf("empty dump err %v", err)
	}
	// "missing value" scalars read as empty.
	card, _ = ParseCardDump(strings.Join([]string{"card", keep, "missing value", "L"}, FieldSeparator))
	if card.Scalars["given_name"] != "" || card.Scalars["family_name"] != "L" || card.Note != "" {
		t.Fatalf("card %+v", card)
	}
}

func TestCreateContactBuildsTheCardAndReturnsItsID(t *testing.T) {
	runner := &fakeRunner{results: []string{"NEW-ID:ABPerson" + FieldSeparator + "Synthetic Contact"}}
	result := NewExecutor(runner.run).Execute(mutation(CreateContactOperation, map[string]any{
		"contact": map[string]any{
			"given_name": "Synthetic", "family_name": "Contact", "organization": "Hack Club",
			"job_title": "Example Title",
			"emails":    entryList(pair{"work", "synthetic.contact@example.com"}),
			"phones":    entryList(pair{"mobile", "+18025550142"}),
		},
	}))
	if result.Status != queue.StatusSucceeded || result.ResultJSON["card_id"] != "NEW-ID:ABPerson" || result.ResultJSON["action"] != "create" || result.ResultJSON["name"] != "Synthetic Contact" {
		t.Fatalf("result %+v", result)
	}
	script := runner.scripts[0]
	for _, want := range []string{
		`make new person with properties {first name:"Synthetic", last name:"Contact", organization:"Hack Club", job title:"Example Title"}`,
		`make new email at end of emails of newPerson with properties {label:"work", value:"synthetic.contact@example.com"}`,
		`make new phone at end of phones of newPerson with properties {label:"mobile", value:"+18025550142"}`,
		`set organization of newPerson to "Hack Club"`,
		`set job title of newPerson to "Example Title"`,
		"return (id of newPerson) & (ASCII character 31) & (name of newPerson)",
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("script lacks %q:\n%s", want, script)
		}
	}
	if strings.Count(script, "\nsave\n") != 1 {
		t.Fatalf("expected exactly one save:\n%s", script)
	}
}

func TestCreateContactEscapesQuotesInEveryValue(t *testing.T) {
	runner := &fakeRunner{results: []string{"X:ABPerson" + FieldSeparator + "n"}}
	NewExecutor(runner.run).Execute(mutation(CreateContactOperation, map[string]any{
		"contact": map[string]any{"given_name": `Ann "Quotes"`, "organization": "O", "note": `say "hi"`},
	}))
	if !strings.Contains(runner.scripts[0], `first name:"Ann \"Quotes\""`) || !strings.Contains(runner.scripts[0], `set note of newPerson to "say \"hi\""`) {
		t.Fatalf("script:\n%s", runner.scripts[0])
	}
}

func TestCreateContactDedupesListValuesAndNeedsAName(t *testing.T) {
	runner := &fakeRunner{results: []string{"X:ABPerson" + FieldSeparator + "n"}}
	NewExecutor(runner.run).Execute(mutation(CreateContactOperation, map[string]any{
		"contact": map[string]any{"organization": "O", "emails": []any{"A@x.com", map[string]any{"label": "work", "value": "a@x.com"}, ""}},
	}))
	if strings.Count(runner.scripts[0], "make new email") != 1 || !strings.Contains(runner.scripts[0], `value:"A@x.com"`) {
		t.Fatalf("script:\n%s", runner.scripts[0])
	}
	runner = &fakeRunner{}
	result := NewExecutor(runner.run).Execute(mutation(CreateContactOperation, map[string]any{"contact": map[string]any{"note": "only"}}))
	if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, "at least a name") || len(runner.scripts) != 0 {
		t.Fatalf("result %+v", result)
	}
}

func TestUpdateContactAddsOnlyValuesTheCardLacksAndRecordsThePreviousCard(t *testing.T) {
	runner := &fakeRunner{results: []string{
		dump(keep, "Test", "Person", "", "", "", []pair{{"_$!<Home>!$_", "test.person@example.com"}}, nil, nil),
		keep + FieldSeparator + "Test Person",
	}}
	result := NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": keep,
		"contact": map[string]any{
			"organization": "Hack Club", "job_title": "Operations Lead, Example",
			"emails": entryList(pair{"work", "Test.Person@Example.com"}, pair{"home", "tp@example.org"}),
		},
	}))
	if result.Status != queue.StatusSucceeded {
		t.Fatalf("result %+v", result)
	}
	previous := result.ResultJSON["previous_card"].(map[string]any)
	if previous["given_name"] != "Test" || previous["card_id"] != keep {
		t.Fatalf("previous_card %v", previous)
	}
	if !reflect.DeepEqual(result.ResultJSON["added"], map[string][]string{"emails": {"tp@example.org"}, "phones": {}, "urls": {}}) {
		t.Fatalf("added %v", result.ResultJSON["added"])
	}
	if result.ResultJSON["changed"] != true || result.ResultJSON["note_changed"] != false || result.ResultJSON["name"] != "Test Person" {
		t.Fatalf("result %v", result.ResultJSON)
	}
	write := runner.scripts[1]
	for _, want := range []string{`person id "` + keep + `"`, `set organization of p to "Hack Club"`, `set job title of p to "Operations Lead, Example"`, `value:"tp@example.org"`} {
		if !strings.Contains(write, want) {
			t.Fatalf("write lacks %q:\n%s", want, write)
		}
	}
	if strings.Contains(write, "Test.Person@Example.com") { // already on the card, case-insensitively
		t.Fatalf("write re-adds an existing email:\n%s", write)
	}
}

func TestUpdateContactCanRemoveAValueAndAppendToTheNote(t *testing.T) {
	runner := &fakeRunner{results: []string{
		dump(keep, "Sample", "User", "", "", "old note", []pair{{"_$!<Work>!$_", "sample.user@example.org"}}, nil, nil),
		keep + FieldSeparator + "Sample User",
	}}
	result := NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": keep,
		"contact": map[string]any{"append_note": "Moved 2026"},
		"remove":  map[string]any{"emails": []any{"sample.user@example.org"}},
	}))
	if result.Status != queue.StatusSucceeded || result.ResultJSON["note_changed"] != true {
		t.Fatalf("result %+v", result)
	}
	write := runner.scripts[1]
	if !strings.Contains(write, `delete (every email of p whose value is "sample.user@example.org")`) ||
		!strings.Contains(write, `set note of p to "old note" & linefeed & "Moved 2026"`) {
		t.Fatalf("write:\n%s", write)
	}
	if !reflect.DeepEqual(result.ResultJSON["removed"], map[string][]string{"emails": {"sample.user@example.org"}, "phones": {}, "urls": {}}) {
		t.Fatalf("removed %v", result.ResultJSON["removed"])
	}
}

func TestUpdateContactNoteReplacesAndARemovedValueCanBeReAdded(t *testing.T) {
	runner := &fakeRunner{results: []string{
		dump(keep, "Sample", "User", "", "", "old", nil, []pair{{"_$!<Mobile>!$_", "(802) 555-0144"}}, nil),
		keep + FieldSeparator + "Sample User",
	}}
	result := NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": keep,
		"contact": map[string]any{"note": "new", "append_note": "ignored", "phones": entryList(pair{"work", "+18025550144"})},
		"remove":  map[string]any{"phones": []any{"802-555-0144"}},
	}))
	if result.Status != queue.StatusSucceeded {
		t.Fatalf("result %+v", result)
	}
	write := runner.scripts[1]
	if !strings.Contains(write, `set note of p to "new"`) || strings.Contains(write, "ignored") {
		t.Fatalf("note replace:\n%s", write)
	}
	// Phones match on their last ten digits, so the removal finds the stored
	// spelling and the re-add is then allowed.
	if !strings.Contains(write, `delete (every phone of p whose value is "(802) 555-0144")`) ||
		!strings.Contains(write, `make new phone at end of phones of p with properties {label:"work", value:"+18025550144"}`) {
		t.Fatalf("phone remove/add:\n%s", write)
	}
}

func TestUpdateContactWithNothingNewStillSucceedsWithoutWriting(t *testing.T) {
	runner := &fakeRunner{results: []string{dump(keep, "Sample", "User", "", "", "", []pair{{"_$!<Work>!$_", "sample.user@example.com"}}, nil, nil)}}
	result := NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": keep, "contact": map[string]any{"emails": entryList(pair{"work", "sample.user@example.com"}), "given_name": "Sample"},
	}))
	if result.Status != queue.StatusSucceeded || result.ResultJSON["changed"] != false || result.ResultJSON["card_id"] != keep {
		t.Fatalf("result %+v", result)
	}
	if _, ok := result.ResultJSON["previous_card"]; !ok {
		t.Fatal("previous_card must be recorded even when nothing changed")
	}
	if len(runner.scripts) != 1 {
		t.Fatalf("expected the read only, got %d scripts", len(runner.scripts))
	}
}

func TestUpdateContactNeedsACardID(t *testing.T) {
	runner := &fakeRunner{}
	result := NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{"contact": map[string]any{"organization": "x"}}))
	if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, "card_id") || len(runner.scripts) != 0 {
		t.Fatalf("result %+v", result)
	}
}

// fakeCard is a synthetic card read the way the read script emits it,
// including the fields a merge cannot copy.
type fakeCard struct {
	id, first, last, org, title, note, birthday string
	photo                                       bool
	emails, phones, urls, addresses, dates      []pair
	// details holds NameDetailFields values by key.
	details map[string]string
}

func (c fakeCard) dump() string {
	photo := "0"
	if c.photo {
		photo = "1"
	}
	head := []string{"card", c.id, c.first, c.last, "", "", c.org, c.title, "", c.note, c.birthday, photo}
	for _, field := range NameDetailFields {
		head = append(head, c.details[field.Key])
	}
	records := []string{strings.Join(head, FieldSeparator)}
	for _, list := range []struct {
		kind    string
		entries []pair
	}{{"email", c.emails}, {"phone", c.phones}, {"url", c.urls}, {"address", c.addresses}, {"custom date", c.dates}} {
		for _, e := range list.entries {
			records = append(records, strings.Join([]string{list.kind, e.label, e.value}, FieldSeparator))
		}
	}
	return strings.Join(records, RecordSeparator)
}

// evidence is the payload's record of what the merged card shared with the
// kept card when the merge was proposed.
func evidence(cardID string, emails, phones []any) []any {
	return []any{map[string]any{"card_id": cardID, "emails": emails, "phones": phones}}
}

func TestReadScriptReadsWhatAMergeCannotCopy(t *testing.T) {
	script := readScript(keep)
	for _, want := range []string{
		"my txt(birth date of p)",
		"if image of p is not missing value then set hasPhoto to \"1\"",
		"repeat with e in addresses of p",
		"repeat with e in custom dates of p",
		"repeat with e in related names of p",
		"repeat with e in social profiles of p",
		// A social profile has no label property; asking for one fails the read.
		`"social profile" & us & ("") & us & (my txt(service name of e)`,
		"repeat with e in instant messages of p",
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("read script lacks %q:\n%s", want, script)
		}
	}
	card, err := ParseCardDump(fakeCard{
		id: keep, first: "Test", birthday: "Saturday, January 1, 2000", photo: true,
		addresses: []pair{{"_$!<Home>!$_", "1 Example St, Testville, VT, 05401, "}, {"", ", , , , "}},
		dates:     []pair{{"_$!<Anniversary>!$_", "Tuesday, June 1, 2010"}},
	}.dump())
	if err != nil {
		t.Fatal(err)
	}
	if card.Birthday != "Saturday, January 1, 2000" || !card.HasPhoto ||
		!reflect.DeepEqual(card.Lists["addresses"], []Entry{{"home", "1 Example St, Testville, VT, 05401,"}}) ||
		!reflect.DeepEqual(card.Lists["dates"], []Entry{{"anniversary", "Tuesday, June 1, 2010"}}) {
		t.Fatalf("card %+v (an address with every field empty is no address)", card)
	}
	if m := card.Map(); m["has_photo"] != true || m["birthday"] != "Saturday, January 1, 2000" || len(m["addresses"].([]map[string]any)) != 1 {
		t.Fatalf("map %v", m)
	}
}

func TestTheReadScriptAndDumpCarryNamePartsAndPronunciations(t *testing.T) {
	script := readScript(keep)
	if !strings.Contains(script, `& us & hasPhoto & us & my txt(title of p) & us & my txt(suffix of p) & us & my txt(maiden name of p) & us & my txt(phonetic first name of p) & us & my txt(phonetic middle name of p) & us & my txt(phonetic last name of p)`) {
		t.Fatalf("read script:\n%s", script)
	}
	details := map[string]string{
		"name_prefix": "Dr.", "name_suffix": "III", "maiden_name": "Example",
		"phonetic_given_name": "TEST", "phonetic_middle_name": "KYOO", "phonetic_family_name": "PUR-sun",
	}
	card, err := ParseCardDump(fakeCard{id: keep, first: "Test", details: details}.dump())
	if err != nil {
		t.Fatal(err)
	}
	m := card.Map()
	for key, value := range details {
		if card.Scalars[key] != value || m[key] != value {
			t.Fatalf("%s: scalars %v map %v", key, card.Scalars, m)
		}
	}
	// A dump from before these fields existed reads them as empty.
	old, _ := ParseCardDump(dump(keep, "Test", "Person", "", "", "", nil, nil, nil))
	if old.Scalars["phonetic_given_name"] != "" || old.Scalars["name_suffix"] != "" {
		t.Fatalf("scalars %v", old.Scalars)
	}
}

func TestMergeFillsNamePartsAndKeepsDifferingOnesInTheNote(t *testing.T) {
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Test", last: "Person", emails: []pair{{"", "test.person@example.com"}},
			details: map[string]string{"name_suffix": "Jr.", "maiden_name": "Sample"}}.dump(),
		fakeCard{id: other, first: "Test", last: "Person", emails: []pair{{"", "test.person@example.com"}},
			details: map[string]string{"name_prefix": "Dr.", "name_suffix": "III", "maiden_name": "Example",
				"phonetic_given_name": "TEST", "phonetic_family_name": "PUR-sun"}}.dump(),
		keep + FieldSeparator + "Test Person",
	}}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other},
		"evidence": evidence(other, []any{"test.person@example.com"}, []any{}),
	}))
	write := runner.scripts[2]
	if result.Status != queue.StatusSucceeded {
		t.Fatalf("result %+v", result)
	}
	for _, want := range []string{
		`set title of p to "Dr."`,
		`set phonetic first name of p to "TEST"`,
		`set phonetic last name of p to "PUR-sun"`,
		`set note of p to "Merged card: name suffix: III; maiden name: Example"`,
		`delete person id "` + other + `"`,
	} {
		if !strings.Contains(write, want) {
			t.Fatalf("write lacks %q:\n%s", want, write)
		}
	}
	for _, unwanted := range []string{"set suffix of p", "set maiden name of p"} {
		if strings.Contains(write, unwanted) {
			t.Fatalf("the kept card's own value stays: %q in\n%s", unwanted, write)
		}
	}
	previous := result.ResultJSON["previous_cards"].([]map[string]any)
	if previous[1]["phonetic_family_name"] != "PUR-sun" || previous[1]["name_prefix"] != "Dr." {
		t.Fatalf("previous_cards %v", previous)
	}
}

func TestMergeContactsUnionsTheListsOntoTheKeptCardAndDeletesTheRest(t *testing.T) {
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Test", last: "Person", emails: []pair{{"_$!<Home>!$_", "test.person@example.com"}}}.dump(),
		fakeCard{id: other, first: "Test", last: "Person", org: "Example Org",
			emails: []pair{{"_$!<Work>!$_", "Test.Person@example.com"}}, phones: []pair{{"_$!<Mobile>!$_", "(802) 555-0144"}}}.dump(),
		keep + FieldSeparator + "Test Person",
	}}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other},
		"evidence": evidence(other, []any{"Test.Person@example.com"}, []any{}),
	}))
	if result.Status != queue.StatusSucceeded {
		t.Fatalf("result %+v", result)
	}
	write := runner.scripts[2]
	for _, want := range []string{
		`make new phone at end of phones of p with properties {label:"mobile", value:"(802) 555-0144"}`,
		`set organization of p to "Example Org"`, // a scalar the kept card lacked
		`delete person id "` + other + `"`,
	} {
		if !strings.Contains(write, want) {
			t.Fatalf("write lacks %q:\n%s", want, write)
		}
	}
	if strings.Contains(write, "make new email") || strings.Contains(write, "set note") {
		t.Fatalf("the shared email is already on the kept card and nothing conflicts:\n%s", write)
	}
	if strings.Index(write, "delete person id") > strings.Index(write, "\nsave") {
		t.Fatalf("delete must precede save:\n%s", write)
	}
	previous := result.ResultJSON["previous_cards"].([]map[string]any)
	if len(previous) != 2 || previous[0]["card_id"] != keep || previous[1]["card_id"] != other {
		t.Fatalf("previous_cards %v", previous)
	}
	if !reflect.DeepEqual(result.ResultJSON["deleted_card_ids"], []string{other}) || result.ResultJSON["action"] != "merge" {
		t.Fatalf("result %v", result.ResultJSON)
	}
	if !reflect.DeepEqual(result.ResultJSON["added"], map[string][]string{"emails": {}, "phones": {"(802) 555-0144"}, "urls": {}}) {
		t.Fatalf("added %v", result.ResultJSON["added"])
	}
	check := result.ResultJSON["merge_check"].(map[string]any)
	cards := check["cards"].([]map[string]any)
	if check["ok"] != true || !reflect.DeepEqual(cards[0]["shared_emails"], []string{"Test.Person@example.com"}) {
		t.Fatalf("merge_check %v", check)
	}
}

func TestMergeCopiesAForeignNumberThatSharesOnlyItsLastTenDigits(t *testing.T) {
	// +44 20 7946 0018 and +1 207 946 0018 end in the same ten digits but are
	// different lines; the second must be copied before its card is deleted.
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Test", emails: []pair{{"", "test.person@example.com"}}, phones: []pair{{"", "+44 20 7946 0018"}}}.dump(),
		fakeCard{id: other, first: "Test", emails: []pair{{"", "test.person@example.com"}}, phones: []pair{{"", "+1 207 946 0018"}}}.dump(),
		keep + FieldSeparator + "Test",
	}}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other},
		"evidence": evidence(other, []any{"test.person@example.com"}, []any{}),
	}))
	if result.Status != queue.StatusSucceeded || !strings.Contains(runner.scripts[2], `make new phone at end of phones of p with properties {value:"+1 207 946 0018"}`) {
		t.Fatalf("result %+v write:\n%s", result, runner.scripts[2])
	}
}

func TestMergeCopiesAnExtensionTheKeptCardOnlyHasTheMainLineOf(t *testing.T) {
	// The kept card has the office's main line; the deleted card holds the
	// only copy of an extension on it, and one the kept card already has in
	// another spelling.
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Test", emails: []pair{{"", "test.person@example.com"}},
			phones: []pair{{"_$!<Work>!$_", "802-555-0100"}, {"", "802-555-0100 x0456"}}}.dump(),
		fakeCard{id: other, first: "Test", emails: []pair{{"", "test.person@example.com"}},
			phones: []pair{{"_$!<Work>!$_", "802-555-0100 x0123"}, {"", "(802) 555-0100 ext. 0456"}, {"", "+1 802 555 0100"}}}.dump(),
		keep + FieldSeparator + "Test",
	}}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other},
		"evidence": evidence(other, []any{"test.person@example.com"}, []any{}),
	}))
	write := runner.scripts[2]
	if result.Status != queue.StatusSucceeded ||
		!strings.Contains(write, `make new phone at end of phones of p with properties {label:"work", value:"802-555-0100 x0123"}`) {
		t.Fatalf("result %+v write:\n%s", result, write)
	}
	if strings.Count(write, "make new phone") != 1 {
		t.Fatalf("only the extension the kept card lacks is new:\n%s", write)
	}
	if !reflect.DeepEqual(result.ResultJSON["added"].(map[string][]string)["phones"], []string{"802-555-0100 x0123"}) {
		t.Fatalf("added %v", result.ResultJSON["added"])
	}
}

func TestRemovingAnExtensionRemovesOnlyThatExtension(t *testing.T) {
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Test", phones: []pair{{"", "802-555-0100"}, {"", "802-555-0100 x0123"}, {"", "802-555-0100 x0456"}}}.dump(),
		keep + FieldSeparator + "Test",
	}}
	result := NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": keep, "remove": map[string]any{"phones": []any{"(802) 555-0100 ext. 0123"}},
	}))
	write := runner.scripts[1]
	if result.Status != queue.StatusSucceeded ||
		!strings.Contains(write, `delete (every phone of p whose value is "802-555-0100 x0123")`) ||
		strings.Count(write, "delete (every phone") != 1 {
		t.Fatalf("result %+v write:\n%s", result, write)
	}
	if !reflect.DeepEqual(result.ResultJSON["removed"].(map[string][]string)["phones"], []string{"802-555-0100 x0123"}) {
		t.Fatalf("removed %v", result.ResultJSON["removed"])
	}
}

func TestMergeIsBlockedWhenTheCardsShareOnlyAnOfficeLine(t *testing.T) {
	for _, phones := range [][2]string{
		{"802-555-0100", "802-555-0100 x0123"},
		{"802-555-0100 x0123", "802-555-0100 x0456"},
	} {
		runner := &fakeRunner{results: []string{
			fakeCard{id: keep, first: "Test", last: "Person", phones: []pair{{"", phones[0]}}}.dump(),
			fakeCard{id: other, first: "Test", last: "Person", phones: []pair{{"", phones[1]}}}.dump(),
		}}
		result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
			"keep_card_id": keep, "merge_card_ids": []any{other},
			"evidence": evidence(other, []any{}, []any{phones[1]}),
		}))
		if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, "matching name is not evidence") || len(runner.scripts) != 2 {
			t.Fatalf("%v: result %+v scripts %d", phones, result, len(runner.scripts))
		}
	}
}

func TestMergeNeverDeletesACardThatOnlySharesAName(t *testing.T) {
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Test", last: "Person", emails: []pair{{"", "test.person@example.com"}}}.dump(),
		fakeCard{id: other, first: "Test", last: "Person", emails: []pair{{"", "different.person@example.com"}}}.dump(),
	}}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other},
		// A forged or stale record cannot stand in for what the cards hold.
		"evidence": evidence(other, []any{"test.person@example.com"}, []any{}),
	}))
	if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, "matching name is not evidence") {
		t.Fatalf("result %+v", result)
	}
	if len(runner.scripts) != 2 {
		t.Fatalf("a blocked merge must only read; ran %d scripts", len(runner.scripts))
	}
}

func TestMergeStopsWhenTheEvidenceChangedAfterTheProposal(t *testing.T) {
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Test", emails: []pair{{"", "test.person@example.com"}}, phones: []pair{{"", "802 555 0150"}}}.dump(),
		// The phone is still shared; the email the proposal relied on is gone.
		fakeCard{id: other, first: "Test", phones: []pair{{"", "+1 802 555 0150"}}}.dump(),
	}}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other},
		"evidence": evidence(other, []any{"test.person@example.com"}, []any{"+1 802 555 0150"}),
	}))
	if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, "changed after the merge was proposed") ||
		!strings.Contains(result.Error, "email test.person@example.com") || len(runner.scripts) != 2 {
		t.Fatalf("result %+v scripts %d", result, len(runner.scripts))
	}

	runner = &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Test", emails: []pair{{"", "test.person@example.com"}}}.dump(),
		fakeCard{id: other, first: "Test", emails: []pair{{"", "test.person@example.com"}}}.dump(),
	}}
	result = NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{"keep_card_id": keep, "merge_card_ids": []any{other}}))
	if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, "propose the merge again") || len(runner.scripts) != 2 {
		t.Fatalf("a merge proposed without recorded evidence must stop: %+v", result)
	}
}

func TestMergeBlocksTheDeletionOfDataItCannotCopy(t *testing.T) {
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Test", emails: []pair{{"", "test.person@example.com"}}}.dump(),
		fakeCard{id: other, first: "Test", birthday: "Saturday, January 1, 2000", photo: true,
			emails: []pair{{"", "test.person@example.com"}}, addresses: []pair{{"home", "1 Example St, Testville, VT, 05401, "}}}.dump(),
	}}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other},
		"evidence": evidence(other, []any{"test.person@example.com"}, []any{}),
	}))
	if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, "would lose its 1 address, birthday and photo") ||
		!strings.Contains(result.Error, "keep "+other+" instead") || len(runner.scripts) != 2 {
		t.Fatalf("result %+v scripts %d", result, len(runner.scripts))
	}
}

func TestMergeKeepsAConflictingNameInTheKeptCardsNoteAndAppliesOverrides(t *testing.T) {
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "Synthetic", last: "Example", org: "Example Org", emails: []pair{{"", "synthetic.contact@example.com"}}}.dump(),
		fakeCard{id: other, first: "Synthetic", last: "Contact", org: "Sample Co", phones: []pair{{"_$!<Mobile>!$_", "+18025550142"}},
			emails: []pair{{"", "synthetic.contact@example.com"}}}.dump(),
		keep + FieldSeparator + "Synthetic Contact",
	}}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other}, "contact": map[string]any{"family_name": "Contact"},
		"evidence": evidence(other, []any{"synthetic.contact@example.com"}, []any{}),
	}))
	write := runner.scripts[2]
	if result.Status != queue.StatusSucceeded || !strings.Contains(write, `set last name of p to "Contact"`) {
		t.Fatalf("result %+v script:\n%s", result, write)
	}
	// The override settles the last name; the organization the deleted card
	// spelled differently survives in the note.
	if !strings.Contains(write, `set note of p to "Merged card: organization: Sample Co"`) || strings.Contains(write, "last name: Contact") {
		t.Fatalf("write:\n%s", write)
	}
}

func TestMergeContactsCarriesTheOtherCardsNoteAndListOverrides(t *testing.T) {
	runner := &fakeRunner{results: []string{
		fakeCard{id: keep, first: "K", last: "L", note: "kept note", emails: []pair{{"", "k.l@example.com"}}}.dump(),
		fakeCard{id: other, first: "K", last: "L", note: "other note", emails: []pair{{"", "k.l@example.com"}}}.dump(),
		keep + FieldSeparator + "K L",
	}}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other},
		"contact":  map[string]any{"urls": entryList(pair{"homepage", "https://example.com/"}), "append_note": "proposal note"},
		"evidence": evidence(other, []any{"k.l@example.com"}, []any{}),
	}))
	if result.Status != queue.StatusSucceeded || result.ResultJSON["note_changed"] != true {
		t.Fatalf("result %+v", result)
	}
	write := runner.scripts[2]
	if !strings.Contains(write, `set note of p to "kept note" & linefeed & "other note" & linefeed & "proposal note"`) ||
		!strings.Contains(write, `make new url at end of urls of p with properties {label:"homepage", value:"https://example.com/"}`) {
		t.Fatalf("write:\n%s", write)
	}

	// A replacing note replaces the kept card's note, not the deleted card's.
	runner = &fakeRunner{results: []string{
		fakeCard{id: keep, first: "K", note: "kept note", emails: []pair{{"", "k.l@example.com"}}}.dump(),
		fakeCard{id: other, first: "K", note: "other note", emails: []pair{{"", "k.l@example.com"}}}.dump(),
		keep + FieldSeparator + "K",
	}}
	NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other}, "contact": map[string]any{"note": "fresh"},
		"evidence": evidence(other, []any{"k.l@example.com"}, []any{}),
	}))
	if !strings.Contains(runner.scripts[2], `set note of p to "fresh" & linefeed & "other note"`) {
		t.Fatalf("write:\n%s", runner.scripts[2])
	}
}

func TestMergeRefusesToDeleteTheKeptCard(t *testing.T) {
	runner := &fakeRunner{}
	result := NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{"keep_card_id": keep, "merge_card_ids": []any{keep}}))
	if result.Status != queue.StatusFailedTerminal || len(runner.scripts) != 0 {
		t.Fatalf("result %+v", result)
	}
	result = NewExecutor(runner.run).Execute(mutation(MergeContactsOperation, map[string]any{"keep_card_id": keep}))
	if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, "merge_card_ids") {
		t.Fatalf("result %+v", result)
	}
}

func TestAMissingCardIsTerminalNotRetryable(t *testing.T) {
	runner := &fakeRunner{err: errors.New(`Can’t get person id "nope". (-1728)`)}
	result := NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{"card_id": "nope:ABPerson", "contact": map[string]any{"organization": "x"}}))
	if result.Status != queue.StatusFailedTerminal {
		t.Fatalf("result %+v", result)
	}
}

func TestADeniedAutomationGrantIsBlockedNotFailed(t *testing.T) {
	runner := &fakeRunner{err: errors.New("Not authorized to send Apple events to Contacts. (-1743)")}
	result := NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{"card_id": keep, "contact": map[string]any{"organization": "x"}}))
	if result.Status != queue.StatusBlockedMissingCredentials || !strings.Contains(result.Error, "Contacts.app") {
		t.Fatalf("result %+v", result)
	}
}

func TestAnAppleEventTimeoutIsRetryable(t *testing.T) {
	runner := &fakeRunner{err: errors.New("Contacts got an error: AppleEvent timed out. (-1712)")}
	result := NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{"card_id": keep, "contact": map[string]any{"organization": "x"}}))
	if result.Status != queue.StatusFailedRetryable {
		t.Fatalf("result %+v", result)
	}
	runner = &fakeRunner{err: applescript.ErrTimeout}
	result = NewExecutor(runner.run).Execute(mutation(UpdateContactOperation, map[string]any{"card_id": keep, "contact": map[string]any{"organization": "x"}}))
	if result.Status != queue.StatusFailedRetryable || result.Error != "Contacts.app did not answer within 180s" {
		t.Fatalf("result %+v", result)
	}
}

func TestAForeignProviderIsLeftForAnotherWorker(t *testing.T) {
	runner := &fakeRunner{}
	for _, m := range []queue.Mutation{
		{ID: "m", Provider: "gmail", Operation: "gmail.send_email"},
		{ID: "m", Provider: Provider, Operation: "apple_contacts.delete_contact"},
	} {
		if result := NewExecutor(runner.run).Execute(m); result.Status != queue.StatusFailedRetryable {
			t.Fatalf("%v: result %+v", m, result)
		}
	}
	if len(runner.scripts) != 0 {
		t.Fatal("a deferred row must not run any script")
	}
}

func TestSpecIsTheAppleContactsWorker(t *testing.T) {
	if Spec.Provider != "apple_contacts" || Spec.WorkerName != "apple_contacts_mutation_worker" || Spec.LockID != 7_403_111_853 || Spec.EnvPrefix != "APPLE_CONTACTS" {
		t.Fatalf("spec %+v", Spec)
	}
	// A replayed create duplicates a card and a replayed merge deletes cards
	// that are already gone; only update_contact is reclaimed.
	if len(Spec.Idempotent) != 1 || Spec.Idempotent[0] != (queue.Operation{Provider: Provider, Operation: UpdateContactOperation}) {
		t.Fatalf("idempotent %v", Spec.Idempotent)
	}
	if !Enabled(func(string) string { return "" }) || Enabled(func(string) string { return "no" }) {
		t.Fatal("kill switch")
	}
}

// -- a card deleted by an earlier merge ---------------------------------------
//
// Two requests proposed from one warehouse snapshot can name the same card: one
// merges it away, the other updates it. The merge executes first, Contacts.app
// then answers -1728 for the update, and the update used to die failed_terminal
// even though the surviving card is exactly where its values belong. The
// executor asks the mutation ledger which card the missing one was merged into
// and applies the update there.

// raisingThen returns the string entries and raises the error entries, in order.
type raisingThen struct {
	results []any
	scripts []string
}

func (f *raisingThen) run(script string) (string, error) {
	f.scripts = append(f.scripts, script)
	if len(f.results) == 0 {
		return "", errors.New("fake runner: no result left")
	}
	item := f.results[0]
	f.results = f.results[1:]
	if err, ok := item.(error); ok {
		return "", err
	}
	return item.(string), nil
}

func missingCard(cardID string) error {
	return errors.New(`199:256: execution error: Contacts got an error: Can’t get person id "` + cardID + `". (-1728)`)
}

func mergedInto(targets map[string]string) MergedInto {
	return func(cardID string) (string, error) { return targets[cardID], nil }
}

func TestUpdateOfACardMergedAwayIsRedirectedToTheSurvivingCard(t *testing.T) {
	runner := &raisingThen{results: []any{
		missingCard(other),
		dump(keep, "Example", "Person", "", "", "", []pair{{"_$!<Other>!$_", "example.person@example.com"}}, nil, nil),
		keep + FieldSeparator + "Example Person",
	}}
	executor := NewExecutor(runner.run).WithMergedInto(mergedInto(map[string]string{other: keep}))
	result := executor.Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": other, "contact": map[string]any{"emails": entryList(pair{"work", "example.person@example.net"})},
	}))
	if result.Status != queue.StatusSucceeded {
		t.Fatalf("status = %s (%s)", result.Status, result.Error)
	}
	if result.ResultJSON["card_id"] != keep || result.ResultJSON["redirected_from"] != other {
		t.Fatalf("result = %v", result.ResultJSON)
	}
	added := result.ResultJSON["added"].(map[string][]string)
	if !reflect.DeepEqual(added["emails"], []string{"example.person@example.net"}) {
		t.Fatalf("added = %v", added)
	}
	if !strings.Contains(runner.scripts[2], `person id "`+keep+`"`) {
		t.Fatalf("write did not target the surviving card: %s", runner.scripts[2])
	}
}

func TestUpdateOfACardMergedAwayFollowsAChainOfMerges(t *testing.T) {
	middle := "11111111-0000-4468-9061-D2D41468E05A:ABPerson"
	runner := &raisingThen{results: []any{missingCard(other), dump(keep, "Example", "Person", "", "", "", nil, nil, nil), keep + FieldSeparator + "Example Person"}}
	executor := NewExecutor(runner.run).WithMergedInto(mergedInto(map[string]string{other: middle, middle: keep}))
	result := executor.Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": other, "contact": map[string]any{"organization": "Hack Club"},
	}))
	if result.Status != queue.StatusSucceeded || result.ResultJSON["card_id"] != keep || result.ResultJSON["redirected_from"] != other {
		t.Fatalf("result = %+v", result)
	}
}

func TestAMergeCycleInTheLedgerTerminates(t *testing.T) {
	runner := &raisingThen{results: []any{missingCard(other), missingCard(keep)}}
	executor := NewExecutor(runner.run).WithMergedInto(mergedInto(map[string]string{other: keep, keep: other}))
	result := executor.Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": other, "contact": map[string]any{"organization": "Hack Club"},
	}))
	if result.Status != queue.StatusFailedTerminal {
		t.Fatalf("result = %+v", result)
	}
}

func TestAnUnchangedRedirectedUpdateStillRecordsWhereItWent(t *testing.T) {
	runner := &raisingThen{results: []any{missingCard(other), dump(keep, "Example", "Person", "Hack Club", "", "", nil, nil, nil)}}
	executor := NewExecutor(runner.run).WithMergedInto(mergedInto(map[string]string{other: keep}))
	result := executor.Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": other, "contact": map[string]any{"organization": "Hack Club"},
	}))
	if result.Status != queue.StatusSucceeded || result.ResultJSON["changed"] != false || result.ResultJSON["redirected_from"] != other {
		t.Fatalf("result = %+v", result)
	}
}

func TestUpdateOfACardNobodyMergedStaysTerminal(t *testing.T) {
	runner := &raisingThen{results: []any{missingCard(other)}}
	executor := NewExecutor(runner.run).WithMergedInto(mergedInto(nil))
	result := executor.Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": other, "contact": map[string]any{"organization": "Hack Club"},
	}))
	if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, "-1728") || len(runner.scripts) != 1 {
		t.Fatalf("result = %+v scripts=%d", result, len(runner.scripts))
	}
	if _, ok := result.ResultJSON["redirected_from"]; ok {
		t.Fatal("an unredirected failure must not claim a redirect")
	}
}

func TestALedgerThatCannotBeAskedIsRetriedNotRetired(t *testing.T) {
	runner := &raisingThen{results: []any{missingCard(other)}}
	executor := NewExecutor(runner.run).WithMergedInto(func(string) (string, error) { return "", errors.New("connection refused") })
	result := executor.Execute(mutation(UpdateContactOperation, map[string]any{
		"card_id": other, "contact": map[string]any{"organization": "Hack Club"},
	}))
	if result.Status != queue.StatusFailedRetryable || !strings.Contains(result.Error, "connection refused") {
		t.Fatalf("result = %+v", result)
	}
}

func TestMergeSkipsACardAlreadyMergedIntoTheKeptCard(t *testing.T) {
	// The card is gone, so there is nothing left to compare or to lose.
	runner := &raisingThen{results: []any{
		dump(keep, "Example", "Person", "", "", "", nil, nil, nil),
		missingCard(other),
		keep + FieldSeparator + "Example Person",
	}}
	executor := NewExecutor(runner.run).WithMergedInto(mergedInto(map[string]string{other: keep}))
	result := executor.Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other}, "contact": map[string]any{"organization": "Hack Club"},
	}))
	if result.Status != queue.StatusSucceeded {
		t.Fatalf("result = %+v", result)
	}
	if !reflect.DeepEqual(result.ResultJSON["deleted_card_ids"], []string{}) ||
		!reflect.DeepEqual(result.ResultJSON["already_merged_card_ids"], []string{other}) {
		t.Fatalf("result = %v", result.ResultJSON)
	}
	if strings.Contains(runner.scripts[2], "delete person id") || !strings.Contains(runner.scripts[2], `set organization of p to "Hack Club"`) {
		t.Fatalf("script = %s", runner.scripts[2])
	}
}

func TestMergeRefusesACardAlreadyMergedSomewhereElse(t *testing.T) {
	elsewhere := "22222222-0000-4468-9061-D2D41468E05A:ABPerson"
	runner := &raisingThen{results: []any{dump(keep, "Example", "Person", "", "", "", nil, nil, nil), missingCard(other)}}
	executor := NewExecutor(runner.run).WithMergedInto(mergedInto(map[string]string{other: elsewhere}))
	result := executor.Execute(mutation(MergeContactsOperation, map[string]any{
		"keep_card_id": keep, "merge_card_ids": []any{other},
	}))
	if result.Status != queue.StatusFailedTerminal || !strings.Contains(result.Error, elsewhere) || len(runner.scripts) != 2 {
		t.Fatalf("result = %+v scripts=%d", result, len(runner.scripts))
	}
}

// readyExecutor is an executor whose readiness check launches and probes
// through fakes, the way the resident worker's does through open(1) and
// osascript.
func readyExecutor(runner *fakeRunner, launches *int, launchErr error) *Executor {
	return NewExecutor(runner.run).WithReadiness(func() error {
		*launches++
		return launchErr
	})
}

func TestTheWorkerLaunchesContactsAndWaitsForItsAddressBookBeforeWriting(t *testing.T) {
	// Contacts.app answers a script sent while it is still starting with
	// "Can't make class person" or "Can't get person id" for a card that
	// exists; those used to retire the mutation failed_terminal.
	launches := 0
	runner := &fakeRunner{results: []string{"0"}}
	result := readyExecutor(runner, &launches, nil).Execute(mutation(CreateContactOperation, map[string]any{"contact": map[string]any{"given_name": "Ada"}}))
	if result.Status != queue.StatusFailedRetryable || !strings.Contains(result.Error, "address book") {
		t.Fatalf("result %+v", result)
	}
	if launches != 1 || len(runner.scripts) != 1 || !strings.Contains(runner.scripts[0], "count of people") {
		t.Fatalf("launches %d scripts %v", launches, runner.scripts)
	}

	runner = &fakeRunner{results: []string{"2430", "NEW:ABPerson" + FieldSeparator + "Ada"}}
	result = readyExecutor(runner, &launches, nil).Execute(mutation(CreateContactOperation, map[string]any{"contact": map[string]any{"given_name": "Ada"}}))
	if result.Status != queue.StatusSucceeded || result.ResultJSON["card_id"] != "NEW:ABPerson" {
		t.Fatalf("result %+v", result)
	}
}

func TestContactsThatWillNotLaunchIsRetriedNotRetired(t *testing.T) {
	launches := 0
	runner := &fakeRunner{}
	result := readyExecutor(runner, &launches, errors.New("LSOpenURLsWithRole() failed with error -600")).Execute(mutation(UpdateContactOperation, map[string]any{"card_id": keep, "contact": map[string]any{"organization": "x"}}))
	if result.Status != queue.StatusFailedRetryable || !strings.Contains(result.Error, "-600") || len(runner.scripts) != 0 {
		t.Fatalf("result %+v scripts %v", result, runner.scripts)
	}

	runner = &fakeRunner{err: errors.New("Contacts got an error: Application isn’t running. (-600)")}
	result = readyExecutor(runner, &launches, nil).Execute(mutation(UpdateContactOperation, map[string]any{"card_id": keep, "contact": map[string]any{"organization": "x"}}))
	if result.Status != queue.StatusFailedRetryable {
		t.Fatalf("result %+v", result)
	}
}

func TestAContactsAppThatCannotYetMakeAPersonIsRetryable(t *testing.T) {
	runner := &fakeRunner{err: errors.New("73:174: execution error: Contacts got an error: Can’t make class person. (-2710)")}
	result := NewExecutor(runner.run).Execute(mutation(CreateContactOperation, map[string]any{"contact": map[string]any{"given_name": "Ada"}}))
	if result.Status != queue.StatusFailedRetryable {
		t.Fatalf("result %+v", result)
	}
}

func TestTheResidentWorkerChecksContactsIsReady(t *testing.T) {
	if newLedgerExecutor(nil, nil).ready == nil {
		t.Fatal("the worker's executor must launch Contacts and check its address book before writing")
	}
}
