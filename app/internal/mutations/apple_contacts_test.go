package mutations

import (
	"context"
	"strings"
	"testing"
)

const testKeepCard = "8537DF38-BF0D-4468-9061-D2D41468E05A:ABPerson"
const testMergeCard = "44C1F82A-1F0E-4C2B-9E1B-2A5E4F7B8C9D:ABPerson"

func appleContactsService(t *testing.T) (*Service, *recordingStore) {
	t.Helper()
	store := &recordingStore{request: Request{ID: "req-1", Status: "pending_review"}}
	service := NewService(store, Config{
		BaseURL:               "https://example.test",
		AppleContactsAccounts: []string{"you@example.com"},
	})
	return service, store
}

func TestProposeAppleContactsCreateStoresNormalizedContact(t *testing.T) {
	t.Parallel()
	service, store := appleContactsService(t)

	if _, err := service.ProposeMutation(context.Background(), ProposeMutationInput{
		Title:  "Add Ada",
		Reason: "Zach worked with her this month and has no card",
		Mutations: []map[string]any{{
			"type":    AppleContactsCreateContactOperation,
			"account": "you@example.com",
			"contact": map[string]any{
				"given_name":   " Ada ",
				"family_name":  "Lovelace",
				"organization": "Hack Club",
				"emails":       []any{map[string]any{"label": "work", "value": "ada@example.com"}, map[string]any{"value": "ADA@example.com"}},
				"phones":       []any{"+1 802 555 0100"},
			},
		}},
	}); err != nil {
		t.Fatalf("ProposeMutation: %v", err)
	}
	stored, err := normalizeForStorage(store.createCalls[0])
	if err != nil {
		t.Fatalf("normalizeForStorage: %v", err)
	}
	mutation := stored[0]
	if mutation.Provider != AppleContactsProvider || mutation.Operation != AppleContactsCreateContactOperation {
		t.Fatalf("unexpected provider/operation %q/%q", mutation.Provider, mutation.Operation)
	}
	if mutation.Title != "Create contact: Ada Lovelace" {
		t.Fatalf("unexpected title %q", mutation.Title)
	}
	contact := mapFromAny(mutation.Payload["contact"])
	if got := stringFromAny(contact["given_name"]); got != "Ada" {
		t.Fatalf("given_name not trimmed: %q", got)
	}
	emails, _ := contact["emails"].([]map[string]any)
	if len(emails) != 1 {
		t.Fatalf("duplicate email should collapse case-insensitively, got %v", contact["emails"])
	}
	phones, _ := contact["phones"].([]map[string]any)
	if len(phones) != 1 || stringFromAny(phones[0]["value"]) != "+1 802 555 0100" {
		t.Fatalf("bare string phone should become an entry, got %v", contact["phones"])
	}
	preview := mapFromAny(mutation.Preview["contact"])
	if stringFromAny(preview["action"]) != "create" || stringFromAny(preview["name"]) != "Ada Lovelace" {
		t.Fatalf("unexpected preview %v", preview)
	}
}

func TestAppleContactsCreateRejectsWhatTheExecutorCouldNotRecoverFrom(t *testing.T) {
	t.Parallel()
	service, _ := appleContactsService(t)
	cases := map[string]map[string]any{
		"no name or org":     {"note": "hi"},
		"bad email":          {"given_name": "A", "emails": []any{"not-an-email"}},
		"bad phone":          {"given_name": "A", "phones": []any{"12"}},
		"unknown field":      {"given_name": "A", "email": "a@b.c"},
		"note and append":    {"given_name": "A", "note": "x", "append_note": "y"},
		"append on a create": {"given_name": "A", "append_note": "y"},
	}
	for name, contact := range cases {
		_, err := service.ProposeMutation(context.Background(), ProposeMutationInput{
			Title: "t", Reason: "r",
			Mutations: []map[string]any{{"type": AppleContactsCreateContactOperation, "account": "you@example.com", "contact": contact}},
		})
		if err == nil {
			t.Fatalf("%s: expected an error", name)
		}
	}
}

func TestAppleContactsUpdateNeedsACardIDAndAChange(t *testing.T) {
	t.Parallel()
	service, _ := appleContactsService(t)
	_, err := service.ProposeMutation(context.Background(), ProposeMutationInput{
		Title: "t", Reason: "r",
		Mutations: []map[string]any{{"type": AppleContactsUpdateContactOperation, "account": "you@example.com", "card_id": "nope", "contact": map[string]any{"organization": "x"}}},
	})
	if err == nil || !strings.Contains(err.Error(), "card_id") {
		t.Fatalf("expected a card_id error, got %v", err)
	}
	_, err = service.ProposeMutation(context.Background(), ProposeMutationInput{
		Title: "t", Reason: "r",
		Mutations: []map[string]any{{"type": AppleContactsUpdateContactOperation, "account": "you@example.com", "card_id": testKeepCard}},
	})
	if err == nil || !strings.Contains(err.Error(), "must change something") {
		t.Fatalf("expected a no-change error, got %v", err)
	}
}

func TestAppleContactsUpdatePreviewNamesRemovalsAsDestructive(t *testing.T) {
	t.Parallel()
	stored, err := normalizeForStorage(CreateRequestInput{
		Title: "t", Reason: "r",
		Mutations: []MutationInput{{
			Type: AppleContactsUpdateContactOperation, Account: "you@example.com", CardID: testKeepCard,
			Contact: map[string]any{"organization": "Hack Club", "append_note": "seen 2026-09"},
			Remove:  map[string]any{"emails": []any{"old@example.com"}},
		}},
	})
	if err != nil {
		t.Fatalf("normalizeForStorage: %v", err)
	}
	preview := mapFromAny(stored[0].Preview["contact"])
	changes := stringSliceFromAny(preview["changes"])
	want := []string{"note (appended)", "organization", "emails (removed)"}
	if strings.Join(changes, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected changes %v", changes)
	}
	if stringFromAny(stored[0].Payload["card_id"]) != testKeepCard {
		t.Fatalf("payload should carry card_id, got %v", stored[0].Payload)
	}
}

func TestAppleContactsMergeValidation(t *testing.T) {
	t.Parallel()
	service, _ := appleContactsService(t)
	_, err := service.ProposeMutation(context.Background(), ProposeMutationInput{
		Title: "t", Reason: "r",
		Mutations: []map[string]any{{"type": AppleContactsMergeContactsOperation, "account": "you@example.com", "keep_card_id": testKeepCard, "merge_card_ids": []any{testKeepCard}}},
	})
	if err == nil || !strings.Contains(err.Error(), "must not contain keep_card_id") {
		t.Fatalf("expected a self-merge error, got %v", err)
	}
	_, err = service.ProposeMutation(context.Background(), ProposeMutationInput{
		Title: "t", Reason: "r",
		Mutations: []map[string]any{{"type": AppleContactsMergeContactsOperation, "account": "you@example.com", "keep_card_id": testKeepCard}},
	})
	if err == nil || !strings.Contains(err.Error(), "merge_card_ids") {
		t.Fatalf("expected a merge_card_ids error, got %v", err)
	}
	stored, err := normalizeForStorage(CreateRequestInput{
		Title: "t", Reason: "r",
		Mutations: []MutationInput{{
			Type: AppleContactsMergeContactsOperation, Account: "you@example.com",
			KeepCardID: testKeepCard, MergeCardIDs: []string{testMergeCard}, Contact: map[string]any{"family_name": "Lovelace"},
		}},
	})
	if err != nil {
		t.Fatalf("normalizeForStorage: %v", err)
	}
	if stored[0].Title != "Merge 2 contact cards into "+testKeepCard {
		t.Fatalf("unexpected title %q", stored[0].Title)
	}
	preview := mapFromAny(stored[0].Preview["contact"])
	changes := stringSliceFromAny(preview["changes"])
	if len(changes) == 0 || !strings.Contains(changes[len(changes)-1], "deleted after merge") {
		t.Fatalf("merge preview must name the deletion, got %v", changes)
	}
}

func TestAppleContactsRequiresAConfiguredAccount(t *testing.T) {
	t.Parallel()
	store := &recordingStore{request: Request{ID: "req-1"}}
	service := NewService(store, Config{BaseURL: "https://example.test", AppleContactsAccounts: []string{"someone-else@example.com"}})
	_, err := service.ProposeMutation(context.Background(), ProposeMutationInput{
		Title: "t", Reason: "r",
		Mutations: []map[string]any{{"type": AppleContactsCreateContactOperation, "account": "you@example.com", "contact": map[string]any{"given_name": "A"}}},
	})
	if err == nil || !strings.Contains(err.Error(), "APPLE_CONTACTS_ACCOUNTS") {
		t.Fatalf("expected an account configuration error, got %v", err)
	}
}

// syntheticCardRow is a base_apple_contacts.cards row for a made-up person.
func syntheticCardRow(id, given, family string, emails, phones string) appleContactsCardRow {
	return appleContactsCardRow{
		CardID: id, DisplayName: given + " " + family, GivenName: given, FamilyName: family,
		Emails: emails, Phones: phones, URLs: "[]", Addresses: "[]", Nicknames: "[]", Dates: "{}", Photos: "[]",
	}
}

func TestAWarehouseCardRowBecomesTheMergeRulesCard(t *testing.T) {
	t.Parallel()
	row := syntheticCardRow(testMergeCard, "Test", "Person", `[{"label":"work","value":"test.person@example.com"}]`, `[{"label":"mobile","value":"+1 802 555 0100","canonicalForm":"+18025550100"}]`)
	row.MiddleName, row.Department, row.Organization = "Q", "Testing", "Example Org"
	row.Nicknames = `[{"value":"Tester"}]`
	row.Addresses = `[{"streetAddress":"1 Example St","city":"Testville","region":"VT","postalCode":"05401","country":"","label":"home"},{"streetAddress":""}]`
	row.Dates = `{"birthdays":[{"date":"2000-01-01T00:00:00+00:00"}],"events":[{"date":"2010-06-01T00:00:00+00:00","label":"anniversary"}],"related_names":[{"value":"Sample Relative"}],"social_profiles":[{"service":"example","username":"tester","url":""}]}`
	row.Photos = `[{"has_image":true}]`
	card := row.card()
	merge := card.Merge
	if merge.Scalars["middle_name"] != "Q" || merge.Scalars["nickname"] != "Tester" || merge.Scalars["department"] != "Testing" ||
		strings.Join(merge.Emails, ",") != "test.person@example.com" || strings.Join(merge.Phones, ",") != "+1 802 555 0100" ||
		strings.Join(merge.Addresses, "|") != "1 Example St, Testville, VT, 05401" || merge.Birthday != "2000-01-01T00:00:00+00:00" ||
		strings.Join(merge.Dates, ",") != "2010-06-01T00:00:00+00:00" || strings.Join(merge.RelatedNames, ",") != "Sample Relative" ||
		strings.Join(merge.SocialProfiles, ",") != "example tester" || !merge.HasPhoto {
		t.Fatalf("merge card %+v", merge)
	}
	if card.Display["has_photo"] != true || card.Display["birthday"] != "2000-01-01T00:00:00+00:00" || card.Display["display_name"] != "Test Person" {
		t.Fatalf("display %v", card.Display)
	}
}

func syntheticCards() map[string]appleContactsCard {
	return map[string]appleContactsCard{
		testKeepCard:  syntheticCardRow(testKeepCard, "Test", "Person", `[{"value":"test.person@example.com"}]`, "[]").card(),
		testMergeCard: syntheticCardRow(testMergeCard, "Test", "Person", `[{"value":"Test.Person@example.com"}]`, "[]").card(),
	}
}

func TestTheMergeCheckRefusesANameMatchAndAMissingCard(t *testing.T) {
	t.Parallel()
	payload := map[string]any{"keep_card_id": testKeepCard, "merge_card_ids": []any{testMergeCard}}
	check, err := appleContactsMergeCheck(payload, syntheticCards(), nil)
	if err != nil || !check.OK() || strings.Join(check.Cards[0].Shared.Emails, ",") != "Test.Person@example.com" {
		t.Fatalf("check %+v err %v", check, err)
	}

	cards := syntheticCards()
	cards[testMergeCard] = syntheticCardRow(testMergeCard, "Test", "Person", `[{"value":"another.person@example.com"}]`, "[]").card()
	check, err = appleContactsMergeCheck(payload, cards, nil)
	if err != nil || check.OK() || !strings.Contains(strings.Join(check.Problems, " "), "matching name is not evidence") {
		t.Fatalf("check %+v err %v", check, err)
	}

	delete(cards, testMergeCard)
	if _, err := appleContactsMergeCheck(payload, cards, nil); err == nil || !strings.Contains(err.Error(), testMergeCard) {
		t.Fatalf("a card the warehouse lacks must be named, got %v", err)
	}
}

func TestApplyAppleContactsCardRowsOrdersKeptCardFirstAndMarksMissing(t *testing.T) {
	t.Parallel()
	mutations := []Mutation{{
		Provider:  AppleContactsProvider,
		Operation: AppleContactsMergeContactsOperation,
		Payload:   map[string]any{"keep_card_id": testKeepCard, "merge_card_ids": []any{testMergeCard}},
		Preview:   map[string]any{"contact": map[string]any{"action": "merge"}},
	}}
	ids := appleContactsCardIDsForMutations(mutations)
	if len(ids) != 2 || ids[0] != testKeepCard {
		t.Fatalf("unexpected ids %v", ids)
	}
	out := applyAppleContactsCardRows(mutations, map[string]appleContactsCard{testKeepCard: syntheticCards()[testKeepCard]})
	contact := mapFromAny(out[0].Preview["contact"])
	cards, _ := contact["cards"].([]map[string]any)
	if len(cards) != 2 || stringFromAny(cards[0]["display_name"]) != "Test Person" || cards[1]["missing"] != true {
		t.Fatalf("unexpected cards %v", cards)
	}
	check := mapFromAny(contact["merge_check"])
	if check["ok"] != false || !strings.Contains(strings.Join(stringSliceFromAny(check["problems"]), " "), testMergeCard) {
		t.Fatalf("a merge of a card the warehouse lacks must say so, got %v", check)
	}
}

func TestTheReviewReappliesTheRuleAgainstTheRecordedEvidence(t *testing.T) {
	t.Parallel()
	merge := func(evidence any) []Mutation {
		return []Mutation{{
			Provider: AppleContactsProvider, Operation: AppleContactsMergeContactsOperation,
			Payload: map[string]any{"keep_card_id": testKeepCard, "merge_card_ids": []any{testMergeCard}, "evidence": evidence},
			Preview: map[string]any{"contact": map[string]any{"action": "merge"}},
		}}
	}
	checkOf := func(mutations []Mutation) map[string]any {
		return mapFromAny(mapFromAny(mutations[0].Preview["contact"])["merge_check"])
	}
	recorded := []any{map[string]any{"card_id": testMergeCard, "emails": []any{"test.person@example.com"}, "phones": []any{}}}
	check := checkOf(applyAppleContactsCardRows(merge(recorded), syntheticCards()))
	if check["ok"] != true {
		t.Fatalf("check %v", check)
	}
	cards := check["cards"].([]map[string]any)
	if strings.Join(stringSliceFromAny(cards[0]["shared_emails"]), ",") != "Test.Person@example.com" {
		t.Fatalf("the review must show what the cards share, got %v", cards)
	}

	changed := syntheticCards()
	changed[testMergeCard] = syntheticCardRow(testMergeCard, "Test", "Persona", `[{"value":"test.person@example.com"}]`, `[{"value":"802 555 0101"}]`).card()
	recorded = []any{map[string]any{"card_id": testMergeCard, "emails": []any{"test.person@example.com"}, "phones": []any{"802 555 0100"}}}
	check = checkOf(applyAppleContactsCardRows(merge(recorded), changed))
	if check["ok"] != false || !strings.Contains(strings.Join(stringSliceFromAny(check["problems"]), " "), "phone 802 555 0100") {
		t.Fatalf("evidence that changed since the proposal must be visible at review, got %v", check)
	}
	conflicts := check["cards"].([]map[string]any)[0]["conflicts"].([]map[string]any)
	if len(conflicts) != 1 || conflicts[0]["label"] != "last name" || conflicts[0]["other"] != "Persona" {
		t.Fatalf("conflicts %v", conflicts)
	}

	check = checkOf(applyAppleContactsCardRows(merge(nil), syntheticCards()))
	if check["ok"] != false || !strings.Contains(strings.Join(stringSliceFromAny(check["problems"]), " "), "no shared email or phone was recorded") {
		t.Fatalf("a merge proposed before evidence was recorded must say it will stop, got %v", check)
	}
}

func TestAWarehouseCardCarriesNamePartsAndPronunciationsIntoTheMergeCheck(t *testing.T) {
	t.Parallel()
	keep := syntheticCardRow(testKeepCard, "Test", "Person", `[{"value":"test.person@example.com"}]`, "[]")
	keep.NameSuffix = "Jr."
	other := syntheticCardRow(testMergeCard, "Test", "Person", `[{"value":"test.person@example.com"}]`, "[]")
	other.NamePrefix, other.NameSuffix, other.MaidenName = "Dr.", "III", "Example"
	other.PhoneticGivenName, other.PhoneticMiddleName, other.PhoneticFamilyName = "TEST", "KYOO", "PUR-sun"
	merge := other.card().Merge
	for key, want := range map[string]string{
		"name_prefix": "Dr.", "name_suffix": "III", "maiden_name": "Example",
		"phonetic_given_name": "TEST", "phonetic_middle_name": "KYOO", "phonetic_family_name": "PUR-sun",
	} {
		if merge.Scalars[key] != want {
			t.Fatalf("%s = %q, want %q", key, merge.Scalars[key], want)
		}
	}
	cards := map[string]appleContactsCard{testKeepCard: keep.card(), testMergeCard: other.card()}
	payload := map[string]any{"keep_card_id": testKeepCard, "merge_card_ids": []any{testMergeCard}}
	check, err := appleContactsMergeCheck(payload, cards, nil)
	if err != nil || !check.OK() || len(check.Cards[0].Conflicts) != 1 || check.Cards[0].Conflicts[0].Label() != "name suffix" ||
		check.Fill["phonetic_family_name"] != "PUR-sun" {
		t.Fatalf("check %+v err %v", check, err)
	}

	other.PhoneticOrganization = "EG-zam-pul"
	cards[testMergeCard] = other.card()
	check, err = appleContactsMergeCheck(payload, cards, nil)
	if err != nil || check.OK() || !strings.Contains(strings.Join(check.Problems, " "), "phonetic organization") {
		t.Fatalf("a phonetic organization nothing can copy must block, got %+v err %v", check, err)
	}
}
