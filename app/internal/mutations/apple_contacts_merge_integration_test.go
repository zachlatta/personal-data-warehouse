package mutations

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// TestAppleContactsMergeRuleAtProposalAndReview runs the merge rule's SQL half
// against a real warehouse seeded with synthetic cards only:
// tests/test_apple_contacts_merge_rule.py provisions the database and runs it.
func TestAppleContactsMergeRuleAtProposalAndReview(t *testing.T) {
	url := os.Getenv("PDW_APPLE_CONTACTS_MERGE_TEST_URL")
	if url == "" {
		t.Skip("run through tests/test_apple_contacts_merge_rule.py")
	}
	store, err := NewPostgresStore(url, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()
	service := NewService(store, Config{BaseURL: "https://example.test", AppleContactsAccounts: []string{"owner@example.test"}})

	const (
		kept      = "00000000-0000-4000-8000-0000000000A1:ABPerson"
		sameName  = "00000000-0000-4000-8000-0000000000A2:ABPerson"
		sharesOne = "00000000-0000-4000-8000-0000000000A3:ABPerson"
		hasPlace  = "00000000-0000-4000-8000-0000000000A4:ABPerson"
	)
	seed := func(cardID, given, family, emails, phones, addresses, photos string) {
		t.Helper()
		if _, err := execContext(ctx, store.db, `
			INSERT INTO @apple_contact_cards (source, account, source_kind, address_book_id, card_id, display_name,
			                                  given_name, family_name, emails, phones, addresses, photos, source_updated_at)
			VALUES ('apple_contacts', 'owner@example.test', 'apple_contacts', 'synthetic-book', $1, $2 || ' ' || $3,
			        $2, $3, $4::jsonb, $5::jsonb, $6::jsonb, $7::jsonb, now())`,
			cardID, given, family, emails, phones, addresses, photos); err != nil {
			t.Fatalf("seed %s: %v", cardID, err)
		}
	}
	seed(kept, "Test", "Person", `[{"label":"home","value":"test.person@example.com"}]`, `[{"value":"+1 802 555 0100"}]`, "[]", "[]")
	seed(sameName, "Test", "Person", `[{"value":"someone.else@example.com"}]`, "[]", "[]", "[]")
	seed(sharesOne, "Test", "Persona", `[{"value":"Test.Person@example.com"}]`, `[{"value":"(802) 555-0199"}]`, "[]", "[]")
	seed(hasPlace, "Test", "Person", "[]", `[{"value":"8025550100"}]`, `[{"streetAddress":"1 Example St","city":"Testville"}]`, `[{"has_image":true}]`)

	propose := func(merge string) (ProposalResponse, error) {
		return service.ProposeMutation(ctx, ProposeMutationInput{
			Title: "Merge " + merge, Reason: "synthetic merge-rule test",
			Mutations: []map[string]any{{
				"type": AppleContactsMergeContactsOperation, "account": "owner@example.test",
				"keep_card_id": kept, "merge_card_ids": []any{merge},
			}},
		})
	}

	// The name parts and pronunciations come from raw_json, as the uploader
	// stores them: the kept card's suffix differs from the merged card's, and
	// the card with a phonetic organization cannot be merged at all.
	const phoneticOrg = "00000000-0000-4000-8000-0000000000A5:ABPerson"
	seed(phoneticOrg, "Test", "Person", `[{"value":"test.person@example.com"}]`, "[]", "[]", "[]")
	for cardID, raw := range map[string]string{
		kept:        `{"ZSUFFIX":"Jr."}`,
		sharesOne:   `{"ZSUFFIX":"III","ZPHONETICFIRSTNAME":"TEST","ZPHONETICLASTNAME":"PUR-sun","ZTITLE":"Dr.","ZMAIDENNAME":"Example","ZPHONETICMIDDLENAME":"KYOO"}`,
		phoneticOrg: `{"ZPHONETICORGANIZATION":"EG-zam-pul"}`,
	} {
		if _, err := execContext(ctx, store.db, `UPDATE @apple_contact_cards SET raw_json = $2::jsonb WHERE card_id = $1`, cardID, raw); err != nil {
			t.Fatal(err)
		}
	}

	for merge, want := range map[string]string{
		phoneticOrg: "would lose its phonetic organization",
		sameName:    "matching name is not evidence",
		hasPlace:    "would lose its 1 address and photo",
		"00000000-0000-4000-8000-0000000000FF:ABPerson": "does not hold",
	} {
		if _, err := propose(merge); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("merging %s: err = %v, want %q", merge, err, want)
		}
	}

	proposal, err := propose(sharesOne)
	if err != nil {
		t.Fatalf("a merge of cards sharing an email must be accepted: %v", err)
	}
	request, err := store.GetRequest(ctx, proposal.RequestID, AllMutations)
	if err != nil {
		t.Fatal(err)
	}
	mutation := request.Mutations[0]
	recorded := mapSliceFromAny(mutation.Payload["evidence"])
	if len(recorded) != 1 || strings.Join(stringSliceFromAny(recorded[0]["emails"]), ",") != "Test.Person@example.com" {
		t.Fatalf("payload evidence = %v", mutation.Payload["evidence"])
	}
	check := mapFromAny(mapFromAny(mutation.Preview["contact"])["merge_check"])
	cards := mapSliceFromAny(check["cards"])
	if check["ok"] != true || len(cards) != 1 {
		t.Fatalf("merge_check at review = %v", check)
	}
	conflicts := mapSliceFromAny(cards[0]["conflicts"])
	labels := []string{}
	for _, conflict := range conflicts {
		labels = append(labels, stringFromAny(conflict["label"])+"="+stringFromAny(conflict["other"]))
	}
	if strings.Join(labels, ",") != "last name=Persona,name suffix=III" {
		t.Fatalf("merge_check at review = %v", check)
	}

	// The card loses the shared email after the proposal: the review says the
	// merge will stop, and why.
	if _, err := execContext(ctx, store.db, `UPDATE @apple_contact_cards SET emails = '[]'::jsonb WHERE card_id = $1`, sharesOne); err != nil {
		t.Fatal(err)
	}
	request, err = store.GetRequest(ctx, proposal.RequestID, AllMutations)
	if err != nil {
		t.Fatal(err)
	}
	check = mapFromAny(mapFromAny(request.Mutations[0].Preview["contact"])["merge_check"])
	problems := strings.Join(stringSliceFromAny(check["problems"]), " ")
	if check["ok"] != false || !strings.Contains(problems, "email Test.Person@example.com is no longer on both cards") {
		t.Fatalf("merge_check after the evidence changed = %v", check)
	}
}
