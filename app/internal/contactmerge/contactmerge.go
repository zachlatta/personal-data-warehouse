// Package contactmerge is the Apple Contacts merge rule, shared by the three
// places that apply it: the proposal (against base_apple_contacts.cards), the
// review (the same table, read again when the request is opened) and the Mac
// executor (Contacts.app itself, just before it deletes anything).
//
// The rule:
//
//   - A card is deleted only when it shares an email address or a phone number
//     with the kept card. A matching name is never evidence: two different
//     people share names, and a merge deletes a card.
//   - The evidence recorded at proposal time must still hold when the merge
//     runs. A value that has since left either card stops the merge.
//   - Nothing unique is lost. Emails, phones, URLs and the note are copied onto
//     the kept card; a name or job field that differs from the kept card's is
//     kept in the kept card's note. Data the executor cannot copy (addresses,
//     dates, related names, social profiles, instant messages, a photo) blocks
//     the deletion and says why.
package contactmerge

import (
	"fmt"
	"regexp"
	"strings"
)

// ScalarKeys are the single-valued fields, in display order.
var ScalarKeys = []string{"given_name", "family_name", "middle_name", "nickname", "organization", "job_title", "department"}

var scalarLabels = map[string]string{
	"given_name":   "first name",
	"family_name":  "last name",
	"middle_name":  "middle name",
	"nickname":     "nickname",
	"organization": "organization",
	"job_title":    "job title",
	"department":   "department",
}

// MinPhoneDigits is the shortest number that counts as evidence; shorter
// strings are extensions or short codes many people share.
const MinPhoneDigits = 7

var (
	nonAlnum    = regexp.MustCompile(`[^\p{L}\p{N}]+`)
	whitespaces = regexp.MustCompile(`\s+`)
)

// Card is one contact card in the shape the rule compares, whichever source
// read it. Values are compared within one source, never across them, so each
// source may spell a date or an address its own way.
type Card struct {
	ID      string
	Scalars map[string]string
	Emails  []string
	Phones  []string

	// What the executor cannot copy onto the kept card.
	Addresses       []string
	Birthday        string
	Dates           []string
	RelatedNames    []string
	SocialProfiles  []string
	InstantMessages []string
	HasPhoto        bool
}

// EmailKey compares emails case-insensitively; "" for a value that is not one.
func EmailKey(value string) string {
	text := strings.ToLower(strings.TrimSpace(value))
	if !strings.Contains(text, "@") {
		return ""
	}
	return text
}

// PhoneKey is a phone number's subscriber identity, the lookup key: its digits
// with a country code, or "" when fewer than MinPhoneDigits remain. A bare
// ten-digit number is North American and gains a leading 1; a number written
// with an explicit "+" names its own country, so "+44 20 7946 0018" and
// "+1 207 946 0018" never match. Everything from a post-dial marker on (the ","
// and ";" pauses, "#", "*", and ext/x/p/w before more digits) is dialled after
// the call connects, so it is never read as part of the subscriber's number.
//
// It computes the same key as marts_contacts.contact_points.normalized_value
// (warehouse.ContactPhoneKey and contact_phone_key_sql, pinned by
// tests/fixtures/contact_phone_keys.json on the contact-points branch); the
// cases in contactmerge_test.go are that fixture's. A number written without a
// country code in any other national format keeps its digits as written, so it
// matches only the same spelling.
//
// PhoneKey drops extensions, so it finds a line but must not decide whether a
// card already holds a value or is the same person: DialKey does that.
func PhoneKey(value string) string {
	subscriber, _ := splitDial(value)
	return subscriber
}

// DialKey is a phone value's lossless identity: the subscriber key plus its
// post-dial sequence, so "802-555-0100", "802-555-0100 x0123" and
// "802-555-0100 x0456" are three values while "(802) 555-0100 ext. 0123" and
// "+1 802 555 0100 x0123" are one. It is what a card stores, what a merge copies
// and removes, and what counts as a shared phone: a main line and an extension
// on it, or two extensions on one office line, reach different people. ""
// when the number has fewer than MinPhoneDigits.
func DialKey(value string) string {
	subscriber, tail := splitDial(value)
	if subscriber == "" || tail == "" {
		return subscriber
	}
	return subscriber + "/" + tail
}

var postDialFiller = regexp.MustCompile(`[\s.()\-]+`)

// splitDial returns the subscriber key and the canonical post-dial sequence
// (lowercased, spacing and punctuation dropped, ext spelled x).
func splitDial(value string) (string, string) {
	explicitCountry, seenDigit, letterFree := false, false, false
	var digits strings.Builder
	cut := len(value)
	for i := 0; i < len(value) && cut == len(value); i++ {
		c := value[i]
		switch {
		case c >= '0' && c <= '9':
			digits.WriteByte(c)
			seenDigit, letterFree = true, true
		case !seenDigit:
			if c == '+' {
				explicitCountry = true
			}
		case c == ',' || c == ';' || c == '#' || c == '*':
			cut = i
		case isASCIILetter(c):
			if letterFree && postDialWordAt(value[i:]) {
				cut = i
			}
			letterFree = false
		}
	}
	text := digits.String()
	if !explicitCountry && len(text) == 10 {
		text = "1" + text
	}
	if len(text) < MinPhoneDigits {
		return "", ""
	}
	tail := strings.ToLower(value[cut:])
	if strings.HasPrefix(tail, "ext") {
		tail = "x" + strings.TrimPrefix(strings.TrimPrefix(tail, "ext"), ".")
	}
	return text, postDialFiller.ReplaceAllString(tail, "")
}

func isASCIILetter(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// postDialWordAt reports whether rest starts with ext, ext., x, p or w (any
// case) followed, past any punctuation or space, by a digit.
func postDialWordAt(rest string) bool {
	lower := strings.ToLower(rest)
	for _, word := range []string{"ext.", "ext", "x", "p", "w"} {
		if !strings.HasPrefix(lower, word) {
			continue
		}
		for j := len(word); j < len(rest); j++ {
			c := rest[j]
			if c >= '0' && c <= '9' {
				return true
			}
			if isASCIILetter(c) {
				break
			}
		}
	}
	return false
}

func textKey(value string) string {
	return strings.TrimSpace(nonAlnum.ReplaceAllString(strings.ToLower(value), " "))
}

func scalarKey(value string) string {
	return strings.ToLower(whitespaces.ReplaceAllString(strings.TrimSpace(value), " "))
}

// Evidence is what makes two cards one person: the emails and phones the
// card to be deleted shares with the kept card, as spelled on that card.
type Evidence struct {
	CardID string
	Emails []string
	Phones []string
}

// Empty reports whether the cards share nothing.
func (e Evidence) Empty() bool { return len(e.Emails) == 0 && len(e.Phones) == 0 }

// Map is the payload and preview shape.
func (e Evidence) Map() map[string]any {
	return map[string]any{"card_id": e.CardID, "emails": nonNil(e.Emails), "phones": nonNil(e.Phones)}
}

// Values lists the evidence for a sentence: "email a@example.com, phone ...".
func (e Evidence) Values() []string {
	out := make([]string, 0, len(e.Emails)+len(e.Phones))
	for _, value := range e.Emails {
		out = append(out, "email "+value)
	}
	for _, value := range e.Phones {
		out = append(out, "phone "+value)
	}
	return out
}

// EvidenceFromPayload reads the payload's `evidence` list, keyed by card id.
func EvidenceFromPayload(value any) map[string]Evidence {
	out := map[string]Evidence{}
	list, _ := value.([]any)
	for _, item := range list {
		entry, _ := item.(map[string]any)
		id := strings.TrimSpace(stringOf(entry["card_id"]))
		if id == "" {
			continue
		}
		out[id] = Evidence{CardID: id, Emails: stringsOf(entry["emails"]), Phones: stringsOf(entry["phones"])}
	}
	return out
}

// Shared is the evidence that other is the same person as keep.
func Shared(keep, other Card) Evidence {
	evidence := Evidence{CardID: other.ID, Emails: []string{}, Phones: []string{}}
	emails := keySet(keep.Emails, EmailKey)
	seen := map[string]bool{}
	for _, value := range other.Emails {
		if key := EmailKey(value); key != "" && emails[key] && !seen[key] {
			seen[key] = true
			evidence.Emails = append(evidence.Emails, strings.TrimSpace(value))
		}
	}
	phones := keySet(keep.Phones, DialKey)
	seen = map[string]bool{}
	for _, value := range other.Phones {
		if key := DialKey(value); key != "" && phones[key] && !seen[key] {
			seen[key] = true
			evidence.Phones = append(evidence.Phones, strings.TrimSpace(value))
		}
	}
	return evidence
}

// Conflict is a single-valued field the merged card spells differently from
// what the kept card will hold. The kept card's value wins; the other value
// is preserved in the kept card's note.
type Conflict struct {
	Field string
	Kept  string
	Other string
}

// Label is the field's name for a person.
func (c Conflict) Label() string { return scalarLabels[c.Field] }

// CardCheck is the rule applied to one card that would be deleted.
type CardCheck struct {
	CardID    string
	Shared    Evidence
	Losses    []string
	Conflicts []Conflict
}

// Map is the preview shape.
func (c CardCheck) Map() map[string]any {
	conflicts := make([]map[string]any, 0, len(c.Conflicts))
	for _, conflict := range c.Conflicts {
		conflicts = append(conflicts, map[string]any{"field": conflict.Field, "label": conflict.Label(), "kept": conflict.Kept, "other": conflict.Other})
	}
	return map[string]any{
		"card_id":       c.CardID,
		"shared_emails": nonNil(c.Shared.Emails),
		"shared_phones": nonNil(c.Shared.Phones),
		"would_lose":    nonNil(c.Losses),
		"conflicts":     conflicts,
	}
}

// Check is the rule applied to a whole merge.
type Check struct {
	Cards []CardCheck
	// Fill is the kept card's empty fields, filled from the merged cards
	// (the first card that has a value wins).
	Fill map[string]string
	// Problems are the reasons the merge must not run, one sentence each.
	Problems []string
}

// OK reports whether the merge may delete its cards.
func (c Check) OK() bool { return len(c.Problems) == 0 }

// Map is the preview shape.
func (c Check) Map() map[string]any {
	cards := make([]map[string]any, 0, len(c.Cards))
	for _, card := range c.Cards {
		cards = append(cards, card.Map())
	}
	return map[string]any{"ok": c.OK(), "problems": nonNil(c.Problems), "cards": cards}
}

// Evaluate applies the rule to keep and the cards to merge into it.
// overrides are the proposal's own scalar values, which win over both cards.
// recorded is the evidence stored when the merge was proposed, nil when the
// merge is being proposed now.
func Evaluate(keep Card, others []Card, overrides map[string]string, recorded map[string]Evidence) Check {
	check := Check{Fill: map[string]string{}}
	final := map[string]string{}
	for _, key := range ScalarKeys {
		if value := strings.TrimSpace(overrides[key]); value != "" {
			final[key] = value
		} else {
			final[key] = strings.TrimSpace(keep.Scalars[key])
		}
	}
	for _, other := range others {
		card := CardCheck{CardID: other.ID, Shared: Shared(keep, other), Losses: Losses(keep, other)}
		for _, key := range ScalarKeys {
			value := strings.TrimSpace(other.Scalars[key])
			switch {
			case value == "":
			case final[key] == "":
				final[key] = value
				check.Fill[key] = value
			case scalarKey(value) != scalarKey(final[key]):
				card.Conflicts = append(card.Conflicts, Conflict{Field: key, Kept: final[key], Other: value})
			}
		}
		check.Cards = append(check.Cards, card)

		if card.Shared.Empty() {
			check.Problems = append(check.Problems, fmt.Sprintf(
				"card %s shares no email or phone with the kept card %s; a matching name is not evidence that two cards are one person, so it will not be deleted",
				other.ID, keep.ID))
		}
		if recorded != nil {
			if problem := evidenceChange(other.ID, recorded, card.Shared); problem != "" {
				check.Problems = append(check.Problems, problem)
			}
		}
		if len(card.Losses) > 0 {
			problem := fmt.Sprintf(
				"deleting card %s would lose its %s, which the merge cannot copy onto the kept card %s; copy them onto the kept card (or remove them from %s) in Contacts, or keep %s instead, then propose the merge again",
				other.ID, joinPhrases(card.Losses), keep.ID, other.ID, other.ID)
			if other.HasPhoto && keep.HasPhoto {
				problem += " (both cards have a photo, a card holds one, and PDW cannot tell whether they match)"
			}
			check.Problems = append(check.Problems, problem)
		}
	}
	return check
}

// evidenceChange names what the proposal relied on that no longer holds.
func evidenceChange(cardID string, recorded map[string]Evidence, live Evidence) string {
	before, ok := recorded[cardID]
	if !ok || before.Empty() {
		return fmt.Sprintf("no shared email or phone was recorded for card %s when the merge was proposed; propose the merge again", cardID)
	}
	emails := keySet(live.Emails, EmailKey)
	phones := keySet(live.Phones, DialKey)
	var gone []string
	for _, value := range before.Emails {
		if !emails[EmailKey(value)] {
			gone = append(gone, "email "+value)
		}
	}
	for _, value := range before.Phones {
		if !phones[DialKey(value)] {
			gone = append(gone, "phone "+value)
		}
	}
	if len(gone) == 0 {
		return ""
	}
	return fmt.Sprintf(
		"the evidence for merging card %s changed after the merge was proposed: %s is no longer on both cards; propose the merge again against the cards as they are now",
		cardID, strings.Join(gone, ", "))
}

// Losses lists what deleting other would lose that the merge cannot copy
// onto keep, as phrases ("1 address", "a photo").
func Losses(keep, other Card) []string {
	var out []string
	count := func(values, have []string, singular, plural string) {
		kept := keySet(have, textKey)
		n := 0
		seen := map[string]bool{}
		for _, value := range values {
			key := textKey(value)
			if key == "" || kept[key] || seen[key] {
				continue
			}
			seen[key] = true
			n++
		}
		switch {
		case n == 1:
			out = append(out, "1 "+singular)
		case n > 1:
			out = append(out, fmt.Sprintf("%d %s", n, plural))
		}
	}
	count(other.Addresses, keep.Addresses, "address", "addresses")
	if birthday := strings.TrimSpace(other.Birthday); birthday != "" && textKey(birthday) != textKey(keep.Birthday) {
		out = append(out, "birthday")
	}
	count(other.Dates, keep.Dates, "date", "dates")
	count(other.RelatedNames, keep.RelatedNames, "related name", "related names")
	count(other.SocialProfiles, keep.SocialProfiles, "social profile", "social profiles")
	count(other.InstantMessages, keep.InstantMessages, "instant message account", "instant message accounts")
	if other.HasPhoto {
		out = append(out, "photo")
	}
	return out
}

// PreservedNote is the line the merge appends to the kept card's note so a
// differing name or job field on a deleted card is not lost; "" when none.
func PreservedNote(conflicts []Conflict) string {
	if len(conflicts) == 0 {
		return ""
	}
	parts := make([]string, 0, len(conflicts))
	for _, conflict := range conflicts {
		parts = append(parts, conflict.Label()+": "+conflict.Other)
	}
	return "Merged card: " + strings.Join(parts, "; ")
}

func joinPhrases(parts []string) string {
	switch len(parts) {
	case 0:
		return ""
	case 1:
		return parts[0]
	}
	return strings.Join(parts[:len(parts)-1], ", ") + " and " + parts[len(parts)-1]
}

func keySet(values []string, key func(string) string) map[string]bool {
	out := map[string]bool{}
	for _, value := range values {
		if k := key(value); k != "" {
			out[k] = true
		}
	}
	return out
}

func nonNil(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

func stringOf(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	return ""
}

func stringsOf(value any) []string {
	var out []string
	switch list := value.(type) {
	case []any:
		for _, item := range list {
			if text := strings.TrimSpace(stringOf(item)); text != "" {
				out = append(out, text)
			}
		}
	case []string:
		for _, item := range list {
			if text := strings.TrimSpace(item); text != "" {
				out = append(out, text)
			}
		}
	}
	return out
}
