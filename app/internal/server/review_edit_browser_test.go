package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/browsertest"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// The kinds edited in a form, in a real browser: on the card a chat frames, in
// the review inside an MCP App and on the web page, on a laptop and a phone.

// formKind is one kind with a form: how its request looks, what to do in the
// form, and what the queue then holds.
type formKind struct {
	name, provider, operation string
	payload, preview          map[string]any
	shows                     string   // something of the change the card says
	steps                     []string // in the form
	saved                     map[string]any
	after                     string // what the card says of it once saved
	wrong, refusal            string // a step the form refuses, and what it says
}

func set(label, value string) string {
	return fmt.Sprintf("set(%s, %s)", strconv.Quote(label), strconv.Quote(value))
}
func tick(label string) string { return fmt.Sprintf("tick(%s)", strconv.Quote(label)) }

func formKinds() []formKind {
	const file = "JVBERi0xLjQKMSAwIG9iago8PCAvVHlwZSAvQ2F0YWxvZyA+PgplbmRvYmoKdHJhaWxlcgo8PD4+CiUlRU9GCg=="
	at := func(when string) map[string]any {
		return map[string]any{"dateTime": when, "timeZone": "America/New_York"}
	}
	guests := []any{map[string]any{"email": "alex@example.com", "displayName": "Alex Rivera"}, map[string]any{"email": "jordan@example.com"}}
	event := map[string]any{"summary": "Example lunch", "location": "Room 1", "start": at("2027-01-05T12:00:00"), "end": at("2027-01-05T13:00:00"), "attendees": guests}
	eventPreview := func(more map[string]any) map[string]any {
		preview := map[string]any{"calendar_id": "primary", "send_updates": "all"}
		for key, value := range more {
			preview[key] = value
		}
		return map[string]any{"event": preview}
	}
	shared := func(email, role string, notify bool) map[string]any {
		return map[string]any{"permission_type": "user", "email_address": email, "role": role, "send_notification_email": notify}
	}
	contact := map[string]any{"operations": []any{map[string]any{"op": "update_contact", "client_op_id": "example-1", "resource_name": "people/example", "expected_etag": "etag-1", "update_person_fields": []any{"emailAddresses", "names"},
		"person": map[string]any{"resourceName": "people/example", "etag": "etag-1", "names": []any{map[string]any{"givenName": "Alex", "familyName": "Rivera", "displayName": "Alex Rivera"}},
			"emailAddresses": []any{map[string]any{"value": "alex@example.com", "type": "home", "displayName": "Alex", "metadata": map[string]any{"primary": true}}, map[string]any{"value": "old@example.com"}}}}}}
	return []formKind{
		{
			name: "print", provider: mutations.PrinterProvider, operation: mutations.PrinterPrintDocumentOperation,
			payload: map[string]any{"filename": "packet.pdf", "copies": 1, "sides": mutations.PrintLongEdge, "data_base64": file, "content_type": "application/pdf", "page_count": 6, "size_bytes": 64},
			preview: map[string]any{"print_document": map[string]any{"filename": "packet.pdf", "copies": 1, "sides": mutations.PrintLongEdge, "page_count": 6, "sheets": 3}},
			shows:   "packet.pdf",
			steps:   []string{"press('+')", "press('+')", set("Sides", mutations.PrintOneSided)},
			saved:   map[string]any{"copies": 3.0, "sides": mutations.PrintOneSided, "filename": "packet.pdf", "data_base64": file},
			wrong:   set("Copies", "0"), refusal: "enter a number from 1",
		},
		{
			name: "create", provider: "google_calendar", operation: mutations.CalendarCreateEventOperation,
			payload: map[string]any{"calendar_id": "primary", "send_updates": "all", "event": event}, preview: eventPreview(event), shows: "Room 1",
			steps: []string{set("Title", "Example dinner"), set("Starts time", "18:00"), set("Ends time", "19:30"), "press('Remove')", set("Add a guest", "sam@example.com"), "press('Add')"},
			saved: map[string]any{"event.summary": "Example dinner", "event.start.dateTime": "2027-01-05T18:00:00", "event.end.dateTime": "2027-01-05T19:30:00", "event.location": "Room 1",
				"event.attendees": []any{map[string]any{"email": "jordan@example.com"}, map[string]any{"email": "sam@example.com"}}},
			wrong: set("Title", " "), refusal: "Title must not be blank",
		},
		{
			name: "all-day", provider: "google_calendar", operation: mutations.CalendarCreateEventOperation,
			payload: map[string]any{"calendar_id": "primary", "send_updates": "all", "event": event}, preview: eventPreview(event), shows: "Example lunch",
			steps: []string{tick("Starts all day"), set("Ends date", "2027-01-06")},
			saved: map[string]any{"event.start": map[string]any{"date": "2027-01-05"}, "event.end": map[string]any{"date": "2027-01-07"}},
			wrong: set("Ends date", ""), refusal: "enter a date",
		},
		{
			name: "update", provider: "google_calendar", operation: mutations.CalendarUpdateEventOperation,
			payload: map[string]any{"calendar_id": "primary", "event_id": "event-1", "send_updates": "all", "patch": map[string]any{"summary": "Example lunch, moved", "location": "Room 2"}},
			preview: eventPreview(map[string]any{"event_id": "event-1", "summary": "Example lunch, moved", "location": "Room 2"}), shows: "Room 2",
			steps: []string{set("Title", "Example lunch, moved again"), tick("Location: Leave the event's own"), set("Guest emails", "none")},
			saved: map[string]any{"patch": map[string]any{"summary": "Example lunch, moved again"}, "send_updates": "none", "event_id": "event-1"},
			wrong: set("Title", ""), refusal: "Title must not be blank",
		},
		{
			name: "delete", provider: "google_calendar", operation: mutations.CalendarDeleteEventOperation,
			payload: map[string]any{"calendar_id": "primary", "event_id": "event-1", "send_updates": "all"}, preview: eventPreview(map[string]any{"event_id": "event-1"}), shows: "event-1",
			steps: []string{set("Guest emails", "externalOnly")}, saved: map[string]any{"send_updates": "externalOnly", "event_id": "event-1"},
		},
		{
			name: "thermostat", provider: mutations.ResideoProvider, operation: mutations.ResideoSetThermostatOperation,
			payload: map[string]any{"device_id": "device-1", "heat_setpoint": 68.0, "hold": "temporary"},
			preview: map[string]any{"thermostat": map[string]any{"device_id": "device-1", "heat_setpoint": 68.0, "hold": "temporary", "limits": map[string]any{"min_heat": 50.0, "max_heat": 80.0, "min_cool": 60.0, "max_cool": 90.0},
				"current": map[string]any{"name": "Example hallway", "indoor_temperature": 67.0, "heat_setpoint": 65.0, "system_mode": "Heat", "units": "Fahrenheit"}}},
			shows: "Example hallway",
			steps: []string{"press('−')", tick("Cool to: Leave as it is"), set("Cool to", "75.5"), set("Hold", "permanent")},
			saved: map[string]any{"heat_setpoint": 67.5, "cool_setpoint": 75.5, "hold": "permanent", "device_id": "device-1"},
			wrong: set("Heat to", "95"), refusal: "enter a number from 50 to 80",
		},
		{
			name: "purge", provider: "screen_timelapse", operation: mutations.ScreenTimelapsePurgeMomentOperation,
			payload: map[string]any{"device": "laptop", "captured_at": "2027-01-05T14:03:00Z", "reason": "an example"},
			preview: map[string]any{"screen_timelapse_purge": map[string]any{"device": "laptop", "captured_at": "2027-01-05T14:03:00Z", "displays": "all", "available_displays": []any{1, 2}, "removes_timeline": true, "descriptions": 2, "agent_runs": 1,
				"screenshots":        []any{map[string]any{"display_index": 1, "size_bytes": 1000, "storage_file_id": "file-1"}, map[string]any{"display_index": 2, "size_bytes": 1000, "storage_file_id": "file-2"}},
				"accessibility_tree": map[string]any{"storage_file_id": "file-3"}}},
			shows: "2 screenshots",
			steps: []string{set("Delete", "2"), "says('Deletes the screenshot of display 2 only and keeps display 1.') && says('This cannot be undone')"},
			saved: map[string]any{"display_index": 2.0, "device": "laptop", "captured_at": "2027-01-05T14:03:00Z"},
			after: "1 screenshot\n",
		},
		{
			name: "filter", provider: "gmail", operation: mutations.GmailCreateFilterOperation,
			payload: map[string]any{"criteria": map[string]any{"from": "shop@example.com"}, "action": map[string]any{"skip_inbox": true, "add_labels": []any{"Example Label"}}},
			preview: map[string]any{"gmail_filter": map[string]any{"kind": "create", "warnings": []any{}, "rule": map[string]any{"text": "From shop@example.com → skip inbox"}}},
			shows:   "From shop@example.com",
			steps: []string{set("From", "store@example.com"), tick("Skip inbox"), tick("Mark read"), set("Category", "updates"), set("Size", "larger"), tick("Size in bytes: Any size"), set("Size in bytes", "1048576"),
				set("Add labels 1", "Second Label"), tick("Add to Add labels"), set("Add labels 2", "Third Label")},
			saved: map[string]any{"criteria": map[string]any{"from": "store@example.com", "size": 1048576, "size_comparison": "larger"},
				"action": map[string]any{"add_labels": []any{"Second Label", "Third Label"}, "category": "updates", "mark_read": true}},
			after: "From store@example.com, Larger than 1 MB → mark read, label \"Second Label\", label \"Third Label\", categorize as Updates",
			wrong: set("From", strings.Repeat("x", 1501)), refusal: "From is 1501 characters",
		},
		{
			name: "label", provider: "gmail", operation: mutations.GmailCreateLabelOperation,
			payload: map[string]any{"name": "Example Label"}, preview: map[string]any{"gmail_label": map[string]any{"kind": "create", "name": "Example Label", "warnings": []any{}}},
			shows: "Example Label",
			steps: []string{set("Name", "Example/Label"), tick("Color: Gmail's default"), tick("Background #16a766"), tick("Text #ffffff"), set("In label list", "labelShowIfUnread")},
			saved: map[string]any{"name": "Example/Label", "color": map[string]any{"background_color": "#16a766", "text_color": "#ffffff"}, "label_list_visibility": "labelShowIfUnread"},
			after: "Show if unread",
			wrong: tick("Color: Gmail's default"), refusal: "choose a background and a text color",
		},
		{
			name: "contact", provider: "google_people", operation: mutations.ContactsBatchMutationOperation,
			payload: contact, preview: map[string]any{"operations": []any{func() map[string]any {
				view := map[string]any{"op_index": 0, "contact_found": true, "etag_is_current": true, "before": map[string]any{"emailAddresses": []any{map[string]any{"value": "before@example.com", "displayName": "Alex"}}}}
				operation := contact["operations"].([]any)[0].(map[string]any)
				for key, value := range operation {
					view[key] = value
				}
				view["after"] = operation["person"]
				return view
			}()}},
			shows: "before@example.com",
			steps: []string{set("Emails 1 Email", "alexis@example.com"), set("Emails 1 Label", "work"), tick("Remove Emails 2"), tick("Add to Emails"), set("Emails 3 Email", "sam@example.com"),
				set("Name 1 First", "Alexis")},
			saved: map[string]any{"operations": []any{map[string]any{"op": "update_contact", "client_op_id": "example-1", "resource_name": "people/example", "expected_etag": "etag-1", "update_person_fields": []any{"emailAddresses", "names"},
				"person": map[string]any{"resourceName": "people/example", "etag": "etag-1", "names": []any{map[string]any{"givenName": "Alexis", "familyName": "Rivera", "displayName": "Alexis Rivera"}},
					"emailAddresses": []any{map[string]any{"value": "alexis@example.com", "type": "work", "displayName": "Alex", "metadata": map[string]any{"primary": true}}, map[string]any{"value": "sam@example.com"}}}}}},
			after: "alexis@example.com “Alex” (work); sam@example.com",
			wrong: set("Emails 1 Email", "alex"), refusal: "Not an email address: alex",
		},
		{
			name: "folder", provider: mutations.GoogleDriveProvider, operation: mutations.GoogleDriveCreateFolderOperation,
			payload: map[string]any{"name": "Example", "parent_id": "folder-1", "initial_permissions": []any{shared("alex@example.com", "writer", true), shared("jordan@example.com", "reader", true)}},
			preview: map[string]any{"google_drive": map[string]any{"name": "Example", "parent_id_name": "Example parent"}}, shows: "jordan@example.com",
			steps: []string{set("Name", "Example folder"), set("Shared with 1 Access", "reader"), tick("Shared with 1 Email them"), tick("Remove Shared with 2")},
			saved: map[string]any{"name": "Example folder", "parent_id": "folder-1", "initial_permissions": []any{shared("alex@example.com", "reader", false)}},
			after: "alex@example.com · Can view · Gets no email", wrong: set("Name", " "), refusal: "Name must not be blank",
		},
		{
			name: "policy", provider: mutations.PolicyChangeProvider, operation: mutations.PolicyChangeOperation,
			payload: map[string]any{"action": "put_policy", "policy": map[string]any{"id": "example-heating", "operation": mutations.ResideoSetThermostatOperation, "account": "home",
				"match": map[string]any{"device_id": map[string]any{"in": []any{"device-1"}}, "heat_setpoint": map[string]any{"min": 55, "max": 72}}, "deny": map[string]any{},
				"limits": map[string]any{"max_per_day": 8, "max_per_hour": 1}, "mode": "dry_run", "valid_from": "2027-01-05T05:00:00Z", "valid_until": "2027-04-05T04:00:00Z"}},
			preview: map[string]any{"policy_change": map[string]any{"narrowing": false, "summary": "creates policy example-heating", "widens": []any{"a new policy"}, "diff": []any{}, "base": "policy:none"}},
			shows:   "creates policy example-heating",
			steps: []string{set("Changes a day", "6"), tick("Minutes between changes: No limit"), set("Minutes between changes", "30"), set("Applies when 2 At least", "58"), tick("Add to Applies when"), set("Applies when 3 Setting", "hold"), set("Applies when 3 One of", "permanent"),
				tick("Add to Refused when"), set("Refused when 1 Setting", "heat_setpoint"), set("Refused when 1 Below", "50"), set("Mode", "enforce"), set("Ends date", "2027-03-05"), set("Ends time zone", "America/New_York"), set("Ends time", "00:00")},
			saved: map[string]any{"action": "put_policy", "policy": map[string]any{"id": "example-heating", "operation": mutations.ResideoSetThermostatOperation, "account": "home",
				"match": map[string]any{"device_id": map[string]any{"in": []any{"device-1"}}, "heat_setpoint": map[string]any{"min": 58, "max": 72}, "hold": map[string]any{"in": []any{"permanent"}}}, "deny": map[string]any{"heat_setpoint": map[string]any{"below": 50}},
				"limits": map[string]any{"max_per_day": 6, "max_per_hour": 1, "min_interval_minutes": 30}, "mode": "enforce", "valid_from": "2027-01-05T05:00:00Z", "valid_until": "2027-03-05T05:00:00Z"}},
			wrong: set("Applies when 2 At least", "80"), refusal: "min is above max",
		},
	}
}

func formKindNamed(name string) formKind {
	kinds := formKinds()
	return kinds[slices.IndexFunc(kinds, func(k formKind) bool { return k.name == name })]
}

func (k formKind) request(id string) mutations.Request {
	r := messageRequest(id, "slack")
	r.Title = "Example " + k.name
	m := &r.Mutations[0]
	m.Provider, m.Operation, m.Title, m.Account = k.provider, k.operation, r.Title, "user@example.com"
	if k.provider == mutations.PolicyChangeProvider {
		m.Account, m.Reason = mutations.PolicyChangeAccount, "an example"
	}
	// As the queue holds them, not shared between requests.
	for from, to := range map[*map[string]any]*map[string]any{&k.payload: &m.Payload, &k.preview: &m.Preview} {
		raw, _ := json.Marshal(*from)
		*to = nil
		_ = json.Unmarshal(raw, to)
	}
	return r
}

// holds fails unless the queue has what the form was given.
func (k formKind) holds(t *testing.T, r mutations.Request) {
	t.Helper()
	for path, want := range k.saved {
		var got any = r.Mutations[0].Payload
		for _, key := range strings.Split(path, ".") {
			object, _ := got.(map[string]any)
			got = object[key]
		}
		a, _ := json.Marshal(got)
		b, _ := json.Marshal(want)
		if string(a) != string(b) {
			t.Errorf("%s: %s = %s, want %s", k.name, path, a, b)
		}
	}
}

// formHelpers add to frameHelpers what fills in a form.
const formHelpers = `
const field = (label) => [...document.querySelectorAll("[aria-label]")].find((e) => e.getAttribute("aria-label") === label && shown(e));
const tell = (e, type) => e.dispatchEvent(new Event(type, { bubbles: true }));
const set = (label, value) => { const e = field(label); if (!e) return false; e.value = value; tell(e, "input"); tell(e, "change"); return e.value === value; };
const tick = (label) => { const e = field(label); if (!e) return false; e.click(); return true; };
const fits = () => document.documentElement.scrollWidth <= innerWidth;
`

// reviewScreen is a page that shows a request: act does one thing on it once,
// and see waits until something holds.
type reviewScreen struct{ act, see func(what, expression string) }

func (s reviewScreen) fill(k formKind) {
	s.see(k.name+" in full", "says("+strconv.Quote(k.shows)+")")
	s.see(k.name+" to fit", "fits()")
	s.act("the form", "press('Edit this change')")
	if k.wrong != "" {
		s.act("a wrong value", k.wrong)
		s.act("a save", "press('Save changes')")
		s.see("the refusal", "says("+strconv.Quote(k.refusal)+") && !says('Saved changes.')")
		s.act("the form as it was", "press('Revert')")
	}
	for _, step := range k.steps {
		s.act(step, step)
	}
	s.see("a form that fits", "fits() && !!button('Save changes')")
}

// saysAsSaved waits for the card to read as the edit left it.
func (s reviewScreen) saysAsSaved(k formKind) {
	if k.after != "" {
		s.see(k.name+" as it was saved", "says("+strconv.Quote(k.after)+")")
	}
}

func TestEveryFormWorksOnTheFramedCardInABrowser(t *testing.T) {
	t.Parallel()
	for screen, size := range screens {
		t.Run(screen, func(t *testing.T) {
			t.Parallel()
			var requests []mutations.Request
			for _, k := range formKinds() {
				requests = append(requests, k.request(k.name))
			}
			c := openFramedCard(t, browsertest.Open, requests...)
			c.page.Resize(size[0], size[1])
			inPDW := func(expression string) string {
				return "(() => { if (!location.pathname.endsWith('/card')) return false; " + frameHelpers + formHelpers + "return " + expression + "; })()"
			}
			page := reviewScreen{
				act: func(what, expression string) { t.Helper(); c.page.ActInFrame(what, inPDW(expression)) },
				see: func(what, expression string) { t.Helper(); c.page.WaitForFrame(what, inPDW(expression)) },
			}
			for i, k := range formKinds() {
				c.show(k.name)
				if i == 0 {
					c.signIn(muxAPITestSecret)
				}
				page.fill(k)
				page.act("the save", "press('Save changes')")
				page.see("it saved", "says('Saved changes.') && !!button('Approve')")
				page.saysAsSaved(k)
				k.holds(t, c.store.get(k.name))
				c.hears(k.name, "pending_review")
				page.act("the approval", "press('Approve')")
				page.act("the confirmation", "press('Confirm approve: it runs')")
				c.hears(k.name, "approved")
			}
			c.page.NoProblems(screen)
		})
	}
}

func TestEveryFormSavesAndApprovesInAChatsCardInABrowser(t *testing.T) {
	t.Parallel()
	for screen, size := range screens {
		t.Run(screen, func(t *testing.T) {
			t.Parallel()
			var requests []mutations.Request
			for _, k := range formKinds() {
				requests = append(requests, k.request(k.name))
			}
			c := openChat(t, requests...)
			c.page.Resize(size[0], size[1])
			inPDW := func(expression string) string {
				return "(() => { if (!location.pathname.startsWith(" + strconv.Quote(mutations.InlineReviewPath) + ")) return false; " + frameHelpers + formHelpers + "return " + expression + "; })()"
			}
			page := reviewScreen{
				act: func(what, expression string) { t.Helper(); c.page.ActInFrame(what, inPDW(expression)) },
				see: func(what, expression string) { t.Helper(); c.page.WaitForFrame(what, inPDW(expression)) },
			}
			for _, k := range formKinds() {
				c.show(k.name)
				c.inView("the plain list to make way", "getComputedStyle(document.getElementById('mutations')).display === 'none'")
				page.fill(k)
				if k.name == "policy" {
					// What it was judged to be is seen before it can be approved.
					decided := len(c.store.decided())
					page.act("the save", "!button('Save & Approve') && press('Save & judge again')")
					page.see("the new verdict", "says('judged again as edited') && !!button('Approve')")
					if got := len(c.store.decided()); got != decided {
						t.Fatalf("saving a policy decided: %v", c.store.decided())
					}
					page.act("the approval", "press('Approve')")
					page.act("the confirmation", "press('Confirm approve: it runs')")
				} else {
					page.act("the approval", "press('Save & Approve')")
					page.act("the confirmation", "press('Confirm save & approve: it runs')")
				}
				page.see("the approval", "says('Approved. It runs shortly.')")
				page.saysAsSaved(k)
				k.holds(t, c.store.get(k.name))
			}
			if got := len(c.store.decided()); got != len(formKinds()) {
				t.Errorf("%d decisions", got)
			}
			c.page.NoProblems(screen)
		})
	}
}

// A form is as careful with what is typed as a message is: a request changed
// elsewhere is not overwritten, and the typed values stay to copy.
func TestAFormSurvivesAChangeElsewhereInABrowser(t *testing.T) {
	t.Parallel()
	k := formKinds()[1]
	c := openChat(t, k.request("changed"))
	inPDW := func(expression string) string {
		return "(() => { if (!location.pathname.startsWith(" + strconv.Quote(mutations.InlineReviewPath) + ")) return false; " + frameHelpers + formHelpers + "return " + expression + "; })()"
	}
	act := func(what, expression string) { t.Helper(); c.page.ActInFrame(what, inPDW(expression)) }
	see := func(what, expression string) { t.Helper(); c.page.WaitForFrame(what, inPDW(expression)) }
	c.show("changed")
	act("the form", "press('Edit this change')")
	act("a title", set("Title", "Mine"))
	c.store.set("changed", func(r *mutations.Request) { r.Revision++ })
	act("the save", "press('Save changes')")
	see("the conflict", "says('changed elsewhere') && field('Title').value === 'Mine' && !!button('Drop my text and reload')")
	if got := c.store.get("changed"); got.Revision != 2 {
		t.Errorf("the edit was stored over a newer version: %d", got.Revision)
	}
	act("the reload", "press('Drop my text and reload')")
	see("the latest", "!field('Title') && !!button('Edit this change')")
}

// The web page keeps what is typed in one change while another is saved, saves
// both before it approves, and names the version it approves.
func TestTheWebPageKeepsEveryFormWhileOneIsSavedInABrowser(t *testing.T) {
	t.Parallel()
	for screen, size := range screens {
		t.Run(screen, func(t *testing.T) {
			t.Parallel()
			kinds := formKinds()
			r := kinds[0].request("req-1")
			for i, k := range kinds[1:] {
				m := k.request("req-1").Mutations[0]
				m.ID = fmt.Sprintf("mut-%d", i+2)
				r.Mutations = append(r.Mutations, m)
			}
			r.Mutations = append(r.Mutations, func() mutations.Mutation {
				m := messageRequest("req-1", "slack").Mutations[0]
				m.ID = "mut-slack"
				return m
			}())
			r.MutationCount, r.PendingMutationCount = len(r.Mutations), len(r.Mutations)
			c := openFramedCard(t, browsertest.Open, r)
			c.page.Resize(size[0], size[1])
			c.page.Goto(cardPDWOrigin + "/mutation-review/requests/req-1#token=" + muxAPITestSecret)
			on := func(expression string) string {
				return "(() => { " + frameHelpers + formHelpers + "const card = (n) => document.querySelectorAll('.mv .mut')[n]; const within = (n, label) => [...card(n).querySelectorAll('button')].find((b) => b.textContent === label && shown(b)); return " + expression + "; })()"
			}
			act := func(what, expression string) { t.Helper(); c.page.WaitFor(what, on(expression)) }
			act("the print form", "within(0, 'Edit this change') && (within(0, 'Edit this change').click(), true)")
			act("copies", set("Copies", "4"))
			act("the message", "write('Typed and not saved')")
			act("Save & Approve", "[...document.querySelectorAll('button')].some((b) => b.textContent.startsWith('Save & Approve'))")
			act("the save of one", "(within(0, 'Save changes').click(), true)")
			c.page.Until("the save", func() bool { return c.store.get("req-1").Revision == 2 })
			act("the other text", "!field('Copies') && typed() === 'Typed and not saved' && !!within(0, 'Edit this change')")
			if got := c.store.get("req-1"); got.Mutations[len(got.Mutations)-1].Payload["text"] != "First draft" {
				t.Error("the other change was saved too")
			}
			c.page.Eval("window.confirm = () => true")
			act("the approval", "(() => { const b = [...document.querySelectorAll('button')].find((b) => b.textContent.startsWith('Save & Approve')); if (!b) return false; b.click(); return true; })()")
			c.page.Until("the approval", func() bool { return len(c.store.decided()) == 1 })
			if got := c.store.get("req-1"); got.Mutations[len(got.Mutations)-1].Payload["text"] != "Typed and not saved" || fmt.Sprint(got.Mutations[0].Payload["copies"]) != "4" {
				t.Errorf("approved without an edit: %v copies, %v", got.Mutations[0].Payload["copies"], got.Mutations[len(got.Mutations)-1].Payload)
			}
			c.page.NoProblems(screen)
		})
	}
}

// readOnlyKinds are the kinds with nothing sensible to edit.
var readOnlyKinds = []string{
	"gmail.archive_threads", "gmail.unarchive_threads", "gmail.delete_filter", "gmail.delete_label",
	"slack.mark_conversation_read", "apple_messages.mark_read", "apple_messages.send_message",
	"google_drive.remove_permission", "onepassword.get_credential",
}

// readOnlyRequests is one request of each kind with no form, named after it.
func readOnlyRequests() []mutations.Request {
	var requests []mutations.Request
	for _, operation := range readOnlyKinds {
		r := formKinds()[0].request(operation)
		m := &r.Mutations[0]
		m.Provider, m.Operation = strings.Split(operation, ".")[0], operation
		m.Payload = map[string]any{"thread_id": "thread-1", "conversation_id": "D1", "title": "Example", "name": "Example"}
		m.Preview = map[string]any{}
		requests = append(requests, r)
	}
	return requests
}

const readOnlyNote = "Nothing to edit"

// moreFormKinds are the kinds whose forms use only the widgets formKinds fill
// in, as a card has to draw them. Their rules are tested in the mutations
// package.
func moreFormKinds() []formKind {
	person := map[string]any{"names": []any{map[string]any{"givenName": "Alex", "familyName": "Rivera"}}}
	card := map[string]any{"given_name": "Alex", "emails": []any{map[string]any{"label": "home", "value": "alex@example.com"}}}
	kind := func(operation, shows string, payload, preview map[string]any) formKind {
		provider := strings.Split(operation, ".")[0]
		return formKind{name: operation, provider: provider, operation: operation, payload: payload, preview: preview, shows: shows}
	}
	contact := func(action string) map[string]any {
		return map[string]any{"contact": map[string]any{"action": action, "name": "Alex", "contact": card, "changes": []any{"given_name"}}}
	}
	return []formKind{
		kind(mutations.GmailModifyThreadLabelsOperation, "Example Label", map[string]any{"thread_ids": []any{"thread-1"}, "add_labels": []any{"Example Label"}}, nil),
		kind(mutations.GmailReplaceFilterOperation, "Example rule", map[string]any{"filter_id": "filter-1", "criteria": map[string]any{"from": "a@example.com"}, "action": map[string]any{"star": true}},
			map[string]any{"gmail_filter": map[string]any{"rule": map[string]any{"text": "Example rule"}, "previous_rule": map[string]any{"text": "Earlier rule"}}}),
		kind(mutations.GmailUpdateLabelOperation, "Example Renamed", map[string]any{"label": "Example Label", "label_id": "Label_7", "expected_name": "Example Label", "new_name": "Example Renamed"}, nil),
		{name: mutations.GooglePeopleContactsOperation, provider: "google_people", operation: mutations.GooglePeopleContactsOperation, shows: "Alex Rivera",
			payload: map[string]any{"operations": []any{map[string]any{"op": "create_contact", "client_op_id": "example-1", "person": person}}}},
		kind(mutations.AppleNotesCreateNoteOperation, "Example words", map[string]any{"name": "Example", "folder": "Example", "body": "Example words"}, nil),
		kind(mutations.AppleNotesUpdateNoteOperation, "Example words", map[string]any{"note_id": "note-1", "append_body": "Example words"}, nil),
		kind(mutations.AppleContactsCreateContactOperation, "alex@example.com", map[string]any{"contact": card}, contact("create")),
		kind(mutations.AppleContactsUpdateContactOperation, "alex@example.com", map[string]any{"card_id": "00000000-0000-4000-8000-0000000000A1:ABPerson", "contact": card, "remove": map[string]any{}}, contact("update")),
		kind(mutations.AppleContactsMergeContactsOperation, "alex@example.com", map[string]any{"keep_card_id": "00000000-0000-4000-8000-0000000000A1:ABPerson", "merge_card_ids": []any{"00000000-0000-4000-8000-0000000000A2:ABPerson"}, "contact": card}, contact("merge")),
		kind(mutations.GoogleDriveUploadFileOperation, "report.txt", map[string]any{"name": "report.txt", "parent_id": "folder-1", "sha256": "x", "size_bytes": 5, "mime_type": "text/plain", "staging_key": "pending/x"}, nil),
		kind(mutations.GoogleDriveAddPermissionOperation, "alex@example.com", map[string]any{"file_id": "file-1", "permission_type": "user", "email_address": "alex@example.com", "role": "reader", "send_notification_email": false}, nil),
		kind(mutations.GoogleDriveUpdatePermissionOperation, "alex@example.com", map[string]any{"file_id": "file-1", "permission_id": "p-1", "permission_type": "user", "email_address": "alex@example.com", "role": "reader", "expected_role": "writer"}, nil),
	}
}

// A kind with no form is still drawn whole and decided, and says why there is
// nothing to edit.
func TestAKindWithNoFormSaysWhyInABrowser(t *testing.T) {
	t.Parallel()
	c := openChat(t, readOnlyRequests()...)
	for _, operation := range readOnlyKinds {
		c.show(operation)
		// Read once drawn, so that every kind that is wrong is named.
		got, _ := c.page.FrameValue(operation, "(() => { if (!location.pathname.endsWith("+strconv.Quote("/"+operation)+")) return null; "+frameHelpers+
			"if (!button('Approve') || !button('Reject')) return null; return (button('Edit this change') || button('Edit') ? 'HAS A FORM ' : '') + document.body.innerText; })()").(string)
		if !strings.Contains(got, readOnlyNote) || strings.Contains(got, "HAS A FORM") {
			t.Errorf("%s, want %q:\n%s", operation, readOnlyNote, got)
		}
	}
	c.page.NoProblems("read-only kinds")
}

// Every kind is on the framed card and on the web page as whole as it is in a
// chat, before Approve is, and without the edit form's code.
func TestEveryKindIsDrawnOnTheCardAndTheWebPageInABrowser(t *testing.T) {
	t.Parallel()
	shows := map[string]string{}
	requests := readOnlyRequests()
	for _, operation := range readOnlyKinds {
		shows[operation] = readOnlyNote
	}
	hasForm := map[string]bool{}
	for _, k := range append(formKinds(), moreFormKinds()...) {
		requests, shows[k.name], hasForm[k.name] = append(requests, k.request(k.name)), k.shows, true
	}
	for _, kind := range cardKinds {
		requests, shows[kind] = append(requests, messageRequest(kind, kind)), "First draft"
	}
	c := openFramedCard(t, browsertest.Open, requests...)
	var asked atomic.Int64
	c.serveForm(func(w http.ResponseWriter, r *http.Request) { asked.Add(1); http.NotFound(w, r) })
	const drawn = "return (document.querySelector('.mut, .slack-review-row, .composer') ? '' : 'NO CARD ') + document.body.innerText + ' ' + typed(); })()"
	check := func(where, id string, got any) {
		t.Helper()
		text, _ := got.(string)
		if !strings.Contains(text, shows[id]) || strings.Contains(text, "NO CARD") || strings.Contains(text, "could not be shown") || strings.Contains(text, "Edit this change") != hasForm[id] {
			t.Errorf("%s on %s, want %q:\n%s", id, where, shows[id], text)
		}
	}
	first := true
	for id := range shows {
		c.show(id)
		if first {
			c.signIn(muxAPITestSecret)
			first = false
		}
		check("the card", id, c.page.FrameValue(id+" on the card", "(() => { if (!location.pathname.endsWith("+strconv.Quote("/"+id+"/card")+")) return null; "+frameHelpers+"if (!button('Approve')) return null; "+drawn))
	}
	for id := range shows {
		c.page.Goto(cardPDWOrigin + "/mutation-review/requests/" + id + "#token=" + muxAPITestSecret)
		check("the web page", id, c.page.FrameValue(id+" on the web page", "(() => { if (!location.pathname.endsWith("+strconv.Quote("/requests/"+id)+")) return null; "+frameHelpers+"if (!button('Approve 1')) return null; "+drawn))
	}
	if asked.Load() != 0 {
		t.Errorf("the form's code was asked for %d times to draw", asked.Load())
	}
	c.page.NoProblems("every kind")
}

// Conversations that get the same labels are drawn together and edited one at a
// time. The one that is saved moves to a card of its own, and what is typed for
// the other is still there.
func TestConversationsDrawnTogetherAreEditedOneAtATimeInABrowser(t *testing.T) {
	t.Parallel()
	for screen, size := range screens {
		for where, address := range map[string]string{"card": "", "web page": cardPDWOrigin + "/mutation-review/requests/threads#token=" + muxAPITestSecret} {
			t.Run(screen+" "+where, func(t *testing.T) {
				t.Parallel()
				r := moreFormKinds()[0].request("threads")
				second := moreFormKinds()[0].request("threads").Mutations[0]
				second.ID, second.Payload["thread_ids"] = "mut-2", []any{"thread-2"}
				r.Mutations = append(r.Mutations, second)
				r.MutationCount, r.PendingMutationCount = 2, 2
				c := openFramedCard(t, browsertest.Open, r)
				c.page.Resize(size[0], size[1])
				path := "/requests/threads"
				if address == "" {
					path += "/card"
					c.show("threads")
					c.signIn(muxAPITestSecret)
				} else {
					c.page.Goto(address)
				}
				in := func(expression string) string {
					return "(() => { if (!location.pathname.endsWith(" + strconv.Quote(path) + ")) return false; " + frameHelpers + formHelpers +
						"const fields = () => [...document.querySelectorAll('[aria-label=\"Add labels 1\"]')].filter(shown); const cards = () => document.querySelectorAll('.mut.gmail').length; return " + expression + "; })()"
				}
				act := func(what, expression string) { t.Helper(); c.page.ActInFrame(what, in(expression)) }
				see := func(what, expression string) { t.Helper(); c.page.WaitForFrame(what, in(expression)) }
				see("one card for both", "cards() === 1 && [...document.querySelectorAll('button')].filter((b) => b.textContent === 'Edit this change' && shown(b)).length === 2")
				act("the first form", "press('Edit this change')")
				see("it", "fields().length === 1")
				act("the second form", "press('Edit this change')")
				see("both, side by side", "fields().length === 2 && fits()")
				act("the labels", "(fields().forEach((e, i) => { e.value = 'Typed ' + (i + 1); tell(e, 'input'); }), true)")
				act("the save of the first", "press('Save changes')")
				c.page.Until("the save", func() bool { return c.store.get("threads").Revision == 2 })
				see("a card each, and the text of the other", "cards() === 2 && fields().length === 1 && fields()[0].value === 'Typed 2' && says('+ Typed 1')")
				got := c.store.get("threads").Mutations
				if a, b := fmt.Sprint(got[0].Payload["add_labels"]), fmt.Sprint(got[1].Payload["add_labels"]); a != "[Typed 1]" || b != "[Example Label]" {
					t.Errorf("saved %s and %s", a, b)
				}
				act("the save of the other", "press('Save changes')")
				c.page.Until("the save", func() bool { return c.store.get("threads").Revision == 3 })
				see("both as saved", "fields().length === 0 && says('+ Typed 1') && says('+ Typed 2')")
				c.page.NoProblems(where)
			})
		}
	}
}

func (c *framedCard) serveForm(handler http.HandlerFunc) { c.form.Store(&handler) }

// The form's code comes when a form is opened. While it is on its way, and when
// it does not come, the change stays drawn whole, what Approve would run is what
// is on show, and nothing offers to save.
func TestAFormThatIsLateOrFailsLeavesTheChangeWholeInABrowser(t *testing.T) {
	t.Parallel()
	for where, address := range map[string]string{"card": "", "web page": cardPDWOrigin + "/mutation-review/requests/thermostat#token=" + muxAPITestSecret} {
		t.Run(where, func(t *testing.T) {
			t.Parallel()
			k := formKinds()[5]
			c := openFramedCard(t, browsertest.Open, k.request(k.name))
			path := "/requests/thermostat"
			approve := "[...document.querySelectorAll('button')].find((b) => /^Approve/.test(b.textContent) && shown(b) && !b.disabled)"
			if address == "" {
				path += "/card"
				c.show(k.name)
				c.signIn(muxAPITestSecret)
			} else {
				c.page.Goto(address)
			}
			in := func(expression string) string {
				return "(() => { if (!location.pathname.endsWith(" + strconv.Quote(path) + ")) return false; " + frameHelpers + formHelpers + "return " + expression + "; })()"
			}
			act := func(what, expression string) { t.Helper(); c.page.ActInFrame(what, in(expression)) }
			see := func(what, expression string) { t.Helper(); c.page.WaitForFrame(what, in(expression)) }
			whole := "says('Example hallway') && says('68°') && !button('Save changes') && !!" + approve

			failing := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
			})
			c.serveForm(failing)
			act("the form", "press('Edit this change')")
			see("the failure", "says('The form could not be loaded') && !!button('Edit this change') && "+whole)
			if got := c.store.get(k.name); got.Revision != 1 || len(c.store.decided()) != 0 {
				t.Error("a form that failed changed the request")
			}
			_ = c.page.Problems() // the refused script, as meant

			// Pressed again, the same page asks again; this time the answer is slow.
			asked, arrive := make(chan struct{}, 1), make(chan struct{})
			c.serveForm(func(w http.ResponseWriter, r *http.Request) {
				asked <- struct{}{}
				select {
				case <-arrive:
				case <-r.Context().Done():
				}
				c.pdw.ServeHTTP(w, r)
			})
			act("the form", "press('Edit this change')")
			<-asked
			see("the wait", "!!button('Opening the form…') && "+whole)
			close(arrive)
			for _, step := range k.steps {
				act(step, step)
			}
			see("an edit that is not saved", "/^Save & Approve/.test([...document.querySelectorAll('button')].find((b) => /Approve/.test(b.textContent) && shown(b)).textContent)")
			act("the save", "press('Save changes')")
			c.page.Until("the save", func() bool { return c.store.get(k.name).Revision == 2 })
			k.holds(t, c.store.get(k.name))
			c.page.NoProblems(where)
		})
	}
}

// The messages an email replies to are read as they are opened, and can be after
// the email is edited as well as before.
func TestAnEarlierMessageOpensBeforeAndAfterAnEditInABrowser(t *testing.T) {
	t.Parallel()
	for where, save := range map[string]string{"card": "Save changes", "web page": "Save email changes"} {
		t.Run(where, func(t *testing.T) {
			t.Parallel()
			r := messageRequest("reply", "email")
			m := &r.Mutations[0]
			m.Payload["message"].(map[string]any)["reply_to_thread_id"] = "thread-1"
			m.Preview = map[string]any{"reply_threads": []any{map[string]any{"thread_id": "thread-1", "subject": "Example", "message_count": 2, "messages": []any{
				map[string]any{"message_id": "m0", "from_name": "Friend", "from_address": "friend@example.com", "body_html": "<p>Earlier words</p>", "preview_text": "hello", "internal_date": "2026-01-01T10:00:00Z"},
				map[string]any{"message_id": "m1", "from_name": "Friend", "from_address": "friend@example.com", "body_html": `<p>Last words</p><div class="gmail_quote">Quoted words</div>`, "preview_text": "hi", "internal_date": "2026-01-02T10:00:00Z"},
			}}}}
			c := openFramedCard(t, browsertest.Open, r)
			var asked atomic.Int64
			// The web page reads the request again once it has drawn what it
			// saved. That answer waits here until the messages are open.
			confirm := make(chan struct{})
			pdw := c.pdw
			c.pdw = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/thread-message") {
					asked.Add(1)
				}
				if where == "web page" && r.Method == http.MethodGet && r.URL.Path == mutations.APIPath+"/requests/reply" && c.store.get("reply").Revision == 2 {
					select {
					case <-confirm:
					case <-r.Context().Done():
					}
				}
				pdw.ServeHTTP(w, r)
			})
			path := "/requests/reply"
			if where == "card" {
				path += "/card"
				c.show("reply")
				c.signIn(muxAPITestSecret)
			} else {
				c.page.Goto(cardPDWOrigin + "/mutation-review/requests/reply#token=" + muxAPITestSecret)
			}
			in := func(expression string) string {
				return "(() => { if (!location.pathname.endsWith(" + strconv.Quote(path) + ")) return false; " + frameHelpers +
					"const mail = () => [...document.querySelectorAll('.gmsg iframe')].map((f) => f.srcdoc).join(' ');" +
					"const refreshing = () => /refreshing/.test(document.getElementById('stats')?.textContent); return " + expression + "; })()"
			}
			see := func(what, expression string) { t.Helper(); c.page.WaitForFrame(what, in(expression)) }
			openAll := func(when string, reads int64) {
				t.Helper()
				see("the thread closed "+when, "document.querySelectorAll('.gmsg').length === 2 && !mail().includes('Earlier words') && !mail().includes('Quoted words')")
				see("every message "+when, "(document.querySelectorAll('.reply-context details:not([open])').forEach((d) => { d.open = true; }), ['Earlier words', 'Last words', 'Quoted words'].every((words) => mail().includes(words)))")
				if got := asked.Load(); got != reads {
					t.Errorf("%s: %d reads of a message, want %d", when, got, reads)
				}
			}
			see("the draft", "typed() === 'First draft'")
			openAll("before the edit", 2)
			see("the editor", "write('Second draft')")
			c.page.ActInFrame("the save", in("press("+strconv.Quote(save)+")"))
			c.page.Until("the save", func() bool { return c.store.get("reply").Revision == 2 })
			see("the saved draft", "typed() === 'Second draft'")
			if where == "web page" {
				see("the request being read again", "refreshing()")
			}
			openAll("after the edit", 4)
			close(confirm)
			see("the messages still open", "!refreshing() && ['Earlier words', 'Last words', 'Quoted words'].every((words) => mail().includes(words)) && [...document.querySelectorAll('.reply-context details')].every((d) => d.open)")
			if got := asked.Load(); got != 4 {
				t.Errorf("%d reads of a message once the request was read again, want 4", got)
			}
			if got := savedText(c.store.get("reply")); got != "Second draft" {
				t.Errorf("saved %q", got)
			}
			c.page.NoProblems(where)
		})
	}
}
