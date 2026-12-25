package server

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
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
	}
}

func (k formKind) request(id string) mutations.Request {
	r := messageRequest(id, "slack")
	r.Title = "Example " + k.name
	m := &r.Mutations[0]
	m.Provider, m.Operation, m.Title, m.Account = k.provider, k.operation, r.Title, "user@example.com"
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
				page.act("the approval", "press('Save & Approve')")
				page.act("the confirmation", "press('Confirm save & approve: it runs')")
				page.see("the approval", "says('Approved. It runs shortly.')")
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

// readOnlyKinds are the kinds with no form: true when an editor is still to
// come, false when there is nothing sensible to edit.
var readOnlyKinds = map[string]bool{
	"gmail.modify_thread_labels": true, "gmail.create_filter": true, "gmail.replace_filter": true, "gmail.create_label": true, "gmail.update_label": true,
	"google_people.contacts": true, "contacts.batch_mutation": true, "apple_notes.create_note": true, "apple_notes.update_note": true,
	"apple_contacts.create_contact": true, "apple_contacts.update_contact": true, "apple_contacts.merge_contacts": true,
	"google_drive.upload_file": true, "google_drive.create_folder": true, "google_drive.add_permission": true, "google_drive.update_permission": true,
	"gmail.archive_threads": false, "gmail.unarchive_threads": false, "gmail.delete_filter": false, "gmail.delete_label": false,
	"slack.mark_conversation_read": false, "apple_messages.mark_read": false, "apple_messages.send_message": false, "screen_timelapse.purge_moment": false,
	"google_drive.remove_permission": false, "pdw.mutation_policy": false, "onepassword.get_credential": false,
}

// A kind with no form is still drawn whole and decided, and says why there is
// nothing to edit. A request too long for one page says so beside Approve.
func TestAKindWithNoFormSaysWhyInABrowser(t *testing.T) {
	t.Parallel()
	c := openChat(t, func() []mutations.Request {
		var requests []mutations.Request
		for operation := range readOnlyKinds {
			r := formKinds()[0].request(operation)
			m := &r.Mutations[0]
			m.Provider, m.Operation = strings.Split(operation, ".")[0], operation
			m.Payload = map[string]any{"thread_id": "thread-1", "conversation_id": "D1", "title": "Example", "name": "Example"}
			m.Preview = map[string]any{}
			requests = append(requests, r)
		}
		long := messageRequest("long", "slack")
		long.MutationCount, long.PendingMutationCount = 30, 30
		return append(requests, long)
	}()...)
	see := func(what, expression string) {
		t.Helper()
		c.page.WaitForFrame(what, "(() => { if (!location.pathname.startsWith("+strconv.Quote(mutations.InlineReviewPath)+")) return false; "+frameHelpers+"return "+expression+"; })()")
	}
	for operation, coming := range readOnlyKinds {
		c.show(operation)
		note := "Nothing to edit"
		if coming {
			note = "This kind of request cannot be edited here yet"
		}
		// Read once drawn, so that every kind that is wrong is named.
		got, _ := c.page.FrameValue(operation, "(() => { if (!location.pathname.endsWith("+strconv.Quote("/"+operation)+")) return null; "+frameHelpers+
			"if (!button('Approve') || !button('Reject')) return null; return (button('Edit this change') || button('Edit') ? 'HAS A FORM ' : '') + document.body.innerText; })()").(string)
		if !strings.Contains(got, note) || strings.Contains(got, "HAS A FORM") {
			t.Errorf("%s, want %q:\n%s", operation, note, got)
		}
	}
	c.show("long")
	see("the changes not shown", "says('Only the first 1 of 30 changes are shown here. Approving runs all 30.')")
	c.page.ActInFrame("the approval", "(() => { if (!location.pathname.includes('long')) return false; "+frameHelpers+"return press('Approve'); })()")
	see("a confirmation that counts them", "!!button('Confirm approve all 30: they run')")
	c.page.NoProblems("read-only kinds")
}
