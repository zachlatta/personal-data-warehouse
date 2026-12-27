package mutations

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

func policyExample() map[string]any {
	return map[string]any{"action": "put_policy", "reason": "an example", "policy": map[string]any{
		"id": "example-heating", "operation": ResideoSetThermostatOperation, "account": "home",
		"match":  map[string]any{"device_id": map[string]any{"in": []any{"70", "a, b"}}, "heat_setpoint": map[string]any{"min": 55, "max": 72}, "cool_setpoint": map[string]any{"absent": true}},
		"deny":   map[string]any{"heat_setpoint": map[string]any{"below": 50}},
		"limits": map[string]any{"max_per_day": 8, "max_per_hour": 1},
		"mode":   "dry_run", "valid_from": "2027-01-05T05:00:00Z", "valid_until": "2027-04-05T04:00:00Z",
	}}
}

func grantExample() map[string]any {
	return map[string]any{"action": "grant", "reason": "an example", "grant": map[string]any{
		"id": "example-grant", "policy_id": "example-heating", "token_id": "tok_example", "label": "example", "expires_at": "2027-04-05T04:00:00Z"}}
}

// A saved policy form is the payload a proposal of the same policy would have:
// the proposal's own validator writes it.
func TestAnEditedPolicyIsTheOneAProposalWouldStore(t *testing.T) {
	t.Parallel()
	m := storedKind(t, PolicyChangeOperation, policyExample())
	form := map[string]any{}
	for _, field := range editSpecs[m.Operation].Fields(m) {
		form[field.Path] = field.Value
	}
	// The rows as the form shows them store the same rules.
	if _, changes, err := ApplyEdit(context.Background(), m, EditMutationInput{Fields: map[string]any{"policy.match": form["policy.match"], "policy.deny": form["policy.deny"]}}, asIs); err != nil || len(changes) != 0 {
		t.Fatalf("saved as shown: %v, %v", err, changes)
	}
	after, changes, err := ApplyEdit(context.Background(), m, EditMutationInput{Fields: map[string]any{
		"policy.match": []any{
			map[string]any{"field": "heat_setpoint", "min": "58.5", "max": "70"},
			map[string]any{"field": "hold", "in": "permanent, temporary"},
			map[string]any{"field": "device_id", "in": `"70", "a, b"`},
		},
		"policy.deny":                        []any{},
		"policy.limits.max_per_day":          6.0,
		"policy.limits.min_interval_minutes": 30.0,
		"policy.mode":                        "enforce",
		"policy.valid_until":                 map[string]any{"dateTime": "2027-03-05T00:00", "timeZone": "America/New_York"},
	}}, asIs)
	if err != nil || len(changes) != 6 {
		t.Fatalf("%v, %d changes", err, len(changes))
	}
	want := policyExample()
	policy := want["policy"].(map[string]any)
	policy["match"] = map[string]any{"heat_setpoint": map[string]any{"min": 58.5, "max": 70}, "hold": map[string]any{"in": []any{"permanent", "temporary"}}, "device_id": map[string]any{"in": []any{"70", "a, b"}}}
	policy["deny"] = map[string]any{}
	policy["limits"] = map[string]any{"max_per_day": 6, "max_per_hour": 1, "min_interval_minutes": 30}
	policy["mode"], policy["valid_until"] = "enforce", "2027-03-05T00:00:00-05:00"
	got, _ := json.Marshal(after.Payload)
	proposed, _ := json.Marshal(storedKind(t, PolicyChangeOperation, want).Payload)
	if string(got) != string(proposed) {
		t.Errorf("stored\n%s\na proposal stores\n%s", got, proposed)
	}

	grant, _, err := ApplyEdit(context.Background(), storedKind(t, PolicyChangeOperation, grantExample()), EditMutationInput{Fields: map[string]any{
		"grant.label": "another label", "grant.expires_at": map[string]any{"dateTime": "2027-02-05T12:00", "timeZone": "UTC"}}}, asIs)
	if err != nil || stringFromAny(mapFromAny(grant.Payload["grant"])["label"]) != "another label" || stringFromAny(mapFromAny(grant.Payload["grant"])["expires_at"]) != "2027-02-05T12:00:00Z" {
		t.Errorf("a grant: %v %v", err, grant.Payload)
	}
}

func TestPolicyEditsThatAreRefused(t *testing.T) {
	t.Parallel()
	row := func(pairs ...string) []any {
		out := map[string]any{}
		for i := 0; i < len(pairs); i += 2 {
			out[pairs[i]] = pairs[i+1]
		}
		return []any{out}
	}
	mode := map[string]any{"action": "set_mode", "reason": "an example", "policy_id": "example-heating", "mode": "off"}
	for name, tc := range map[string]struct {
		raw    map[string]any
		path   string
		value  any
		status int
	}{
		"no rules at all":          {policyExample(), "policy.match", []any{}, 422},
		"a setting nothing has":    {policyExample(), "policy.match", row("field", "fan_mode", "in", "on"), 422},
		"a rule of nothing":        {policyExample(), "policy.match", row("field", "hold"), 422},
		"a rule of no setting":     {policyExample(), "policy.match", row("min", "50"), 422},
		"not a number":             {policyExample(), "policy.match", row("field", "heat_setpoint", "min", "NaN"), 422},
		"least over most":          {policyExample(), "policy.match", row("field", "heat_setpoint", "min", "80", "max", "70"), 422},
		"one setting twice":        {policyExample(), "policy.match", append(row("field", "hold", "in", "permanent"), row("field", "hold", "in", "temporary")...), 422},
		"a deny key in a match":    {policyExample(), "policy.match", row("field", "heat_setpoint", "below", "50"), 422},
		"text for rules":           {policyExample(), "policy.deny", "none", 422},
		"no daily limit":           {policyExample(), "policy.limits.max_per_day", nil, 422},
		"nought for a limit":       {policyExample(), "policy.limits.max_per_hour", 0.0, 422},
		"half a change":            {policyExample(), "policy.limits.max_per_hour", 1.5, 422},
		"an unknown mode":          {policyExample(), "policy.mode", "always", 422},
		"no end":                   {policyExample(), "policy.valid_until", nil, 422},
		"an end before the start":  {policyExample(), "policy.valid_until", map[string]any{"dateTime": "2026-01-05T12:00", "timeZone": "UTC"}, 422},
		"an unknown zone":          {policyExample(), "policy.valid_until", map[string]any{"dateTime": "2027-02-05T12:00", "timeZone": "Example/Zone"}, 422},
		"a whole day":              {policyExample(), "policy.valid_until", map[string]any{"date": "2027-02-05"}, 422},
		"another policy":           {policyExample(), "policy.id", "example-other", 400},
		"another kind":             {policyExample(), "policy.operation", GmailSendEmailOperation, 400},
		"another account":          {policyExample(), "policy.account", "other", 400},
		"another action":           {policyExample(), "action", "set_auto_approve", 400},
		"a grant that never ends":  {grantExample(), "grant.expires_at", nil, 422},
		"a grant to another token": {grantExample(), "grant.token_id", "tok_other", 400},
		"a grant to a principal":   {grantExample(), "grant.principal", "workflow:example", 400},
		"a mode of another policy": {mode, "policy_id", "example-other", 400},
		"an unknown mode to set":   {mode, "mode", "always", 422},
	} {
		_, _, err := ApplyEdit(context.Background(), storedKind(t, PolicyChangeOperation, tc.raw), EditMutationInput{Fields: map[string]any{tc.path: tc.value}}, asIs)
		if status, field := refusal(t, err); status != tc.status || field != tc.path {
			t.Errorf("%s: %d blaming %q: %v", name, status, field, err)
		}
	}
	// A pause may be part of an hour, so its refusal does not ask for a whole number.
	pause := EditMutationInput{Fields: map[string]any{"policy.limits.pause_after_manual_change_hours": 0.0}}
	if _, _, err := ApplyEdit(context.Background(), storedKind(t, PolicyChangeOperation, policyExample()), pause, asIs); err == nil || strings.Contains(err.Error(), "whole") {
		t.Errorf("no pause: %v", err)
	}
	// The switches hold no choice but to do it or not.
	for _, raw := range []map[string]any{
		{"action": "revoke_grant", "grant_id": "example-grant", "reason": "an example"}, {"action": "set_auto_approve", "enabled": false, "reason": "an example"},
	} {
		if descriptor := editDescriptor(storedKind(t, PolicyChangeOperation, raw)); descriptor["nothing"] == nil {
			t.Errorf("%v offers %v", raw["action"], descriptor)
		}
	}
}

// An edited policy change is judged from the start, against the policies as
// they are now, and never applies by itself, even when it only narrows.
func TestAnEditedPolicyChangeIsJudgedFromTheStart(t *testing.T) {
	f := newPolicyFixture(t, PolicyModeEnforce)
	ctx := context.Background()
	agent := auth.WithPrincipal(ctx, auth.Principal{Scope: auth.ScopeAgent, TokenID: f.tokenID, ClientName: "example"})
	policy := map[string]any{
		"id": f.policyID, "operation": ResideoSetThermostatOperation, "account": "home",
		"match":      map[string]any{"device_id": map[string]any{"in": []any{f.device}}, "heat_setpoint": map[string]any{"min": 50, "max": 72}, "cool_setpoint": map[string]any{"absent": true}, "hold": map[string]any{"in": []any{"permanent"}}},
		"deny":       map[string]any{"heat_setpoint": map[string]any{"below": 50}},
		"limits":     map[string]any{"max_per_day": 8, "max_per_hour": 1, "min_interval_minutes": 30, "input_max_age_minutes": 30, "pause_after_manual_change_hours": 4},
		"mode":       "enforce",
		"valid_from": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), "valid_until": time.Now().Add(29 * 24 * time.Hour).UTC().Format(time.RFC3339),
	}
	propose := func(entries ...map[string]any) Request {
		t.Helper()
		for _, entry := range entries {
			entry["type"], entry["reason"] = PolicyChangeOperation, "an example "+randomSuffix(t)
		}
		proposal, err := f.service.ProposeMutation(agent, ProposeMutationInput{Title: "Policy " + randomSuffix(t), Reason: "an example", Mutations: entries})
		if err != nil {
			t.Fatal(err)
		}
		return reread(t, f.store, proposal.RequestID)
	}
	verdict := func(request Request, n int) (bool, string, string) {
		change := mapFromAny(request.Mutations[n].Preview["policy_change"])
		narrowing, _ := change["narrowing"].(bool)
		return narrowing, strings.Join(stringSliceFromAny(change["widens"]), "; "), stringFromAny(change["base"])
	}
	request := propose(map[string]any{"action": "put_policy", "policy": policy})
	if narrows, widens, _ := verdict(request, 0); narrows || !strings.Contains(widens, "match.heat_setpoint") {
		t.Fatalf("proposed: %v %q", narrows, widens)
	}

	// The policy moves on after the proposal. An edit is judged against it as it
	// is now, which is what the approval then checks.
	f.insertPolicy(t, 2, PolicyModeEnforce, `{"device_id":{"in":["`+f.device+`"]},"heat_setpoint":{"min":57,"max":72},"cool_setpoint":{"absent":true},"hold":{"in":["permanent"]}}`)
	rules := func(least string) []any {
		return []any{map[string]any{"field": "device_id", "in": f.device}, map[string]any{"field": "heat_setpoint", "min": least, "max": "72"}, map[string]any{"field": "cool_setpoint", "absent": true}, map[string]any{"field": "hold", "in": "permanent"}}
	}
	if _, err := edit(f.store, request, request.Revision, map[string]any{"policy.match": rules("60")}); err != nil {
		t.Fatal(err)
	}
	narrowed := reread(t, f.store, request.ID)
	if narrows, widens, base := verdict(narrowed, 0); !narrows || widens != "" || base != "policy:v2" || narrowed.Status != StatusPendingReview {
		t.Fatalf("raised to 60: %v %q against %s, %s", narrows, widens, base, narrowed.Status)
	}
	if current, _, _ := currentPolicy(ctx, f.store.db, f.policyID); current.Version != 2 {
		t.Fatalf("an edit applied itself: v%d", current.Version)
	}
	if _, err := edit(f.store, request, narrowed.Revision, map[string]any{"policy.match": rules("56"), "policy.limits.max_per_day": 9.0}); err != nil {
		t.Fatal(err)
	}
	widened := reread(t, f.store, request.ID)
	if narrows, widens, _ := verdict(widened, 0); narrows || !strings.Contains(widens, "match.heat_setpoint") || !strings.Contains(widens, "limits.max_per_day") {
		t.Fatalf("lowered to 56: %v %q", narrows, widens)
	}
	if _, err := f.store.ApproveRequestAt(ctx, request.ID, "app:web", narrowed.Revision); !isStale(err) {
		t.Fatalf("approved the narrower version that was on show before: %v", err)
	}
	if _, err := f.store.ApproveRequestAt(ctx, request.ID, "app:web", widened.Revision); err != nil {
		t.Fatal(err)
	}
	if current, _, _ := currentPolicy(ctx, f.store.db, f.policyID); current.Version != 3 || *current.Match["heat_setpoint"].Min != 56 || current.Limits.MaxPerDay != 9 {
		t.Fatalf("applied %+v", current)
	}

	// A policy and its grant travel together: the grant is judged with the
	// policy its request makes, and not without it.
	id := "example-" + strings.ToLower(strings.ReplaceAll(randomSuffix(t), "_", ""))
	fresh := cloneMap(policy)
	fresh["id"] = id
	both := propose(map[string]any{"action": "put_policy", "policy": fresh},
		map[string]any{"action": "grant", "grant": map[string]any{"id": id + "-g", "policy_id": id, "token_id": "tok_example", "label": "example", "expires_at": time.Now().Add(48 * time.Hour).UTC().Format(time.RFC3339)}})
	relabel := func(revision int64, label string) error {
		_, err := f.store.EditMutation(ctx, both.ID, both.Mutations[1].ID, EditMutationInput{ExpectedRevision: revision, Fields: map[string]any{"grant.label": label}}, "app:web")
		return err
	}
	if err := relabel(both.Revision, "another label"); err != nil {
		t.Fatal(err)
	}
	if _, widens, _ := verdict(reread(t, f.store, both.ID), 1); widens != "a new grant" {
		t.Errorf("the grant widens %q", widens)
	}
	if _, err := f.store.RemoveMutation(ctx, both.ID, both.Mutations[0].ID, both.Revision+1, "app:web"); err != nil {
		t.Fatal(err)
	}
	if err := relabel(both.Revision+2, "a third label"); err == nil || !strings.Contains(err.Error(), "o policy "+id) {
		t.Errorf("a grant whose policy is left out: %v", err)
	}
	if _, err := f.store.ApproveRequestAt(ctx, both.ID, "app:web", both.Revision+2); err == nil {
		t.Error("a grant was approved without its policy")
	}
}
