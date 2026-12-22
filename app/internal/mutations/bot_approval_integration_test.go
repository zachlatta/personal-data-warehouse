package mutations

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

func TestIsStopTextMessage(t *testing.T) {
	for _, yes := range []string{
		"stop", "STOP", "  Stop! ", "stop.", "stop?!", "\"stop\"", "stop please", "stop it",
		"STOP STOP", "stop 🛑", "stop messaging me", "Stop texting me please",
		"please stop", "Please   stop texting me.", "unsubscribe", "opt out", "opt-out!",
		"don't text me", "do not text me", "no more texts",
	} {
		if !isStopTextMessage(yes) {
			t.Errorf("isStopTextMessage(%q) = false, want true", yes)
		}
	}
	for _, no := range []string{
		"", "   ", "don't stop", "I will stop by at 5", "can we stop at the store?",
		"let's stop by the store", "bus stop", "unstoppable", "ok", "thanks",
	} {
		if isStopTextMessage(no) {
			t.Errorf("isStopTextMessage(%q) = true, want false", no)
		}
	}
}

func seedAndroidHeartbeat(t *testing.T, store *PostgresStore, ranAt time.Time, ok bool) {
	t.Helper()
	ctx := context.Background()
	for _, stmt := range []string{
		`CREATE SCHEMA IF NOT EXISTS ops`,
		`CREATE TABLE IF NOT EXISTS @uploader_heartbeats (
			pipeline text NOT NULL DEFAULT '',
			device text NOT NULL DEFAULT '',
			ran_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
			status text NOT NULL DEFAULT '',
			error text NOT NULL DEFAULT '',
			exit_code bigint NOT NULL DEFAULT 0,
			duration_seconds bigint NOT NULL DEFAULT 0,
			newest_finished_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00',
			consecutive_failures bigint NOT NULL DEFAULT 0,
			failing_since timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
			updated_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
			sync_version bigint NOT NULL DEFAULT 0,
			PRIMARY KEY (pipeline, device)
		)`,
		`CREATE SCHEMA IF NOT EXISTS base_android_messages`,
		`CREATE TABLE IF NOT EXISTS @android_messages (
			account text NOT NULL DEFAULT '',
			device text NOT NULL DEFAULT '',
			message_key text NOT NULL DEFAULT '',
			chat_key text NOT NULL DEFAULT '',
			participants jsonb NOT NULL DEFAULT '[]'::jsonb,
			participant_count bigint NOT NULL DEFAULT 0,
			is_group bigint NOT NULL DEFAULT 0,
			protocol_name text NOT NULL DEFAULT 'rcs',
			is_from_me bigint NOT NULL DEFAULT 0,
			sender_address text NOT NULL DEFAULT '',
			is_read bigint NOT NULL DEFAULT 0,
			is_reaction bigint NOT NULL DEFAULT 0,
			is_hidden bigint NOT NULL DEFAULT 0,
			body_text text NOT NULL DEFAULT '',
			message_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
			synced_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz
		)`,
		`ALTER TABLE @android_messages ADD COLUMN IF NOT EXISTS device text NOT NULL DEFAULT ''`,
		`ALTER TABLE @android_messages ADD COLUMN IF NOT EXISTS message_key text NOT NULL DEFAULT ''`,
		`ALTER TABLE @android_messages ADD COLUMN IF NOT EXISTS is_read bigint NOT NULL DEFAULT 0`,
		`ALTER TABLE @android_messages ADD COLUMN IF NOT EXISTS is_reaction bigint NOT NULL DEFAULT 0`,
		`ALTER TABLE @android_messages ADD COLUMN IF NOT EXISTS is_hidden bigint NOT NULL DEFAULT 0`,
		`ALTER TABLE @android_messages ADD COLUMN IF NOT EXISTS synced_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz`,
		// Reset prior test runs' token-approved texts to the shared fixture phone so
		// independent tests do not trip each other's fleet-wide 2/hr rate cap.
		`DELETE FROM @upstream_mutations WHERE operation = 'android_messages.send_message' AND payload_json->>'recipient' = '+15555550123'`,
	} {
		if _, err := execContext(ctx, store.db, stmt); err != nil {
			t.Fatalf("ensure test table: %v", err)
		}
	}
	status, exitCode := "ok", 0
	if !ok {
		status, exitCode = "error", 1
	}
	if _, err := execContext(ctx, store.db, `
		INSERT INTO @uploader_heartbeats (pipeline, device, ran_at, status, exit_code, updated_at, sync_version)
		VALUES ('android_messages', 'test-phone', $1, $2, $3, $1, $4)
		ON CONFLICT (pipeline, device) DO UPDATE SET
			ran_at = EXCLUDED.ran_at, status = EXCLUDED.status, exit_code = EXCLUDED.exit_code,
			updated_at = EXCLUDED.updated_at, sync_version = EXCLUDED.sync_version
	`, ranAt.UTC(), status, exitCode, ranAt.UnixMicro()); err != nil {
		t.Fatalf("seed android_messages heartbeat: %v", err)
	}
}

func seedAndroidMessage(t *testing.T, store *PostgresStore, key, chatKey, body string, fromMe, isRead bool, at time.Time) {
	t.Helper()
	fm, rd := 0, 0
	if fromMe {
		fm = 1
	}
	if isRead {
		rd = 1
	}
	if _, err := execContext(context.Background(), store.db, `
		INSERT INTO @android_messages (account, device, message_key, chat_key, is_group, is_from_me, is_read, is_reaction, is_hidden, body_text, message_at, synced_at)
		VALUES ('me', 'test-phone', $1, $2, 0, $3, $4, 0, 0, $5, $6, $6)
	`, key, chatKey, fm, rd, body, at.UTC()); err != nil {
		t.Fatalf("seed android message %s: %v", key, err)
	}
}

func seedThermostatDevice(t *testing.T, store *PostgresStore, deviceID string) {
	t.Helper()
	ctx := context.Background()
	for _, stmt := range []string{
		`CREATE SCHEMA IF NOT EXISTS base_resideo`,
		`CREATE TABLE IF NOT EXISTS @resideo_thermostats (
			account text NOT NULL, device_id text NOT NULL, name text NOT NULL DEFAULT '', is_online bigint NOT NULL DEFAULT 1,
			indoor_temperature double precision NOT NULL DEFAULT 0, heat_setpoint double precision NOT NULL DEFAULT 0,
			cool_setpoint double precision NOT NULL DEFAULT 0, min_heat_setpoint double precision NOT NULL DEFAULT 50,
			max_heat_setpoint double precision NOT NULL DEFAULT 90, min_cool_setpoint double precision NOT NULL DEFAULT 50,
			max_cool_setpoint double precision NOT NULL DEFAULT 99, system_mode text NOT NULL DEFAULT 'Heat',
			operation_mode text NOT NULL DEFAULT '', setpoint_status text NOT NULL DEFAULT '', temperature_units text NOT NULL DEFAULT 'Fahrenheit',
			schedule_enabled bigint NOT NULL DEFAULT 0, last_polled_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY (account, device_id)
		)`,
	} {
		if _, err := execContext(ctx, store.db, stmt); err != nil {
			t.Fatalf("ensure thermostat table: %v", err)
		}
	}
	if _, err := execContext(ctx, store.db, `
		INSERT INTO @resideo_thermostats (
			account, device_id, name, is_online, indoor_temperature, heat_setpoint, cool_setpoint,
			min_heat_setpoint, max_heat_setpoint, min_cool_setpoint, max_cool_setpoint,
			system_mode, operation_mode, setpoint_status, temperature_units, schedule_enabled, last_polled_at
		) VALUES (
			$1, $2, 'Main Thermostat', 1, 66, 66, 76, 45, 85, 60, 90,
			'Heat', 'Off', 'PermanentHold', 'Fahrenheit', 1, now()
		) ON CONFLICT (account, device_id) DO NOTHING
	`, ResideoAccount, deviceID); err != nil {
		t.Fatalf("seed thermostat %s: %v", deviceID, err)
	}
}

func (e *approvalEnv) tryProposeAs(who caller, mutations ...map[string]any) (ProposalResponse, error) {
	e.t.Helper()
	ctx := auth.WithPrincipal(context.Background(), auth.Principal{
		Scope:           who.scope,
		TokenID:         who.token,
		ClientName:      "test-bot",
		ParentPrincipal: who.principal,
	})
	return e.svc.ProposeMutation(ctx, ProposeMutationInput{
		Title:     "Bot proposal " + randomSuffix(e.t),
		Reason:    "automated step",
		Mutations: mutations,
	})
}

func (e *approvalEnv) proposeAs(who caller, mutations ...map[string]any) ProposalResponse {
	e.t.Helper()
	resp, err := e.tryProposeAs(who, mutations...)
	if err != nil {
		e.t.Fatalf("ProposeMutation: %v", err)
	}
	return resp
}

func TestBotPrincipalOwnsAndIsolatesApprovalTokens(t *testing.T) {
	e := newApprovalEnv(t)
	seedAndroidHeartbeat(t, e.store, time.Now().UTC(), true)
	botAlphaTurn1 := caller{scope: auth.ScopeAgent, token: "tok_alpha_t1_" + randomSuffix(t), principal: "bot:alpha-" + randomSuffix(t)}
	botAlphaTurn2 := caller{scope: auth.ScopeAgent, token: "tok_alpha_t2_" + randomSuffix(t), principal: botAlphaTurn1.principal}
	botBetaTurn1 := caller{scope: auth.ScopeAgent, token: "tok_beta_t1_" + randomSuffix(t), principal: "bot:beta-" + randomSuffix(t)}
	sharedCaller := caller{scope: auth.ScopeAgent, token: "tok_shared_" + randomSuffix(t)}

	// bot:alpha asks on turn 1, Zach approves, bot:alpha claims on turn 2 with a different child token.
	code, asked := e.call("POST", ApprovalTokenRequestsPath, botAlphaTurn1, textRequest(ApprovalActionAutoApprove, map[string]any{"max_approvals": 5}))
	if code != http.StatusCreated {
		t.Fatalf("ask: %d %v", code, asked)
	}
	id := asked["id"].(string)
	claimSecret := asked["claim_secret"].(string)

	// bot:beta cannot withdraw or view bot:alpha's pending ask.
	if code, _ := e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/withdraw", botBetaTurn1, map[string]any{"reason": "steal"}); code != http.StatusForbidden {
		t.Fatalf("bot:beta withdrew bot:alpha's ask: %d", code)
	}
	if _, err := e.svc.ShowApprovalToken(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: botBetaTurn1.token, ParentPrincipal: botBetaTurn1.principal,
	}), ShowApprovalTokenInput{ID: id}); err == nil {
		t.Fatal("bot:beta should not see bot:alpha's approval token")
	}
	// bot:alpha turn 2 CAN view it.
	if view, err := e.svc.ShowApprovalToken(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: botAlphaTurn2.token, ParentPrincipal: botAlphaTurn2.principal,
	}), ShowApprovalTokenInput{ID: id}); err != nil || view.ID != id {
		t.Fatalf("bot:alpha turn 2 show: %+v err=%v", view, err)
	}

	// Zach approves.
	if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, confirmTexts); code != http.StatusOK {
		t.Fatalf("approve: %d %v", code, body)
	}
	// bot:beta cannot claim even with the claim secret.
	if code, _ := e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/claim", botBetaTurn1, map[string]any{"claim_secret": claimSecret}); code != http.StatusForbidden {
		t.Fatalf("bot:beta claimed bot:alpha's token: %d", code)
	}
	// bot:alpha turn 2 claims with its fresh child token.
	if code, body := e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/claim", botAlphaTurn2, map[string]any{"claim_secret": claimSecret}); code != http.StatusOK {
		t.Fatalf("bot:alpha turn 2 claim: %d %v", code, body)
	}

	// bot:alpha turn 2 auto-approves its own text to the allowed recipient.
	okResp := e.proposeAs(botAlphaTurn2, text(allowedPhone))
	if okResp.Status != statusApprovedForTest {
		t.Fatalf("bot:alpha auto-approve failed: %+v", okResp)
	}
	// bot:beta MUST NOT auto-approve using bot:alpha's token (even to the same recipient).
	betaResp := e.proposeAs(botBetaTurn1, text(allowedPhone))
	if betaResp.Status != StatusPendingReview {
		t.Fatalf("bot:beta was auto-approved by bot:alpha's token: %+v", betaResp)
	}
	// Legacy shared caller (no principal) MUST NOT auto-approve using bot:alpha's token.
	sharedResp := e.proposeAs(sharedCaller, text(allowedPhone))
	if sharedResp.Status != StatusPendingReview {
		t.Fatalf("shared caller was auto-approved by bot:alpha's token: %+v", sharedResp)
	}

	// Legacy token (empty principal) keeps working for its own token ID, and never approves a bot:<id> request.
	legacyCode, legacyAsked := e.call("POST", ApprovalTokenRequestsPath, sharedCaller, textRequest(ApprovalActionAutoApprove, map[string]any{"max_approvals": 5}))
	if legacyCode != http.StatusCreated {
		t.Fatalf("legacy ask: %d %v", legacyCode, legacyAsked)
	}
	legacyID := legacyAsked["id"].(string)
	if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+legacyID+"/approve", reviewer, confirmTexts); code != http.StatusOK {
		t.Fatalf("legacy approve: %d %v", code, body)
	}
	if code, body := e.call("POST", ApprovalTokenRequestsPath+"/"+legacyID+"/claim", sharedCaller, map[string]any{"claim_secret": legacyAsked["claim_secret"]}); code != http.StatusOK {
		t.Fatalf("legacy claim: %d %v", code, body)
	}
	// sharedCaller works on its own legacy token.
	legacyOK := e.proposeAs(sharedCaller, text(allowedPhone))
	if legacyOK.Status != statusApprovedForTest {
		t.Fatalf("legacy token should still work for shared caller: %+v", legacyOK)
	}
	// bot:beta STILL cannot use the legacy token.
	betaAgain := e.proposeAs(botBetaTurn1, text(allowedPhone))
	if betaAgain.Status != StatusPendingReview {
		t.Fatalf("bot:beta must not use legacy token: %+v", betaAgain)
	}

	// Reviewer binds the legacy approval token to bot:beta via assign-principal;
	// now bot:beta uses it, and the old shared caller no longer does.
	if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+legacyID+"/assign-principal", reviewer, map[string]any{"principal": botBetaTurn1.principal}); code != http.StatusOK {
		t.Fatalf("assign-principal on approval token: %d %v", code, body)
	}
	// Reset rate cap for allowedPhone before testing the newly bound token.
	_, _ = execContext(context.Background(), e.store.db, `DELETE FROM @upstream_mutations WHERE operation = 'android_messages.send_message' AND payload_json->>'recipient' = $1`, allowedPhone)
	betaBound := e.proposeAs(botBetaTurn1, text(allowedPhone))
	if betaBound.Status != statusApprovedForTest {
		t.Fatalf("bot:beta should auto-approve after legacy token bound to it: %+v", betaBound)
	}
	sharedAfterBind := e.proposeAs(sharedCaller, text(allowedPhone))
	if sharedAfterBind.Status != StatusPendingReview {
		t.Fatalf("shared caller must not use token once bound to bot:beta: %+v", sharedAfterBind)
	}
}

func TestBotPrincipalCancelWithdrawAndLegacyRebind(t *testing.T) {
	e := newApprovalEnv(t)
	deviceID := "DEV_" + randomSuffix(t)
	seedThermostatDevice(t, e.store, deviceID)
	botAlphaT1 := caller{scope: auth.ScopeAgent, token: "tok_a1_" + randomSuffix(t), principal: "bot:alpha"}
	botAlphaT2 := caller{scope: auth.ScopeAgent, token: "tok_a2_" + randomSuffix(t), principal: "bot:alpha"}
	botBeta := caller{scope: auth.ScopeAgent, token: "tok_b1_" + randomSuffix(t), principal: "bot:beta"}
	shared := caller{scope: auth.ScopeAgent, token: "tok_sh_" + randomSuffix(t)}

	thermoMut := map[string]any{
		"type": ResideoSetThermostatOperation, "device_id": deviceID,
		"heat_setpoint": 66.0, "hold": "permanent", "reason": "prewarm",
	}

	// Pending request by bot:alpha turn 1: bot:beta cannot withdraw; bot:alpha turn 2 can.
	pending := e.proposeAs(botAlphaT1, thermoMut)
	if _, err := e.svc.WithdrawMutation(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: botBeta.token, ParentPrincipal: botBeta.principal,
	}), WithdrawMutationInput{RequestID: pending.RequestID, Reason: "wrong bot"}); err == nil {
		t.Fatal("bot:beta should not withdraw bot:alpha's pending request")
	}
	if w, err := e.svc.WithdrawMutation(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: botAlphaT2.token, ParentPrincipal: botAlphaT2.principal,
	}), WithdrawMutationInput{RequestID: pending.RequestID, Reason: "plan changed"}); err != nil || w.Status != StatusWithdrawn {
		t.Fatalf("bot:alpha turn 2 withdraw: %+v err=%v", w, err)
	}

	// Approved request by bot:alpha turn 1: bot:beta cannot cancel; bot:alpha turn 2 can.
	approvedReq := e.proposeAs(botAlphaT1, map[string]any{
		"type": ResideoSetThermostatOperation, "device_id": deviceID,
		"heat_setpoint": 67.0, "hold": "permanent", "reason": "schedule",
	})
	if code, body := e.call("POST", APIPath+"/requests/"+approvedReq.RequestID+"/approve", reviewer, map[string]any{}); code != http.StatusOK {
		t.Fatalf("approve: %d %v", code, body)
	}
	if _, err := e.svc.CancelMutation(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: botBeta.token, ParentPrincipal: botBeta.principal,
	}), CancelMutationInput{RequestID: approvedReq.RequestID, Reason: "wrong bot"}); err == nil {
		t.Fatal("bot:beta should not cancel bot:alpha's approved request")
	}
	if c, err := e.svc.CancelMutation(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: botAlphaT2.token, ParentPrincipal: botAlphaT2.principal,
	}), CancelMutationInput{RequestID: approvedReq.RequestID, Reason: "guest cancelled"}); err != nil || c.Status != "cancelled" {
		t.Fatalf("bot:alpha turn 2 cancel: %+v err=%v", c, err)
	}

	// Legacy approved request created on shared token (empty principal):
	// reviewer binds it to bot:alpha via assign-principal; then bot:alpha's new
	// login can cancel it, while bot:beta AND the old shared token cannot.
	legacyReq := e.proposeAs(shared, map[string]any{
		"type": ResideoSetThermostatOperation, "device_id": deviceID,
		"heat_setpoint": 68.0, "hold": "permanent", "reason": "backup",
	})
	if code, body := e.call("POST", APIPath+"/requests/"+legacyReq.RequestID+"/approve", reviewer, map[string]any{}); code != http.StatusOK {
		t.Fatalf("approve legacy: %d %v", code, body)
	}
	if code, body := e.call("POST", APIPath+"/requests/"+legacyReq.RequestID+"/assign-principal", reviewer, map[string]any{"principal": "bot:alpha"}); code != http.StatusOK {
		t.Fatalf("assign-principal: %d %v", code, body)
	}
	// Old shared token can no longer cancel it once bound to bot:alpha.
	if _, err := e.svc.CancelMutation(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: shared.token,
	}), CancelMutationInput{RequestID: legacyReq.RequestID, Reason: "shared token"}); err == nil {
		t.Fatal("shared token should not cancel a request bound to bot:alpha")
	}
	// bot:beta cannot cancel it.
	if _, err := e.svc.CancelMutation(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: botBeta.token, ParentPrincipal: botBeta.principal,
	}), CancelMutationInput{RequestID: legacyReq.RequestID, Reason: "wrong bot"}); err == nil {
		t.Fatal("bot:beta should not cancel a request bound to bot:alpha")
	}
	// bot:alpha's new login CAN cancel it.
	if c, err := e.svc.CancelMutation(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: botAlphaT2.token, ParentPrincipal: botAlphaT2.principal,
	}), CancelMutationInput{RequestID: legacyReq.RequestID, Reason: "backup no longer needed"}); err != nil || c.Status != "cancelled" {
		t.Fatalf("bot:alpha cancel bound legacy request: %+v err=%v", c, err)
	}
}

func TestThermostatApprovalTokenEnforcesTemperatureRangeEndToEnd(t *testing.T) {
	e := newApprovalEnv(t)
	deviceID := "DEV_" + randomSuffix(t)
	seedThermostatDevice(t, e.store, deviceID)
	botThermo := caller{scope: auth.ScopeAgent, token: "tok_th_" + randomSuffix(t), principal: "bot:thermostat-bot"}

	code, asked := e.call("POST", ApprovalTokenRequestsPath, botThermo, map[string]any{
		"scope":      "operations",
		"operations": []string{ResideoSetThermostatOperation},
		"actions":    []string{ApprovalActionAutoApprove},
		"ttl":        "1h",
		"reason":     "keep house between 55 and 72F",
		"constraints": map[string]any{
			ResideoSetThermostatOperation: map[string]any{"temperature": []string{"55-72"}},
		},
	})
	if code != http.StatusCreated {
		t.Fatalf("ask: %d %v", code, asked)
	}
	id := asked["id"].(string)
	if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, map[string]any{}); code != http.StatusOK {
		t.Fatalf("approve: %d %v", code, body)
	}
	if code, body := e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/claim", botThermo, map[string]any{"claim_secret": asked["claim_secret"]}); code != http.StatusOK {
		t.Fatalf("claim: %d %v", code, body)
	}

	// Inside range -> auto-approved.
	inRange := e.proposeAs(botThermo, map[string]any{
		"type": ResideoSetThermostatOperation, "device_id": deviceID,
		"heat_setpoint": 68.0, "hold": "permanent", "reason": "warm up",
	})
	if inRange.Status != statusApprovedForTest {
		t.Fatalf("in-range thermostat proposal = %+v, want approved", inRange)
	}
	// Above range -> refused and waits for review.
	tooHigh := e.proposeAs(botThermo, map[string]any{
		"type": ResideoSetThermostatOperation, "device_id": deviceID,
		"heat_setpoint": 75.0, "hold": "permanent", "reason": "too hot",
	})
	if tooHigh.Status != StatusPendingReview || len(tooHigh.AutoApproveRefusals) != 1 ||
		!strings.Contains(strings.Join(tooHigh.AutoApproveRefusals[0].Reasons, "; "), "outside 55-72°F") {
		t.Fatalf("above-range proposal = %+v", tooHigh)
	}
	// Below range -> refused and waits for review.
	tooLow := e.proposeAs(botThermo, map[string]any{
		"type": ResideoSetThermostatOperation, "device_id": deviceID,
		"heat_setpoint": 50.0, "hold": "permanent", "reason": "too cold",
	})
	if tooLow.Status != StatusPendingReview || len(tooLow.AutoApproveRefusals) != 1 ||
		!strings.Contains(strings.Join(tooLow.AutoApproveRefusals[0].Reasons, "; "), "outside 55-72°F") {
		t.Fatalf("below-range proposal = %+v", tooLow)
	}
}

func TestAutomaticTextGuardsStopUnreadFreshnessRateCapAndHumanExempt(t *testing.T) {
	e := newApprovalEnv(t)
	now := time.Now().UTC()
	phone := "+15550100100"
	botA := caller{scope: auth.ScopeAgent, token: "tok_ta_" + randomSuffix(t), principal: "bot:guard-a-" + randomSuffix(t)}
	botB := caller{scope: auth.ScopeAgent, token: "tok_tb_" + randomSuffix(t), principal: "bot:guard-b-" + randomSuffix(t)}

	grantFor := func(who caller) {
		code, asked := e.call("POST", ApprovalTokenRequestsPath, who, map[string]any{
			"scope": "operations", "operations": []string{AndroidMessagesSendMessageOperation},
			"actions": []string{ApprovalActionAutoApprove}, "ttl": "1h", "reason": "updates",
			"constraints": map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{phone}}},
		})
		if code != http.StatusCreated {
			t.Fatalf("ask: %d %v", code, asked)
		}
		id := asked["id"].(string)
		if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, confirmTexts); code != http.StatusOK {
			t.Fatalf("approve: %d %v", code, body)
		}
		if code, body := e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/claim", who, map[string]any{"claim_secret": asked["claim_secret"]}); code != http.StatusOK {
			t.Fatalf("claim: %d %v", code, body)
		}
	}
	grantFor(botA)
	grantFor(botB)

	// 1. Stale text feed (>15m) refuses automatic text AT ONCE (no pending_review row created).
	seedAndroidHeartbeat(t, e.store, now.Add(-20*time.Minute), true)
	if _, err := e.tryProposeAs(botA, map[string]any{"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone, "text": "hello 1"}); err == nil || !strings.Contains(err.Error(), "check-in") {
		t.Fatalf("stale feed should refuse immediately: err=%v", err)
	}

	// Fresh feed (<15m) restores automatic texts.
	seedAndroidHeartbeat(t, e.store, now.Add(-2*time.Minute), true)

	// 2. Newer unread reply refuses immediately when last_seen_message_at is omitted, succeeds when named.
	reply1At := now.Add(-5 * time.Minute).Truncate(time.Second)
	seedAndroidMessage(t, e.store, "m_reply_1", phone, "when is the game?", false, false, reply1At)
	if _, err := e.tryProposeAs(botA, map[string]any{"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone, "text": "at 7pm"}); err == nil || !strings.Contains(err.Error(), "newer unread reply") {
		t.Fatalf("unread reply should refuse immediately: err=%v", err)
	}
	// Naming last_seen_message_at allows the reply (counts as 1 of 2/hour).
	withSeen := e.proposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone,
		"text": "at 7pm", "last_seen_message_at": reply1At.Format(time.RFC3339),
	})
	if withSeen.Status != statusApprovedForTest {
		t.Fatalf("with last_seen_message_at should auto-approve: %+v", withSeen)
	}

	// 3. Fleet-wide 2/hour/recipient cap across all bots: botB sends #2 (allowed), botA's #3 is refused immediately.
	second := e.proposeAs(botB, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone,
		"text": "update 2", "last_seen_message_at": reply1At.Format(time.RFC3339),
	})
	if second.Status != statusApprovedForTest {
		t.Fatalf("second text in hour should auto-approve: %+v", second)
	}
	if _, err := e.tryProposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone,
		"text": "update 3", "last_seen_message_at": reply1At.Format(time.RFC3339),
	}); err == nil || !strings.Contains(err.Error(), "rate limit") {
		t.Fatalf("third text in hour should hit fleet rate cap immediately: err=%v", err)
	}

	// 4. "stop" blocks ALL bots until Zach clears it — even on a fresh recipient with 0/hr used.
	stopPhone := "+15550100199"
	for _, who := range []caller{botA, botB} {
		code, asked := e.call("POST", ApprovalTokenRequestsPath, who, map[string]any{
			"scope": "operations", "operations": []string{AndroidMessagesSendMessageOperation},
			"actions": []string{ApprovalActionAutoApprove}, "ttl": "1h", "reason": "stop test",
			"constraints": map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{stopPhone}}},
		})
		if code != http.StatusCreated {
			t.Fatalf("ask stopPhone: %d %v", code, asked)
		}
		id := asked["id"].(string)
		e.call("POST", ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, confirmTexts)
		e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/claim", who, map[string]any{"claim_secret": asked["claim_secret"]})
	}
	stopAt := now.Add(-3 * time.Minute).Truncate(time.Second)
	seedAndroidMessage(t, e.store, "m_stop_1", stopPhone, "STOP", false, false, stopAt)
	// Even if they send another message afterwards, stop stays active until Zach clears it.
	afterStopAt := now.Add(-2 * time.Minute).Truncate(time.Second)
	seedAndroidMessage(t, e.store, "m_stop_2", stopPhone, "why did you text me?", false, false, afterStopAt)

	for name, who := range map[string]caller{"botA": botA, "botB": botB} {
		if _, err := e.tryProposeAs(who, map[string]any{
			"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": stopPhone,
			"text": "following up", "last_seen_message_at": afterStopAt.Format(time.RFC3339),
		}); err == nil || !strings.Contains(err.Error(), "blocked for all bots until Zach clears it") {
			t.Fatalf("%s should be refused immediately by stop: err=%v", name, err)
		}
	}

	// 5. Texts Zach approves by hand (proposed without a matching auto_approve token)
	// are NEVER held or refused even with stop + stale feed + rate cap.
	seedAndroidHeartbeat(t, e.store, now.Add(-2*time.Hour), true)
	nonBotCaller := caller{scope: auth.ScopeAgent, token: "tok_human_agent_" + randomSuffix(t)}
	manualReq := e.proposeAs(nonBotCaller, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": stopPhone,
		"text": "sorry about that, stopping now",
	})
	if manualReq.Status != StatusPendingReview {
		t.Fatalf("non-bot manual text should reach pending_review: %+v", manualReq)
	}
	if code, body := e.call("POST", APIPath+"/requests/"+manualReq.RequestID+"/approve", reviewer, map[string]any{}); code != http.StatusOK {
		t.Fatalf("human approval must never be blocked by automatic text guards: %d %v", code, body)
	}

	// 6. Per-principal stop clearance: Zach clears stopPhone ONLY for botA;
	// botA resumes while botB STAYS BLOCKED.
	seedAndroidHeartbeat(t, e.store, now.Add(-1*time.Minute), true)
	if code, body := e.call("POST", TextBlocksAPIPath+"/clear", reviewer, map[string]any{"recipient": stopPhone, "principal": botA.principal}); code != http.StatusOK {
		t.Fatalf("per-principal clear text block: %d %v", code, body)
	}
	resumedA := e.proposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": stopPhone,
		"text": "resumed for botA", "last_seen_message_at": afterStopAt.Format(time.RFC3339),
	})
	if resumedA.Status != statusApprovedForTest {
		t.Fatalf("botA should resume after per-principal clearance: %+v", resumedA)
	}
	if _, err := e.tryProposeAs(botB, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": stopPhone,
		"text": "botB still blocked", "last_seen_message_at": afterStopAt.Format(time.RFC3339),
	}); err == nil || !strings.Contains(err.Error(), "blocked for all bots until Zach clears it") {
		t.Fatalf("botB must stay blocked when only botA was cleared: err=%v", err)
	}
}

// TestAutomaticTextGuardAndPrincipalEdgeCases covers a stop older than many
// later messages, sub-second and future last_seen_message_at, the claim-time
// re-check, approve-mode bot isolation and the proposing bot's stop clearance,
// a stop in a group chat, a non-bot caller landing in review, and audited
// rebind and unbind.
func TestAutomaticTextGuardAndPrincipalEdgeCases(t *testing.T) {
	e := newApprovalEnv(t)
	now := time.Now().UTC()
	seedAndroidHeartbeat(t, e.store, now.Add(-1*time.Minute), true)

	botA := caller{scope: auth.ScopeAgent, token: "tok_ma_" + randomSuffix(t), principal: "bot:meets-a-" + randomSuffix(t)}
	botB := caller{scope: auth.ScopeAgent, token: "tok_mb_" + randomSuffix(t), principal: "bot:meets-b-" + randomSuffix(t)}
	shared := caller{scope: auth.ScopeAgent, token: "tok_msh_" + randomSuffix(t)}

	grantAuto := func(who caller, phones ...string) string {
		code, asked := e.call("POST", ApprovalTokenRequestsPath, who, map[string]any{
			"scope": "operations", "operations": []string{AndroidMessagesSendMessageOperation},
			"actions": []string{ApprovalActionAutoApprove}, "ttl": "1h", "reason": "auto texts",
			"constraints": map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": phones}},
		})
		if code != http.StatusCreated {
			t.Fatalf("ask: %d %v", code, asked)
		}
		id := asked["id"].(string)
		if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, confirmTexts); code != http.StatusOK {
			t.Fatalf("approve: %d %v", code, body)
		}
		if code, body := e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/claim", who, map[string]any{"claim_secret": asked["claim_secret"]}); code != http.StatusOK {
			t.Fatalf("claim: %d %v", code, body)
		}
		return id
	}

	// Stop is remembered past 60 later ordinary messages.
	m1Phone := "+15550100201"
	grantAuto(botA, m1Phone)
	stopAt := now.Add(-90 * time.Minute)
	seedAndroidMessage(t, e.store, "m1_stop", m1Phone, "stop please", false, true, stopAt)
	var latestAt time.Time
	for i := 1; i <= 60; i++ {
		latestAt = stopAt.Add(time.Duration(i) * time.Minute)
		seedAndroidMessage(t, e.store, "m1_later_"+string(rune('a'+i%26))+randomSuffix(t), m1Phone, "ordinary message", false, true, latestAt)
	}
	if _, err := e.tryProposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": m1Phone,
		"text": "after 60 messages", "last_seen_message_at": latestAt.Format(time.RFC3339Nano),
	}); err == nil || !strings.Contains(err.Error(), "blocked for all bots") {
		t.Fatalf("stop must still block after 60 later messages: err=%v", err)
	}

	// Sub-second last_seen_message_at exact match succeeds; future timestamp rejected.
	m2Phone := "+15550100202"
	grantAuto(botA, m2Phone)
	subSecAt := now.Add(-3 * time.Minute).Truncate(time.Second).Add(456789 * time.Microsecond)
	seedAndroidMessage(t, e.store, "m2_sub", m2Phone, "ping", false, false, subSecAt)
	if _, err := e.tryProposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": m2Phone,
		"text": "future bypass", "last_seen_message_at": "2099-01-01T00:00:00Z",
	}); err == nil || !strings.Contains(err.Error(), "future") {
		t.Fatalf("future last_seen_message_at must be rejected: err=%v", err)
	}
	exactResp := e.proposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": m2Phone,
		"text": "exact sub-second", "last_seen_message_at": subSecAt.Format(time.RFC3339Nano),
	})
	if exactResp.Status != statusApprovedForTest {
		t.Fatalf("exact sub-second last_seen_message_at should succeed: %+v", exactResp)
	}

	// Scheduled/queued token-approved text fails claim-time guard when recipient later says STOP.
	m3Phone := "+15550100203"
	grantAuto(botA, m3Phone)
	schedResp := e.proposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": m3Phone,
		"text": "scheduled text", "not_before": now.Add(5 * time.Minute).Format(time.RFC3339),
	})
	if schedResp.Status != statusApprovedForTest {
		t.Fatalf("scheduled text should auto-approve before stop: %+v", schedResp)
	}
	seedAndroidMessage(t, e.store, "m3_later_stop", m3Phone, "STOP 🛑", false, false, now.Add(-10*time.Second))
	tx, err := e.store.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	_, reasons, err := CheckAutomaticTextClaimGuards(context.Background(), tx, schedResp.MutationIDs[0], schedResp.RequestID, AndroidMessagesSendMessageOperation, map[string]any{"recipient": m3Phone, "text": "scheduled text"}, nil, now)
	_ = tx.Rollback()
	if err != nil || len(reasons) == 0 || !strings.Contains(strings.Join(reasons, "; "), "blocked for all bots") {
		t.Fatalf("claim-time guard must block after later stop: reasons=%v err=%v", reasons, err)
	}

	// botA's approve-mode token cannot approve botB's text unless proposer_principals names botB;
	// and even when named, a stop cleared only for botA still blocks botB's text.
	m4Phone := "+15550100204"
	code, askedApprove := e.call("POST", ApprovalTokenRequestsPath, botA, map[string]any{
		"scope": "operations", "operations": []string{AndroidMessagesSendMessageOperation},
		"actions": []string{ApprovalActionApprove}, "ttl": "1h", "reason": "approve own",
		"constraints": map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{m4Phone}}},
	})
	if code != http.StatusCreated {
		t.Fatalf("ask: %d %v", code, askedApprove)
	}
	appID := askedApprove["id"].(string)
	e.call("POST", ApprovalTokensAdminPath+"/"+appID+"/approve", reviewer, confirmTexts)
	_, claimedApp := e.call("POST", ApprovalTokenRequestsPath+"/"+appID+"/claim", botA, map[string]any{"claim_secret": askedApprove["claim_secret"]})
	rawAppToken := claimedApp["token"].(string)
	botBReq := e.proposeAs(botB, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": m4Phone, "text": "from botB",
	})
	if code, body := e.call("POST", ApprovalTokenPath+"/requests/"+botBReq.RequestID+"/approve", caller{raw: rawAppToken}, map[string]any{}); code != http.StatusForbidden {
		t.Fatalf("botA's approve token must not approve botB's request: %d %v", code, body)
	}
	// Even with exclude_self: true or proposer_token_ids naming botB's
	// token, a bot:-bound token must NOT approve botB's request unless
	// proposer_principals explicitly names botB.
	for name, extra := range map[string]map[string]any{
		"exclude_self":       {"exclude_self": true},
		"proposer_token_ids": {"proposer_token_ids": []string{botB.token}},
	} {
		reqBody := map[string]any{
			"scope": "operations", "operations": []string{AndroidMessagesSendMessageOperation},
			"actions": []string{ApprovalActionApprove}, "ttl": "1h", "reason": "review " + name,
			"constraints": map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{m4Phone}}},
		}
		for k, v := range extra {
			reqBody[k] = v
		}
		code, askedX := e.call("POST", ApprovalTokenRequestsPath, botA, reqBody)
		if code != http.StatusCreated {
			t.Fatalf("%s ask: %d %v", name, code, askedX)
		}
		xID := askedX["id"].(string)
		if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+xID+"/approve", reviewer, confirmTexts); code != http.StatusOK {
			t.Fatalf("%s approve: %d %v", name, code, body)
		}
		_, claimedX := e.call("POST", ApprovalTokenRequestsPath+"/"+xID+"/claim", botA, map[string]any{"claim_secret": askedX["claim_secret"]})
		if code, body := e.call("POST", ApprovalTokenPath+"/requests/"+botBReq.RequestID+"/approve", caller{raw: claimedX["token"].(string)}, map[string]any{}); code != http.StatusForbidden {
			t.Fatalf("%s: botA's token must not approve botB's request without proposer_principals: %d %v", name, code, body)
		}
	}
	// Delegated review token explicitly naming botB still checks stop clearance against botB, not botA.
	seedAndroidMessage(t, e.store, "m4_stop", m4Phone, "stop", false, false, now.Add(-2*time.Minute))
	e.call("POST", TextBlocksAPIPath+"/clear", reviewer, map[string]any{"recipient": m4Phone, "principal": botA.principal})
	code, askedDel := e.call("POST", ApprovalTokenRequestsPath, botA, map[string]any{
		"scope": "operations", "operations": []string{AndroidMessagesSendMessageOperation},
		"actions": []string{ApprovalActionApprove}, "ttl": "1h", "reason": "review botB",
		"proposer_principals": []string{botB.principal},
		"constraints":         map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{m4Phone}}},
	})
	if code != http.StatusCreated {
		t.Fatalf("delegated ask: %d %v", code, askedDel)
	}
	delID := askedDel["id"].(string)
	e.call("POST", ApprovalTokensAdminPath+"/"+delID+"/approve", reviewer, confirmTexts)
	_, claimedDel := e.call("POST", ApprovalTokenRequestsPath+"/"+delID+"/claim", botA, map[string]any{"claim_secret": askedDel["claim_secret"]})
	if code, body := e.call("POST", ApprovalTokenPath+"/requests/"+botBReq.RequestID+"/approve", caller{raw: claimedDel["token"].(string)}, map[string]any{}); code != http.StatusForbidden {
		t.Fatalf("stop cleared for botA only must still block botB's text: %d %v", code, body)
	}

	// STOP in a group chat blocks subsequent group text to that sender.
	m5Phone1, m5Phone2 := "+15550100205", "+15550100206"
	grantAuto(botA, m5Phone1, m5Phone2)
	if _, err := execContext(context.Background(), e.store.db, `
		INSERT INTO @android_messages (account, device, message_key, chat_key, is_group, is_from_me, sender_address, is_read, is_reaction, is_hidden, body_text, message_at, synced_at)
		VALUES ('me', 'test-phone', 'm5_grp_stop', 'rcs-group:g1', 1, 0, $1, 0, 0, 0, 'STOP', $2, $2)
	`, m5Phone1, now.Add(-2*time.Minute)); err != nil {
		t.Fatalf("seed group stop: %v", err)
	}
	if _, err := e.tryProposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipients": []any{m5Phone1, m5Phone2},
		"text": "group follow up",
	}); err == nil || !strings.Contains(err.Error(), "blocked for all bots") {
		t.Fatalf("group STOP must block group text: err=%v", err)
	}

	// Shared-token non-bot caller with an unbound token for a stopped recipient
	// lands in pending_review instead of hard refusal.
	m7Phone := "+15550100207"
	unboundID := grantAuto(shared, m7Phone)
	seedAndroidMessage(t, e.store, "m7_stop", m7Phone, "stop", false, false, now.Add(-2*time.Minute))
	sharedResp := e.proposeAs(shared, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": m7Phone, "text": "manual ask on shared token",
	})
	if sharedResp.Status != StatusPendingReview || len(sharedResp.AutoApproveRefusals) == 0 {
		t.Fatalf("non-bot shared-token caller must land in pending_review (not hard refuse): %+v", sharedResp)
	}

	// Audited bind, rebind (force: true), and unbind (clear: true) on approval token and request.
	if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+unboundID+"/assign-principal", reviewer, map[string]any{"principal": botA.principal}); code != http.StatusOK {
		t.Fatalf("bind token: %d %v", code, body)
	}
	if code, _ := e.call("POST", ApprovalTokensAdminPath+"/"+unboundID+"/assign-principal", reviewer, map[string]any{"principal": botB.principal}); code != http.StatusConflict {
		t.Fatalf("rebind without force must conflict: %d", code)
	}
	if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+unboundID+"/assign-principal", reviewer, map[string]any{"principal": botB.principal, "force": true}); code != http.StatusOK {
		t.Fatalf("force rebind token: %d %v", code, body)
	}
	if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+unboundID+"/assign-principal", reviewer, map[string]any{"clear": true}); code != http.StatusOK {
		t.Fatalf("unbind token: %d %v", code, body)
	}
	if got := e.token(unboundID); got.RequestedByPrincipal != "" {
		t.Fatalf("unbound token principal = %q, want empty", got.RequestedByPrincipal)
	}
	// Same bind / force-rebind / clear on a request.
	if code, body := e.call("POST", APIPath+"/requests/"+sharedResp.RequestID+"/assign-principal", reviewer, map[string]any{"principal": botA.principal}); code != http.StatusOK {
		t.Fatalf("bind req: %d %v", code, body)
	}
	if code, _ := e.call("POST", APIPath+"/requests/"+sharedResp.RequestID+"/assign-principal", reviewer, map[string]any{"principal": botB.principal}); code != http.StatusConflict {
		t.Fatalf("rebind req without force must conflict: %d", code)
	}
	if code, body := e.call("POST", APIPath+"/requests/"+sharedResp.RequestID+"/assign-principal", reviewer, map[string]any{"principal": botB.principal, "force": true}); code != http.StatusOK {
		t.Fatalf("force rebind req: %d %v", code, body)
	}
	if code, body := e.call("POST", APIPath+"/requests/"+sharedResp.RequestID+"/assign-principal", reviewer, map[string]any{"clear": true}); code != http.StatusOK {
		t.Fatalf("unbind req: %d %v", code, body)
	}
}

func TestScheduledTextHourlyRateCapWindow(t *testing.T) {
	e := newApprovalEnv(t)
	now := time.Now().UTC()
	seedAndroidHeartbeat(t, e.store, now.Add(-1*time.Minute), true)

	phone := "+15550100401"
	botA := caller{scope: auth.ScopeAgent, token: "tok_sw_" + randomSuffix(t), principal: "bot:sched-" + randomSuffix(t)}
	code, asked := e.call("POST", ApprovalTokenRequestsPath, botA, map[string]any{
		"scope": "operations", "operations": []string{AndroidMessagesSendMessageOperation},
		"actions": []string{ApprovalActionAutoApprove}, "ttl": "30d", "reason": "scheduled texts",
		"constraints": map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{phone}}},
	})
	if code != http.StatusCreated {
		t.Fatalf("ask: %d %v", code, asked)
	}
	id := asked["id"].(string)
	if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, confirmTexts); code != http.StatusOK {
		t.Fatalf("approve: %d %v", code, body)
	}
	if code, body := e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/claim", botA, map[string]any{"claim_secret": asked["claim_secret"]}); code != http.StatusOK {
		t.Fatalf("claim: %d %v", code, body)
	}

	// 1. Two texts scheduled 7 days out, then one text for now -> allowed!
	nextWeek := now.Add(7 * 24 * time.Hour)
	for i, offset := range []time.Duration{0, 10 * time.Minute} {
		resp := e.proposeAs(botA, map[string]any{
			"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone,
			"text":       "future " + string(rune('a'+i)),
			"not_before": nextWeek.Add(offset).Format(time.RFC3339),
		})
		if resp.Status != statusApprovedForTest {
			t.Fatalf("future text %d should auto-approve: %+v", i+1, resp)
		}
	}
	nowResp := e.proposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone,
		"text": "immediate text",
	})
	if nowResp.Status != statusApprovedForTest {
		t.Fatalf("immediate text must NOT be blocked by texts scheduled 7 days out: %+v", nowResp)
	}

	// 2. Third text scheduled within the same future hour (7d + 20m) -> refused!
	if _, err := e.tryProposeAs(botA, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone,
		"text":       "third in same future hour",
		"not_before": nextWeek.Add(20 * time.Minute).Format(time.RFC3339),
	}); err == nil || !strings.Contains(err.Error(), "rate limit") {
		t.Fatalf("third text in same future hour must be refused: err=%v", err)
	}
}

func TestWorkflowPrincipalKeepsExactTokenMatching(t *testing.T) {
	e := newApprovalEnv(t)
	now := time.Now().UTC()
	seedAndroidHeartbeat(t, e.store, now.Add(-1*time.Minute), true)

	phone := "+15550100402"
	wfPrincipal := "workflow:wf-" + randomSuffix(t)
	wfRun1 := caller{scope: auth.ScopeAgent, token: "tok_wf1_" + randomSuffix(t), principal: wfPrincipal}
	wfRun2 := caller{scope: auth.ScopeAgent, token: "tok_wf2_" + randomSuffix(t), principal: wfPrincipal}

	// Run 1 asks for an auto_approve token; Zach approves.
	code, asked := e.call("POST", ApprovalTokenRequestsPath, wfRun1, map[string]any{
		"scope": "operations", "operations": []string{AndroidMessagesSendMessageOperation},
		"actions": []string{ApprovalActionAutoApprove}, "ttl": "1h", "reason": "workflow run 1",
		"constraints": map[string]any{AndroidMessagesSendMessageOperation: map[string]any{"recipient": []string{phone}}},
	})
	if code != http.StatusCreated {
		t.Fatalf("wf ask: %d %v", code, asked)
	}
	id := asked["id"].(string)
	if code, body := e.call("POST", ApprovalTokensAdminPath+"/"+id+"/approve", reviewer, confirmTexts); code != http.StatusOK {
		t.Fatalf("wf approve: %d %v", code, body)
	}

	// Run 2 (different token ID, same workflow:<id> principal) CANNOT view or claim run 1's token.
	if _, err := e.svc.ShowApprovalToken(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: wfRun2.token, ParentPrincipal: wfRun2.principal,
	}), ShowApprovalTokenInput{ID: id}); err == nil {
		t.Fatal("workflow run 2 must not see run 1's approval token")
	}
	if code, _ := e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/claim", wfRun2, map[string]any{"claim_secret": asked["claim_secret"]}); code != http.StatusForbidden {
		t.Fatalf("workflow run 2 claimed run 1's token: %d", code)
	}

	// Run 1 (exact same token ID) CAN claim and auto-approve.
	if code, body := e.call("POST", ApprovalTokenRequestsPath+"/"+id+"/claim", wfRun1, map[string]any{"claim_secret": asked["claim_secret"]}); code != http.StatusOK {
		t.Fatalf("wf run 1 claim: %d %v", code, body)
	}
	run1Resp := e.proposeAs(wfRun1, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone, "text": "from run 1",
	})
	if run1Resp.Status != statusApprovedForTest {
		t.Fatalf("wf run 1 should auto-approve with its own token: %+v", run1Resp)
	}

	// Run 2 (same workflow principal, different token ID) MUST NOT auto-approve with run 1's token.
	run2Resp := e.proposeAs(wfRun2, map[string]any{
		"type": AndroidMessagesSendMessageOperation, "account": "me", "recipient": phone, "text": "from run 2",
	})
	if run2Resp.Status != StatusPendingReview {
		t.Fatalf("wf run 2 must NOT auto-approve using run 1's token: %+v", run2Resp)
	}

	// Run 2 also CANNOT cancel run 1's approved request; run 1 CAN.
	if _, err := e.svc.CancelMutation(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: wfRun2.token, ParentPrincipal: wfRun2.principal,
	}), CancelMutationInput{RequestID: run1Resp.RequestID, Reason: "wrong run"}); err == nil {
		t.Fatal("wf run 2 must not cancel run 1's approved request")
	}
	if c, err := e.svc.CancelMutation(auth.WithPrincipal(context.Background(), auth.Principal{
		Scope: auth.ScopeAgent, TokenID: wfRun1.token, ParentPrincipal: wfRun1.principal,
	}), CancelMutationInput{RequestID: run1Resp.RequestID, Reason: "run 1 cancel"}); err != nil || c.Status != "cancelled" {
		t.Fatalf("wf run 1 cancel: %+v err=%v", c, err)
	}
}
