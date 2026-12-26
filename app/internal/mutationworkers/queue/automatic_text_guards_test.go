package queue

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// TestClaimApprovedEnforcesAutomaticTextGuardsInBatch drives the real
// ClaimApproved path:
//  1. 4 queued token-approved automatic texts to one recipient in one claim
//     batch -> only 2 are claimed, 2 end failed_terminal with rate-cap reason.
//  2. A queued token-approved automatic text after the recipient sends "STOP"
//     -> 0 claimed, ends failed_terminal with stop reason.
//  3. A hand-approved text (approved_by = 'app:phone') to that same stopped,
//     rate-capped recipient -> still claimed normally.
func TestClaimApprovedEnforcesAutomaticTextGuardsInBatch(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	now := time.Now().UTC()

	// Ensure ops.uploader_heartbeats and base_android_messages.messages exist.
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
	} {
		if _, err := worker.db.ExecContext(ctx, expand(stmt)); err != nil {
			t.Fatalf("ensure test table: %v", err)
		}
	}
	if _, err := worker.db.ExecContext(ctx, expand(`
		INSERT INTO @uploader_heartbeats (pipeline, device, ran_at, status, exit_code, updated_at, sync_version)
		VALUES ('android_messages', 'test-phone', $1, 'ok', 0, $1, $2)
		ON CONFLICT (pipeline, device) DO UPDATE SET ran_at = EXCLUDED.ran_at, status = 'ok', exit_code = 0, updated_at = EXCLUDED.updated_at, sync_version = EXCLUDED.sync_version
	`), now.Add(-1*time.Minute), now.UnixMicro()); err != nil {
		t.Fatalf("seed heartbeat: %v", err)
	}

	// Seed an active approval token so claim-time token revocation check passes.
	tokenID := fmt.Sprintf("tokq%012d", now.UnixNano()%1000000000000)
	if _, err := worker.db.ExecContext(ctx, expand(`
		INSERT INTO @mutation_approval_tokens (
			id, status, requested_by_client, requested_by_token_id, requested_by_principal,
			reason, requested_scope, requested_ttl_seconds, request_expires_at,
			granted_scope, granted_ttl_seconds, expires_at
		) VALUES (
			$1, 'active', 'test-bot', 'tok_child', 'bot:queue-alpha',
			'queue test', 'operations', 3600, $2,
			'operations', 3600, $2
		)
	`), tokenID, now.Add(time.Hour)); err != nil {
		t.Fatalf("seed approval token: %v", err)
	}

	seedApprovedText := func(label, phone, approvedBy string) mutations.Request {
		t.Helper()
		req, err := app.CreateRequest(ctx, mutations.CreateRequestInput{
			Title:                fmt.Sprintf("%s %s %d", t.Name(), label, time.Now().UnixNano()),
			Reason:               "claim batch test",
			RequestedBy:          "test-bot",
			RequestedByTokenID:   "tok_child",
			RequestedByPrincipal: "bot:queue-alpha",
			Mutations: []mutations.MutationInput{{
				Type:      mutations.AndroidMessagesSendMessageOperation,
				Account:   "me",
				Recipient: phone,
				Text:      "msg " + label,
			}},
		})
		if err != nil {
			t.Fatalf("create %s: %v", label, err)
		}
		if _, err := worker.db.ExecContext(ctx, expand(`
			UPDATE @upstream_mutation_requests SET status = 'approved', approved_by = $2, approved_at = $3 WHERE id = $1
		`), req.ID, approvedBy, now.Add(-10*time.Second)); err != nil {
			t.Fatalf("approve req %s: %v", label, err)
		}
		if _, err := worker.db.ExecContext(ctx, expand(`
			UPDATE @upstream_mutations SET status = 'approved', approved_by = $2, approved_at = $3 WHERE request_id = $1
		`), req.ID, approvedBy, now.Add(-10*time.Second)); err != nil {
			t.Fatalf("approve mut %s: %v", label, err)
		}
		return req
	}

	// (a) 4 queued token-approved automatic texts to one recipient in one batch ->
	// only 2 claimed, 2 ended failed_terminal with rate-cap reason.
	batchPhone := "+15550100301"
	var batchReqs []mutations.Request
	for i := 1; i <= 4; i++ {
		batchReqs = append(batchReqs, seedApprovedText(fmt.Sprintf("batch-%d", i), batchPhone, mutations.ApprovalTokenActorPrefix+tokenID))
	}
	claimed, err := worker.ClaimApproved(ctx, 25, "test-worker", []string{mutations.AndroidMessagesProvider})
	if err != nil {
		t.Fatalf("ClaimApproved batch: %v", err)
	}
	claimedForBatch := 0
	for _, m := range claimed {
		if m.Payload["recipient"] == batchPhone {
			claimedForBatch++
		}
	}
	if claimedForBatch != 2 {
		t.Fatalf("batch: claimed %d of 4 texts for %s, want 2", claimedForBatch, batchPhone)
	}
	failedRate := 0
	for _, req := range batchReqs {
		got, err := app.GetRequest(ctx, req.ID, mutations.AllMutations)
		if err != nil {
			t.Fatalf("GetRequest %s: %v", req.ID, err)
		}
		if got.Mutations[0].Status == "failed_terminal" {
			if !strings.Contains(got.Mutations[0].Error, "rate limit") {
				t.Fatalf("batch: failed_terminal error = %q, want rate limit", got.Mutations[0].Error)
			}
			failedRate++
		}
	}
	if failedRate != 2 {
		t.Fatalf("batch: failed_terminal count = %d, want 2", failedRate)
	}

	// Closing the two as "outcome unknown" frees no place: they may have gone out.
	for _, m := range claimed {
		if _, err := worker.db.ExecContext(ctx, expand(`UPDATE @upstream_mutations SET claimed_at = now() - interval '20 minutes' WHERE id = $1`), m.ID); err != nil {
			t.Fatal(err)
		}
		if m.Payload["recipient"] == batchPhone {
			if _, err := app.CloseUnknown(ctx, m.RequestID, "app:test"); err != nil {
				t.Fatal(err)
			}
		}
	}
	seedApprovedText("after-close", batchPhone, mutations.ApprovalTokenActorPrefix+tokenID)
	if again, err := worker.ClaimApproved(ctx, 25, "test-worker", []string{mutations.AndroidMessagesProvider}); err != nil || len(again) != 0 {
		t.Fatalf("after closing: claimed %d (%v), want 0", len(again), err)
	}

	// (b) Queued token-approved text after recipient sends "STOP" -> 0 claimed, failed_terminal.
	stopPhone := "+15550100302"
	stopReq := seedApprovedText("after-stop", stopPhone, mutations.ApprovalTokenActorPrefix+tokenID)
	if _, err := worker.db.ExecContext(ctx, expand(`
		INSERT INTO @android_messages (account, device, message_key, chat_key, is_group, is_from_me, is_read, is_reaction, is_hidden, body_text, message_at, synced_at)
		VALUES ('me', 'test-phone', 'q_stop_1', $1, 0, 0, 0, 0, 0, 'STOP', $2, $2)
	`), stopPhone, now.Add(-5*time.Second)); err != nil {
		t.Fatalf("seed stop: %v", err)
	}
	// (c) Hand-approved text to the SAME stopped recipient -> MUST still be claimed!
	handReq := seedApprovedText("hand-approved", stopPhone, "app:phone")

	claimed2, err := worker.ClaimApproved(ctx, 25, "test-worker", []string{mutations.AndroidMessagesProvider})
	if err != nil {
		t.Fatalf("ClaimApproved stop+hand: %v", err)
	}
	claimedIDs := map[string]bool{}
	for _, m := range claimed2 {
		claimedIDs[m.RequestID] = true
	}
	if claimedIDs[stopReq.ID] {
		t.Fatalf("stop: token-approved text %s must NOT be claimed after STOP", stopReq.ID)
	}
	if !claimedIDs[handReq.ID] {
		t.Fatalf("hand: hand-approved text %s MUST still be claimed despite STOP", handReq.ID)
	}
	gotStop, err := app.GetRequest(ctx, stopReq.ID, mutations.AllMutations)
	if err != nil {
		t.Fatalf("GetRequest stopReq: %v", err)
	}
	if gotStop.Mutations[0].Status != "failed_terminal" || !strings.Contains(gotStop.Mutations[0].Error, "blocked for all bots") {
		t.Fatalf("stop: got status=%q error=%q, want failed_terminal with stop reason", gotStop.Mutations[0].Status, gotStop.Mutations[0].Error)
	}
}
