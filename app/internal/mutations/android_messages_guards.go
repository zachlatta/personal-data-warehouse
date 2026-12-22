package mutations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

// Automatic text safety guards (Decision 9): enforced ONLY on approval-token
// paths (autoApproveWithToken and UseApprovalToken approve), NEVER on texts
// Zach approves by hand. Every guard refuses at once with the reason so
// nothing waits in limbo or sends stale later:
//
//  1. Text feed freshness: ops.uploader_heartbeats for pipeline 'android_messages'
//     must have a healthy check-in within 15 minutes.
//  2. Opt-out ("stop"): any standalone opt-out text from a recipient newer than
//     their cleared_at in ops.automatic_text_blocks blocks all bots until Zach
//     clears it.
//  3. Newer unread reply: if last_seen_message_at is set on the proposal, any
//     incoming message from the recipient newer than that refuses; otherwise,
//     any unread incoming message newer than the last outgoing message refuses.
//  4. Fleet-wide rate cap: at most 2 automatic texts per hour per recipient
//     across all bots (counting approval-token approvals in the last hour plus
//     this request).

const (
	automaticTextFeedMaxAge             = 15 * time.Minute
	automaticTextMaxPerHourPerRecipient = 2
	automaticTextRecipientLockPrefix    = "pdw_auto_text_recipient:"
	TextBlocksAPIPath                   = APIPath + "/text-blocks"
)

var stopTextPhrases = map[string]bool{
	"stop":                   true,
	"stop texting":           true,
	"stop texting me":        true,
	"please stop":            true,
	"please stop texting":    true,
	"please stop texting me": true,
	"unsubscribe":            true,
	"opt out":                true,
	"opt-out":                true,
}

// isStopTextMessage reports whether an incoming text body is a standalone
// opt-out ("stop", "STOP!", "please stop texting me.", etc.).
func isStopTextMessage(body string) bool {
	cleaned := strings.ToLower(strings.TrimSpace(body))
	cleaned = strings.TrimRight(cleaned, ".!?,;: \t\r\n")
	cleaned = strings.TrimSpace(cleaned)
	if cleaned == "" {
		return false
	}
	// Collapse internal whitespace so "please   stop" matches "please stop".
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	return stopTextPhrases[cleaned]
}

// AutomaticTextBlock is one row of ops.automatic_text_blocks.
type AutomaticTextBlock struct {
	Recipient       string    `json:"recipient"`
	StopMessageAt   time.Time `json:"stop_message_at"`
	StopMessageText string    `json:"stop_message_text"`
	ClearedAt       time.Time `json:"cleared_at"`
	ClearedBy       string    `json:"cleared_by"`
	UpdatedAt       time.Time `json:"updated_at"`
}

func (b AutomaticTextBlock) JSON() map[string]any {
	return map[string]any{
		"recipient":         b.Recipient,
		"stop_message_at":   nullableTime(b.StopMessageAt),
		"stop_message_text": b.StopMessageText,
		"cleared_at":        nullableTime(b.ClearedAt),
		"cleared_by":        b.ClearedBy,
		"updated_at":        b.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

func mutationTextRecipients(payload map[string]any) ([]string, error) {
	raw, _, err := textRecipientTargets(payload)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		norm, err := normalizeAndroidMessagesRecipient(item)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, norm) {
			out = append(out, norm)
		}
	}
	return out, nil
}

// automaticTextGuardRefusals checks every automatic-text safety rule for the
// pending android_messages.send_message mutations in f. Called under the
// request + approval-token transaction locks.
func automaticTextGuardRefusals(ctx context.Context, tx *sql.Tx, f requestFacts, now time.Time) ([]string, error) {
	type textItem struct {
		mutation   mutationFact
		recipients []string
		seenAt     time.Time
		hasSeenAt  bool
	}
	var items []textItem
	recipientCounts := map[string]int{}
	for _, m := range f.pending() {
		if m.Operation != AndroidMessagesSendMessageOperation {
			continue
		}
		recipients, err := mutationTextRecipients(m.Payload)
		if err != nil {
			return []string{fmt.Sprintf("mutation %s has unreadable text recipients: %v", m.ID, err)}, nil
		}
		item := textItem{mutation: m, recipients: recipients}
		if rawSeen := strings.TrimSpace(stringFromAny(m.Payload["last_seen_message_at"])); rawSeen != "" {
			parsed, err := time.Parse(time.RFC3339, rawSeen)
			if err != nil {
				return []string{fmt.Sprintf("mutation %s has invalid last_seen_message_at %q", m.ID, rawSeen)}, nil
			}
			item.seenAt = parsed.UTC()
			item.hasSeenAt = true
		}
		items = append(items, item)
		for _, r := range recipients {
			recipientCounts[r]++
		}
	}
	if len(items) == 0 {
		return nil, nil
	}

	recipients := make([]string, 0, len(recipientCounts))
	for r := range recipientCounts {
		recipients = append(recipients, r)
	}
	slices.Sort(recipients)

	// Serialize per-recipient rate checks in sorted order so concurrent
	// automatic texts from different bots cannot race past the 2/hr cap.
	for _, r := range recipients {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, automaticTextRecipientLockPrefix+r); err != nil {
			return nil, err
		}
	}

	var reasons []string

	// 1. Text feed freshness (15 min ceiling on android_messages uploader heartbeat).
	freshnessReason, err := checkTextFeedFreshness(ctx, tx, now)
	if err != nil {
		return nil, err
	}
	if freshnessReason != "" {
		reasons = append(reasons, freshnessReason)
	}

	// 2. "stop" opt-out block (blocks all bots until Zach clears it).
	for _, r := range recipients {
		stopReason, err := checkRecipientStopBlock(ctx, tx, r, now)
		if err != nil {
			return nil, err
		}
		if stopReason != "" {
			reasons = append(reasons, stopReason)
		}
	}

	// 3. Newer unread reply (per mutation, respecting last_seen_message_at when given).
	for _, item := range items {
		for _, r := range item.recipients {
			replyReason, err := checkRecipientNewerReply(ctx, tx, r, item.seenAt, item.hasSeenAt)
			if err != nil {
				return nil, err
			}
			if replyReason != "" {
				reasons = append(reasons, replyReason)
			}
		}
	}

	// 4. Fleet-wide rate cap: at most 2 automatic texts per hour per recipient.
	for _, r := range recipients {
		rateReason, err := checkRecipientHourlyRateCap(ctx, tx, f.ID, r, recipientCounts[r], now)
		if err != nil {
			return nil, err
		}
		if rateReason != "" {
			reasons = append(reasons, rateReason)
		}
	}

	return reasons, nil
}

func checkTextFeedFreshness(ctx context.Context, tx *sql.Tx, now time.Time) (string, error) {
	var lastOK sql.NullTime
	err := queryRowContext(ctx, tx, `
		SELECT max(ran_at) FROM @uploader_heartbeats
		WHERE pipeline = 'android_messages' AND status = 'ok' AND exit_code = 0
	`).Scan(&lastOK)
	if err != nil {
		return "", err
	}
	if !lastOK.Valid || !isSet(lastOK.Time) {
		return "text feed (android_messages) has no healthy check-in; automatic texts are refused until the phone checks in", nil
	}
	age := now.Sub(lastOK.Time.UTC())
	if age > automaticTextFeedMaxAge {
		return fmt.Sprintf("text feed (android_messages) last healthy check-in was %s ago (limit %s); automatic texts are refused until the phone checks in",
			age.Truncate(time.Second), automaticTextFeedMaxAge), nil
	}
	return "", nil
}

func checkRecipientStopBlock(ctx context.Context, tx *sql.Tx, recipient string, now time.Time) (string, error) {
	var clearedAt time.Time
	err := queryRowContext(ctx, tx, `SELECT cleared_at FROM @automatic_text_blocks WHERE recipient = $1`, recipient).Scan(&clearedAt)
	if errors.Is(err, sql.ErrNoRows) {
		clearedAt = time.Unix(0, 0).UTC()
	} else if err != nil {
		return "", err
	}
	rows, err := queryContext(ctx, tx, `
		SELECT message_at, body_text
		FROM @android_messages
		WHERE chat_key = $1 AND is_group = 0 AND is_from_me = 0 AND is_reaction = 0
		  AND COALESCE(body_text, '') <> '' AND message_at > $2
		ORDER BY message_at DESC
		LIMIT 50
	`, recipient, clearedAt)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	for rows.Next() {
		var at time.Time
		var body string
		if err := rows.Scan(&at, &body); err != nil {
			return "", err
		}
		if isStopTextMessage(body) {
			rows.Close()
			if _, err := execContext(ctx, tx, `
				INSERT INTO @automatic_text_blocks AS b (recipient, stop_message_at, stop_message_text, updated_at)
				VALUES ($1, $2, $3, $4)
				ON CONFLICT (recipient) DO UPDATE SET
					stop_message_at = GREATEST(b.stop_message_at, EXCLUDED.stop_message_at),
					stop_message_text = CASE WHEN EXCLUDED.stop_message_at >= b.stop_message_at THEN EXCLUDED.stop_message_text ELSE b.stop_message_text END,
					updated_at = EXCLUDED.updated_at
			`, recipient, at.UTC(), strings.TrimSpace(body), now); err != nil {
				return "", err
			}
			return fmt.Sprintf("recipient %s texted %q at %s; automatic texts to them are blocked for all bots until Zach clears it",
				recipient, strings.TrimSpace(body), at.UTC().Format(time.RFC3339)), nil
		}
	}
	return "", rows.Err()
}

func checkRecipientNewerReply(ctx context.Context, tx *sql.Tx, recipient string, seenAt time.Time, hasSeenAt bool) (string, error) {
	if hasSeenAt {
		var newest sql.NullTime
		err := queryRowContext(ctx, tx, `
			SELECT max(message_at)
			FROM @android_messages
			WHERE chat_key = $1 AND is_group = 0 AND is_from_me = 0 AND is_reaction = 0 AND is_hidden = 0
			  AND message_at > $2
		`, recipient, seenAt).Scan(&newest)
		if err != nil {
			return "", err
		}
		if newest.Valid && isSet(newest.Time) {
			return fmt.Sprintf("recipient %s sent a newer reply at %s after last_seen_message_at %s; reread the thread and propose again",
				recipient, newest.Time.UTC().Format(time.RFC3339), seenAt.UTC().Format(time.RFC3339)), nil
		}
		return "", nil
	}
	var lastOutgoing sql.NullTime
	if err := queryRowContext(ctx, tx, `
		SELECT max(message_at)
		FROM @android_messages
		WHERE chat_key = $1 AND is_group = 0 AND is_from_me = 1 AND is_reaction = 0 AND is_hidden = 0
	`, recipient).Scan(&lastOutgoing); err != nil {
		return "", err
	}
	cutoff := time.Unix(0, 0).UTC()
	if lastOutgoing.Valid && isSet(lastOutgoing.Time) {
		cutoff = lastOutgoing.Time.UTC()
	}
	var newestUnread sql.NullTime
	if err := queryRowContext(ctx, tx, `
		SELECT max(message_at)
		FROM @android_messages
		WHERE chat_key = $1 AND is_group = 0 AND is_from_me = 0 AND is_read = 0 AND is_reaction = 0 AND is_hidden = 0
		  AND message_at > $2
	`, recipient, cutoff).Scan(&newestUnread); err != nil {
		return "", err
	}
	if newestUnread.Valid && isSet(newestUnread.Time) {
		return fmt.Sprintf("recipient %s has a newer unread reply at %s; reread the thread and propose again with last_seen_message_at",
			recipient, newestUnread.Time.UTC().Format(time.RFC3339)), nil
	}
	return "", nil
}

func checkRecipientHourlyRateCap(ctx context.Context, tx *sql.Tx, currentRequestID, recipient string, addCount int, now time.Time) (string, error) {
	var recent int
	err := queryRowContext(ctx, tx, `
		SELECT count(*)
		FROM @upstream_mutations
		WHERE operation = $1
		  AND starts_with(approved_by, $2)
		  AND approved_at >= $3
		  AND request_id <> $4
		  AND status NOT IN ('pending_review', 'rejected', 'withdrawn', 'cancelled')
		  AND (payload_json->>'recipient' = $5
		       OR (jsonb_typeof(payload_json->'recipients') = 'array' AND payload_json->'recipients' ? $5))
	`, AndroidMessagesSendMessageOperation, ApprovalTokenActorPrefix, now.Add(-time.Hour), currentRequestID, recipient).Scan(&recent)
	if err != nil {
		return "", err
	}
	if recent+addCount > automaticTextMaxPerHourPerRecipient {
		return fmt.Sprintf("automatic text rate limit for %s: %d sent or approved in the last hour (limit %d/hour across all bots)",
			recipient, recent, automaticTextMaxPerHourPerRecipient), nil
	}
	return "", nil
}

type automaticTextBlockStore interface {
	ClearAutomaticTextBlock(ctx context.Context, recipient, actor string, now time.Time) (AutomaticTextBlock, error)
	ListAutomaticTextBlocks(ctx context.Context) ([]AutomaticTextBlock, error)
}

// ClearAutomaticTextBlock records Zach's clearance of a recipient's "stop"
// block so automatic texts may resume unless the recipient texts stop again.
func (s *PostgresStore) ClearAutomaticTextBlock(ctx context.Context, recipient, actor string, now time.Time) (AutomaticTextBlock, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	norm, err := normalizeAndroidMessagesRecipient(recipient)
	if err != nil {
		return AutomaticTextBlock{}, invalidProposalInput(err)
	}
	if err := s.EnsureTables(ctx); err != nil {
		return AutomaticTextBlock{}, err
	}
	var block AutomaticTextBlock
	err = queryRowContext(ctx, s.db, `
		INSERT INTO @automatic_text_blocks (recipient, cleared_at, cleared_by, updated_at)
		VALUES ($1, $2, $3, $2)
		ON CONFLICT (recipient) DO UPDATE SET
			cleared_at = EXCLUDED.cleared_at,
			cleared_by = EXCLUDED.cleared_by,
			updated_at = EXCLUDED.updated_at
		RETURNING recipient, stop_message_at, stop_message_text, cleared_at, cleared_by, updated_at
	`, norm, now.UTC(), actor).Scan(&block.Recipient, &block.StopMessageAt, &block.StopMessageText, &block.ClearedAt, &block.ClearedBy, &block.UpdatedAt)
	return block, err
}

// ListAutomaticTextBlocks returns recorded automatic-text stop blocks, newest first.
func (s *PostgresStore) ListAutomaticTextBlocks(ctx context.Context) ([]AutomaticTextBlock, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return nil, err
	}
	rows, err := queryContext(ctx, s.db, `
		SELECT recipient, stop_message_at, stop_message_text, cleared_at, cleared_by, updated_at
		FROM @automatic_text_blocks
		ORDER BY updated_at DESC, recipient ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AutomaticTextBlock{}
	for rows.Next() {
		var b AutomaticTextBlock
		if err := rows.Scan(&b.Recipient, &b.StopMessageAt, &b.StopMessageText, &b.ClearedAt, &b.ClearedBy, &b.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Service) apiTextBlocks(w http.ResponseWriter, r *http.Request) {
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, TextBlocksAPIPath), "/")
	if rest == "clear" && r.Method == http.MethodPost {
		if !requestCanReview(r) {
			apiError(w, http.StatusForbidden, reviewerOnlyMessage)
			return
		}
	}
	store, ok := s.store.(automaticTextBlockStore)
	if !ok {
		apiError(w, http.StatusServiceUnavailable, "automatic text blocks need the Postgres store")
		return
	}
	switch {
	case rest == "" && r.Method == http.MethodGet:
		blocks, err := store.ListAutomaticTextBlocks(r.Context())
		if err != nil {
			apiStoreError(w, err)
			return
		}
		items := make([]map[string]any, 0, len(blocks))
		for _, b := range blocks {
			items = append(items, b.JSON())
		}
		apiJSON(w, http.StatusOK, map[string]any{"text_blocks": items})
	case rest == "clear" && r.Method == http.MethodPost:
		var body struct {
			Recipient string `json:"recipient"`
		}
		if err := decodeStrictJSON(r, &body, false); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		block, err := store.ClearAutomaticTextBlock(r.Context(), body.Recipient, apiReviewerActorPrefix+requestActor(r.Context()), s.now().UTC())
		if err != nil {
			var inputErr *proposalInputError
			if errors.As(err, &inputErr) {
				apiError(w, http.StatusBadRequest, err.Error())
				return
			}
			apiStoreError(w, err)
			return
		}
		apiJSON(w, http.StatusOK, map[string]any{"text_block": block.JSON()})
	default:
		http.NotFound(w, r)
	}
}
