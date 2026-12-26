package mutations

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// Automatic text safety guards: enforced ONLY on approval-token
// paths (autoApproveWithToken, UseApprovalToken approve, and claim-time
// re-check for token-approved texts), NEVER on texts Zach approves by hand.
//
//  1. Text feed freshness: ops.uploader_heartbeats for pipeline 'android_messages'
//     must have a healthy check-in within 15 minutes.
//  2. Opt-out ("stop"): any standalone/short opt-out text from a recipient
//     (1:1 or group) newer than their effective cleared_at in
//     ops.automatic_text_blocks blocks all bots until Zach clears it (globally
//     or for a specific principal). Stored stop_message_at is always consulted
//     so later ordinary messages never erase a stop.
//  3. Newer unread reply: if last_seen_message_at (full RFC3339Nano precision,
//     never in the future) is set on the proposal, any incoming message from
//     the recipient (or in the group chat) newer than that refuses; otherwise,
//     any unread incoming message newer than the last outgoing message refuses.
//  4. Fleet-wide rate cap: at most 2 automatic texts per hour per recipient
//     across all bots (counting approval-token texts approved, claimed, or
//     scheduled in the last hour plus this request).

const (
	automaticTextFeedMaxAge             = 15 * time.Minute
	automaticTextMaxPerHourPerRecipient = 2
	automaticTextRecipientLockPrefix    = "pdw_auto_text_recipient:"
	automaticTextFutureSkewLimit        = 30 * time.Second
	TextBlocksAPIPath                   = APIPath + "/text-blocks"
)

var stopTextExactPhrases = map[string]bool{
	"stop":                     true,
	"stop please":              true,
	"please stop":              true,
	"stop it":                  true,
	"stop it please":           true,
	"stop now":                 true,
	"stop stop":                true,
	"stop texting":             true,
	"stop texting me":          true,
	"stop texting me please":   true,
	"please stop texting":      true,
	"please stop texting me":   true,
	"stop messaging":           true,
	"stop messaging me":        true,
	"stop messaging me please": true,
	"please stop messaging":    true,
	"please stop messaging me": true,
	"stop sending":             true,
	"stop sending texts":       true,
	"stop sending messages":    true,
	"stop updating me":         true,
	"stop updates":             true,
	"unsubscribe":              true,
	"opt out":                  true,
	"optout":                   true,
	"don't text me":            true,
	"dont text me":             true,
	"do not text me":           true,
	"don't message me":         true,
	"dont message me":          true,
	"do not message me":        true,
	"no more texts":            true,
	"no more messages":         true,
	"leave me alone":           true,
}

var stopLeadingFollowers = map[string]bool{
	"please": true, "it": true, "now": true, "stop": true,
	"texting": true, "messaging": true, "sending": true,
	"updating": true, "updates": true, "bot": true, "this": true,
}

// normalizeStopText strips quotes, punctuation, emoji, and extra whitespace,
// keeping lowercase ASCII/Unicode letters, digits, and internal apostrophes.
func normalizeStopText(body string) string {
	var b strings.Builder
	b.Grow(len(body))
	prevSpace := true
	for _, r := range strings.ToLower(body) {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			b.WriteRune(r)
			prevSpace = false
		case r == '\'' || r == '\u2019':
			if !prevSpace {
				b.WriteRune('\'')
			}
		default:
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
		}
	}
	words := strings.Fields(b.String())
	for i, w := range words {
		words[i] = strings.Trim(w, "'")
	}
	out := make([]string, 0, len(words))
	for _, w := range words {
		if w != "" {
			out = append(out, w)
		}
	}
	return strings.Join(out, " ")
}

// isStopTextMessage reports whether an incoming text body is an opt-out
// ("stop", "STOP!", "\"stop\"", "stop please", "stop it", "STOP STOP",
// "stop 🛑", "stop messaging me", "please stop texting me", etc.).
func isStopTextMessage(body string) bool {
	cleaned := normalizeStopText(body)
	if cleaned == "" {
		return false
	}
	if stopTextExactPhrases[cleaned] {
		return true
	}
	words := strings.Fields(cleaned)
	if len(words) >= 2 && len(words) <= 5 {
		if words[0] == "stop" && stopLeadingFollowers[words[1]] {
			return true
		}
		if words[0] == "please" && words[1] == "stop" {
			return true
		}
	}
	return false
}

// AutomaticTextBlock is one row of ops.automatic_text_blocks.
// Principal == "" is the global block/clearance; a non-empty principal
// ("bot:<id>" or "workflow:<id>") scopes a clearance to that one bot while
// keeping every other bot blocked.
type AutomaticTextBlock struct {
	Recipient       string    `json:"recipient"`
	Principal       string    `json:"principal"`
	StopMessageAt   time.Time `json:"stop_message_at"`
	StopMessageText string    `json:"stop_message_text"`
	ClearedAt       time.Time `json:"cleared_at"`
	ClearedBy       string    `json:"cleared_by"`
	UpdatedAt       time.Time `json:"updated_at"`
}

func (b AutomaticTextBlock) JSON() map[string]any {
	return map[string]any{
		"recipient":         b.Recipient,
		"principal":         b.Principal,
		"stop_message_at":   nullableTime(b.StopMessageAt),
		"stop_message_text": b.StopMessageText,
		"cleared_at":        nullableTime(b.ClearedAt),
		"cleared_by":        b.ClearedBy,
		"updated_at":        b.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

// automaticTextRefusalError signals that an active auto_approve token matched
// a text proposal, but an automatic-text safety guard refused it. For a
// verified bot/workflow principal, CreateRequest rolls back the proposal so
// the text never waits in pending_review, persists any detected stop block,
// audits the refused use, and returns the reason immediately to the bot.
type automaticTextRefusalError struct {
	TokenID    string
	Reasons    []string
	StopBlocks []AutomaticTextBlock
}

func (e *automaticTextRefusalError) Error() string {
	return "automatic text refused: " + strings.Join(e.Reasons, "; ")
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

// LockAutomaticTextRecipients locks every distinct recipient across payloads
// in sorted order so a multi-mutation claim batch takes per-recipient locks in
// the same deterministic order as proposal-time approval.
func LockAutomaticTextRecipients(ctx context.Context, tx *sql.Tx, payloads []map[string]any) error {
	seen := map[string]bool{}
	var recipients []string
	for _, payload := range payloads {
		rs, err := mutationTextRecipients(payload)
		if err != nil {
			continue
		}
		for _, r := range rs {
			if !seen[r] {
				seen[r] = true
				recipients = append(recipients, r)
			}
		}
	}
	slices.Sort(recipients)
	for _, r := range recipients {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, automaticTextRecipientLockPrefix+r); err != nil {
			return err
		}
	}
	return nil
}

// CheckAutomaticTextClaimGuards re-checks every automatic-text safety rule at
// worker claim time for a token-approved android_messages.send_message
// mutation, accounting for inBatchCounts (automatic texts already accepted for
// claim in this ClaimApproved pass per recipient). Returns the mutation's
// normalized recipients and any refusal reasons. Hand-approved texts must
// never call this.
func CheckAutomaticTextClaimGuards(ctx context.Context, tx *sql.Tx, mutationID, requestID, operation string, payload map[string]any, inBatchCounts map[string]int, now time.Time) ([]string, []string, error) {
	if operation != AndroidMessagesSendMessageOperation {
		return nil, nil, nil
	}
	recipients, rerr := mutationTextRecipients(payload)
	if rerr != nil {
		return nil, []string{fmt.Sprintf("mutation %s has unreadable text recipients: %v", mutationID, rerr)}, nil
	}
	var principal string
	err := queryRowContext(ctx, tx, `SELECT requested_by_principal FROM @upstream_mutation_requests WHERE id = $1`, requestID).Scan(&principal)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, nil, err
	}
	f := requestFacts{
		ID:                   requestID,
		RequestedByPrincipal: principal,
		Mutations: []mutationFact{{
			ID:        mutationID,
			Operation: operation,
			Status:    "pending_review",
			Payload:   payload,
		}},
	}
	reasons, _, err := automaticTextGuardRefusals(ctx, tx, f, principal, mutationID, inBatchCounts, now)
	return recipients, reasons, err
}

// automaticTextGuardRefusals checks every automatic-text safety rule for the
// pending android_messages.send_message mutations in f. Called under the
// request + approval-token transaction locks. callerPrincipal is the proposing
// bot's verified principal ("bot:<id>" / "workflow:<id>") if any, used to
// check per-principal stop clearances. excludeMutationID, when set (claim-time
// re-check), excludes that mutation from the hourly rate count; inBatchCounts
// adds any texts already accepted in the current ClaimApproved pass.
func automaticTextGuardRefusals(ctx context.Context, tx *sql.Tx, f requestFacts, callerPrincipal, excludeMutationID string, inBatchCounts map[string]int, now time.Time) ([]string, []AutomaticTextBlock, error) {
	type textItem struct {
		mutation   mutationFact
		recipients []string
		isGroup    bool
		seenAt     time.Time
		hasSeenAt  bool
		sendAt     time.Time
	}
	var items []textItem
	recipientCounts := map[string]int{}
	for _, m := range f.pending() {
		if m.Operation != AndroidMessagesSendMessageOperation {
			continue
		}
		recipients, err := mutationTextRecipients(m.Payload)
		if err != nil {
			return []string{fmt.Sprintf("mutation %s has unreadable text recipients: %v", m.ID, err)}, nil, nil
		}
		sendAt := now
		if m.NotBefore.After(now) {
			sendAt = m.NotBefore.UTC()
		}
		item := textItem{mutation: m, recipients: recipients, isGroup: len(recipients) > 1, sendAt: sendAt}
		if rawSeen := strings.TrimSpace(stringFromAny(m.Payload["last_seen_message_at"])); rawSeen != "" {
			parsed, err := time.Parse(time.RFC3339Nano, rawSeen)
			if err != nil {
				return []string{fmt.Sprintf("mutation %s has invalid last_seen_message_at %q", m.ID, rawSeen)}, nil, nil
			}
			if parsed.After(now.Add(automaticTextFutureSkewLimit)) {
				return []string{fmt.Sprintf("mutation %s has last_seen_message_at %q in the future", m.ID, rawSeen)}, nil, nil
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
		return nil, nil, nil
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
			return nil, nil, err
		}
	}

	var reasons []string
	var detectedStops []AutomaticTextBlock

	// 1. Text feed freshness (15 min ceiling on android_messages uploader heartbeat).
	freshnessReason, err := checkTextFeedFreshness(ctx, tx, now)
	if err != nil {
		return nil, nil, err
	}
	if freshnessReason != "" {
		reasons = append(reasons, freshnessReason)
	}

	// 2. "stop" opt-out block (blocks all bots unless Zach cleared globally or for this principal).
	for _, r := range recipients {
		stopReason, stopBlock, err := checkRecipientStopBlock(ctx, tx, r, callerPrincipal, now)
		if err != nil {
			return nil, nil, err
		}
		if stopReason != "" {
			reasons = append(reasons, stopReason)
			if stopBlock != nil {
				detectedStops = append(detectedStops, *stopBlock)
			}
		}
	}

	// 3. Newer unread reply (1:1 per recipient, and group chat for group texts).
	for _, item := range items {
		if item.isGroup {
			replyReason, err := checkGroupNewerReply(ctx, tx, item.recipients, item.seenAt, item.hasSeenAt)
			if err != nil {
				return nil, nil, err
			}
			if replyReason != "" {
				reasons = append(reasons, replyReason)
			}
		}
		for _, r := range item.recipients {
			replyReason, err := checkRecipientNewerReply(ctx, tx, r, item.seenAt, item.hasSeenAt)
			if err != nil {
				return nil, nil, err
			}
			if replyReason != "" {
				reasons = append(reasons, replyReason)
			}
		}
	}

	// 4. Fleet-wide rate cap: at most 2 automatic texts per hour per recipient.
	// At claim time (excludeMutationID != ""), evaluate against now plus in-batch
	// counts. At approval time, evaluate each text against the 1-hour window
	// around its own send time (not_before if in the future, else now) so texts
	// scheduled far in the future do not block immediate texts.
	if excludeMutationID != "" {
		for _, r := range recipients {
			rateReason, err := checkRecipientHourlyRateCap(ctx, tx, f.ID, excludeMutationID, r, recipientCounts[r]+inBatchCounts[r], now)
			if err != nil {
				return nil, nil, err
			}
			if rateReason != "" {
				reasons = append(reasons, rateReason)
			}
		}
	} else {
		checked := map[string]bool{}
		for _, item := range items {
			for _, r := range item.recipients {
				key := r + "|" + item.sendAt.Format(time.RFC3339Nano)
				if checked[key] {
					continue
				}
				checked[key] = true
				inWindow := 0
				for _, other := range items {
					if !slices.Contains(other.recipients, r) {
						continue
					}
					diff := other.sendAt.Sub(item.sendAt)
					if diff < 0 {
						diff = -diff
					}
					if diff < time.Hour {
						inWindow++
					}
				}
				rateReason, err := checkRecipientHourlyRateCap(ctx, tx, f.ID, "", r, inWindow, item.sendAt)
				if err != nil {
					return nil, nil, err
				}
				if rateReason != "" && !slices.Contains(reasons, rateReason) {
					reasons = append(reasons, rateReason)
				}
			}
		}
	}

	return reasons, detectedStops, nil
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

func checkRecipientStopBlock(ctx context.Context, tx *sql.Tx, recipient, callerPrincipal string, now time.Time) (string, *AutomaticTextBlock, error) {
	var clearedAt time.Time
	if err := queryRowContext(ctx, tx, `
		SELECT COALESCE(max(cleared_at), '1970-01-01 00:00:00+00'::timestamptz)
		FROM @automatic_text_blocks
		WHERE recipient = $1 AND (principal = '' OR ($2 <> '' AND principal = $2))
	`, recipient, callerPrincipal).Scan(&clearedAt); err != nil {
		return "", nil, err
	}
	// Consult stored stop_message_at first so a recorded stop is never
	// forgotten regardless of how many later ordinary messages arrive.
	var storedStopAt time.Time
	var storedStopText string
	err := queryRowContext(ctx, tx, `
		SELECT stop_message_at, stop_message_text
		FROM @automatic_text_blocks
		WHERE recipient = $1 AND principal = ''
	`, recipient).Scan(&storedStopAt, &storedStopText)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", nil, err
	}
	if err == nil && isSet(storedStopAt) && storedStopAt.After(clearedAt) {
		return fmt.Sprintf("recipient %s texted %q at %s; automatic texts to them are blocked for all bots until Zach clears it",
			recipient, storedStopText, storedStopAt.UTC().Format(time.RFC3339)), nil, nil
	}

	// Scan every incoming non-reaction message from this recipient after
	// clearedAt (1:1 thread OR group chat where they are sender), with no row
	// cap so an older stop is never pushed out by later ordinary messages.
	rows, err := queryContext(ctx, tx, `
		SELECT message_at, body_text
		FROM @android_messages
		WHERE ((chat_key = $1 AND is_group = 0) OR (is_group = 1 AND sender_address = $1))
		  AND is_from_me = 0 AND is_reaction = 0
		  AND COALESCE(body_text, '') <> '' AND message_at > $2
		ORDER BY message_at DESC
	`, recipient, clearedAt)
	if err != nil {
		return "", nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var at time.Time
		var body string
		if err := rows.Scan(&at, &body); err != nil {
			return "", nil, err
		}
		if isStopTextMessage(body) {
			rows.Close()
			block := AutomaticTextBlock{
				Recipient:       recipient,
				Principal:       "",
				StopMessageAt:   at.UTC(),
				StopMessageText: strings.TrimSpace(body),
				UpdatedAt:       now,
			}
			if err := recordStopBlockTx(ctx, tx, block); err != nil {
				return "", nil, err
			}
			return fmt.Sprintf("recipient %s texted %q at %s; automatic texts to them are blocked for all bots until Zach clears it",
				recipient, block.StopMessageText, block.StopMessageAt.Format(time.RFC3339)), &block, nil
		}
	}
	return "", nil, rows.Err()
}

func recordStopBlockTx(ctx context.Context, exec sqlExecer, block AutomaticTextBlock) error {
	_, err := execContext(ctx, exec, `
		INSERT INTO @automatic_text_blocks AS b (recipient, principal, stop_message_at, stop_message_text, updated_at)
		VALUES ($1, '', $2, $3, $4)
		ON CONFLICT (recipient, principal) DO UPDATE SET
			stop_message_at = GREATEST(b.stop_message_at, EXCLUDED.stop_message_at),
			stop_message_text = CASE WHEN EXCLUDED.stop_message_at >= b.stop_message_at THEN EXCLUDED.stop_message_text ELSE b.stop_message_text END,
			updated_at = EXCLUDED.updated_at
	`, block.Recipient, block.StopMessageAt, block.StopMessageText, block.UpdatedAt)
	return err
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
				recipient, newest.Time.UTC().Format(time.RFC3339Nano), seenAt.UTC().Format(time.RFC3339Nano)), nil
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
			recipient, newestUnread.Time.UTC().Format(time.RFC3339Nano)), nil
	}
	return "", nil
}

// checkGroupNewerReply checks the group conversation with the exact members
// for newer incoming replies (by chat_key or participants JSONB).
func checkGroupNewerReply(ctx context.Context, tx *sql.Tx, recipients []string, seenAt time.Time, hasSeenAt bool) (string, error) {
	groupKey := textMessageGroupKey(recipients)
	membersJSON, err := json.Marshal(recipients)
	if err != nil {
		return "", err
	}
	groupMatch := `
		is_group = 1 AND is_reaction = 0 AND is_hidden = 0
		AND (chat_key = $1 OR (
			participant_count = $2
			AND (SELECT array_agg(elem->>'address' ORDER BY elem->>'address')
			     FROM jsonb_array_elements(participants) AS elem) =
			    (SELECT array_agg(v ORDER BY v) FROM jsonb_array_elements_text($3::jsonb) AS v)
		))`
	if hasSeenAt {
		var newest sql.NullTime
		if err := queryRowContext(ctx, tx, `
			SELECT max(message_at) FROM @android_messages
			WHERE `+groupMatch+` AND is_from_me = 0 AND message_at > $4
		`, groupKey, len(recipients), string(membersJSON), seenAt).Scan(&newest); err != nil {
			return "", err
		}
		if newest.Valid && isSet(newest.Time) {
			return fmt.Sprintf("group %s has a newer reply at %s after last_seen_message_at %s; reread the thread and propose again",
				groupKey, newest.Time.UTC().Format(time.RFC3339Nano), seenAt.UTC().Format(time.RFC3339Nano)), nil
		}
		return "", nil
	}
	var lastOutgoing sql.NullTime
	if err := queryRowContext(ctx, tx, `
		SELECT max(message_at) FROM @android_messages
		WHERE `+groupMatch+` AND is_from_me = 1
	`, groupKey, len(recipients), string(membersJSON)).Scan(&lastOutgoing); err != nil {
		return "", err
	}
	cutoff := time.Unix(0, 0).UTC()
	if lastOutgoing.Valid && isSet(lastOutgoing.Time) {
		cutoff = lastOutgoing.Time.UTC()
	}
	var newestUnread sql.NullTime
	if err := queryRowContext(ctx, tx, `
		SELECT max(message_at) FROM @android_messages
		WHERE `+groupMatch+` AND is_from_me = 0 AND is_read = 0 AND message_at > $4
	`, groupKey, len(recipients), string(membersJSON), cutoff).Scan(&newestUnread); err != nil {
		return "", err
	}
	if newestUnread.Valid && isSet(newestUnread.Time) {
		return fmt.Sprintf("group %s has a newer unread reply at %s; reread the thread and propose again with last_seen_message_at",
			groupKey, newestUnread.Time.UTC().Format(time.RFC3339Nano)), nil
	}
	return "", nil
}

func checkRecipientHourlyRateCap(ctx context.Context, tx *sql.Tx, currentRequestID, excludeMutationID, recipient string, addCount int, targetTime time.Time) (string, error) {
	var recent int
	var err error
	if excludeMutationID != "" {
		// Claim-time re-check: count token-approved texts actually claimed or
		// approved in the last hour, excluding this mutation itself.
		err = queryRowContext(ctx, tx, `
			SELECT count(*)
			FROM @upstream_mutations AS mutation
			WHERE operation = $1
			  AND starts_with(approved_by, $2)
			  AND GREATEST(approved_at, claimed_at) >= $3
			  AND id <> $4
			  -- A text that may have been sent counts as one, closed or not.
			  AND (status IN ('executing', 'succeeded', 'observed') OR (`+unknownOutcomeSQL+`))
			  AND (payload_json->>'recipient' = $5
			       OR (jsonb_typeof(payload_json->'recipients') = 'array' AND payload_json->'recipients' ? $5))
		`, AndroidMessagesSendMessageOperation, ApprovalTokenActorPrefix, targetTime.Add(-time.Hour), excludeMutationID, recipient).Scan(&recent)
	} else {
		// Approval-time check: count token-approved texts whose send/claim time
		// is less than one hour from this text's own targetTime (not_before if
		// in the future, else now), excluding the current request.
		err = queryRowContext(ctx, tx, `
			SELECT count(*)
			FROM @upstream_mutations AS mutation
			WHERE operation = $1
			  AND starts_with(approved_by, $2)
			  AND GREATEST(approved_at, claimed_at, not_before) > $3
			  AND GREATEST(approved_at, claimed_at, not_before) < $4
			  AND request_id <> $5
			  AND (status NOT IN ('pending_review', 'rejected', 'withdrawn', 'cancelled', 'failed_terminal') OR (`+unknownOutcomeSQL+`))
			  AND (payload_json->>'recipient' = $6
			       OR (jsonb_typeof(payload_json->'recipients') = 'array' AND payload_json->'recipients' ? $6))
		`, AndroidMessagesSendMessageOperation, ApprovalTokenActorPrefix, targetTime.Add(-time.Hour), targetTime.Add(time.Hour), currentRequestID, recipient).Scan(&recent)
	}
	if err != nil {
		return "", err
	}
	if recent+addCount > automaticTextMaxPerHourPerRecipient {
		return fmt.Sprintf("automatic text rate limit for %s: %d other(s) sent or approved within an hour of its send time (limit %d/hour across all bots)",
			recipient, recent, automaticTextMaxPerHourPerRecipient), nil
	}
	return "", nil
}

type automaticTextBlockStore interface {
	ClearAutomaticTextBlock(ctx context.Context, recipient, principal, actor string, now time.Time) (AutomaticTextBlock, error)
	ListAutomaticTextBlocks(ctx context.Context) ([]AutomaticTextBlock, error)
}

// ClearAutomaticTextBlock records Zach's clearance of a recipient's "stop"
// block so automatic texts may resume unless the recipient texts stop again.
// An empty principal clears globally; a valid principal ("bot:<id>" or
// "workflow:<id>") clears only for that principal while keeping all other bots
// blocked.
func (s *PostgresStore) ClearAutomaticTextBlock(ctx context.Context, recipient, principal, actor string, now time.Time) (AutomaticTextBlock, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	norm, err := normalizeAndroidMessagesRecipient(recipient)
	if err != nil {
		return AutomaticTextBlock{}, invalidProposalInput(err)
	}
	principal = strings.TrimSpace(principal)
	if principal != "" && !auth.ValidPrincipal(principal) {
		return AutomaticTextBlock{}, invalidProposalInput(fmt.Errorf("principal %q must be spelled workflow:<id> or bot:<id>", principal))
	}
	if err := s.EnsureTables(ctx); err != nil {
		return AutomaticTextBlock{}, err
	}
	var block AutomaticTextBlock
	err = queryRowContext(ctx, s.db, `
		INSERT INTO @automatic_text_blocks (recipient, principal, cleared_at, cleared_by, updated_at)
		VALUES ($1, $2, $3, $4, $3)
		ON CONFLICT (recipient, principal) DO UPDATE SET
			cleared_at = EXCLUDED.cleared_at,
			cleared_by = EXCLUDED.cleared_by,
			updated_at = EXCLUDED.updated_at
		RETURNING recipient, principal, stop_message_at, stop_message_text, cleared_at, cleared_by, updated_at
	`, norm, principal, now.UTC(), actor).Scan(&block.Recipient, &block.Principal, &block.StopMessageAt, &block.StopMessageText, &block.ClearedAt, &block.ClearedBy, &block.UpdatedAt)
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
		SELECT recipient, principal, stop_message_at, stop_message_text, cleared_at, cleared_by, updated_at
		FROM @automatic_text_blocks
		ORDER BY updated_at DESC, recipient ASC, principal ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AutomaticTextBlock{}
	for rows.Next() {
		var b AutomaticTextBlock
		if err := rows.Scan(&b.Recipient, &b.Principal, &b.StopMessageAt, &b.StopMessageText, &b.ClearedAt, &b.ClearedBy, &b.UpdatedAt); err != nil {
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
			Principal string `json:"principal"`
		}
		if err := decodeStrictJSON(r, &body, false); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		block, err := store.ClearAutomaticTextBlock(r.Context(), body.Recipient, body.Principal, apiReviewerActorPrefix+requestActor(r.Context()), s.now().UTC())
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
