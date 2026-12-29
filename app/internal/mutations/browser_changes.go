package mutations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// A browser change record says what an agent already changed in one of Zach's
// accounts by driving a signed-in browser, and which of Zach's words it relied on.
// It lives in its own append-only table beside the mutation ledger, so no
// worker can claim it and it has no status or approver to be mistaken for a
// PDW approval: the permission is the agent's claim, kept with a reference a
// reader can check. Recording is a separate call after the change; nothing in
// the browser proxy waits for it or requires it.

// RecordBrowserChangeToolName is the tool agents record with.
const RecordBrowserChangeToolName = "record_browser_change"

const (
	browserChangeActionMax = 200
	browserChangeRefMax    = 200
	browserChangeNoteMax   = 300
	browserChangeRepeat    = 10 * time.Minute
	browserChangeClockSkew = 5 * time.Minute
)

// Permission kinds. The last two say, on purpose, that the change has no clear
// permission: an honest gap is a finding, a missing record is a blind spot.
const (
	browserPermissionNone    = "none"
	browserPermissionUnclear = "unclear"
)

var browserPermissionKinds = []string{"message", "email", "schedule", "workflow_run", "mutation_request", "grant", browserPermissionUnclear, browserPermissionNone}

const recordBrowserChangeDescription = "Record an account change you ALREADY made in Zach's signed-in browser (porygon_cua or any other browser), with the permission it relied on. One call per change, right after it. " +
	"It runs nothing, approves nothing and is not permission: get Zach's yes before the change. If a browser session changed no account, record that once with no_change: true. " +
	"If you have no clear permission, still record the change, with permission_kind none or unclear. " +
	"Never include page content, personal details, credentials, codes, card or account numbers, or links: name the site by hostname and the action in a few plain words."

// RecordBrowserChangeInput is the record_browser_change tool's input.
type RecordBrowserChangeInput struct {
	SessionID      string `json:"session_id" jsonschema:"your agent session id: $CLAUDE_CODE_SESSION_ID, $ANTIGRAVITY_CONVERSATION_ID or $CODEX_THREAD_ID; when recording for another session, that session's id"`
	Site           string `json:"site,omitempty" jsonschema:"hostname only, e.g. portal.example.com; no scheme, path or query"`
	Action         string `json:"action,omitempty" jsonschema:"what changed, one plain line of at most 200 characters, e.g. Changed the delivery address on one order"`
	PermissionKind string `json:"permission_kind,omitempty" jsonschema:"what the change relied on: message, email, schedule, workflow_run, mutation_request, grant, unclear or none"`
	PermissionRef  string `json:"permission_ref,omitempty" jsonschema:"ids that find that permission again, e.g. bot_message:123 or gmail:<message_id>; required unless permission_kind is none"`
	Note           string `json:"note,omitempty" jsonschema:"optional, at most 300 characters: why the permission is unclear or missing, or a deviation from it"`
	ChangedAt      string `json:"changed_at,omitempty" jsonschema:"when the change was made, RFC 3339 with a zone; omit for now"`
	NoChange       bool   `json:"no_change,omitempty" jsonschema:"true when the browser session changed no account; send only session_id (and optionally site) with it"`
}

// BrowserChangeRecord is what the tool answers.
type BrowserChangeRecord struct {
	ID        string `json:"id"`
	SessionID string `json:"session_id"`
	ChangedAt string `json:"changed_at"`
	// AlreadyRecorded is true when the same record was already stored.
	AlreadyRecorded bool `json:"already_recorded"`
}

// browserChange is a validated record.
type browserChange struct {
	RecordBrowserChangeInput
	at                  time.Time
	atStated            bool
	recordedBy          string
	recordedByTokenID   string
	recordedByPrincipal string
}

type browserChangeStore interface {
	RecordBrowserChange(ctx context.Context, change browserChange) (BrowserChangeRecord, error)
}

var (
	browserSessionIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{7,99}$`)
	browserSitePattern      = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z][a-z0-9-]{1,62}$`)
	browserRefPattern       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]*( [A-Za-z0-9][A-Za-z0-9_.:-]*)*$`)
	browserEmptyRefPattern  = regexp.MustCompile(`(?:^| )([^ ]*:[_.:-]*)(?: |$)`)
	browserLinkPattern      = regexp.MustCompile(`(?i)://|\bwww\.|[a-z0-9-]\.[a-z]{2,}/`)
	browserDigitsPattern    = regexp.MustCompile(`\d(?:[ .-]?\d){5,}`)
	browserDatePattern      = regexp.MustCompile(`\b\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}|\b)`)
)

// checkBrowserText refuses text that looks like page content, a link or a
// secret. It catches shapes, not meaning: a short code or a sentence copied
// from a page passes, so the rule not to write one stays with the agent.
func (s *Service) checkBrowserText(field, value string, limit int, prose bool) error {
	if !utf8.ValidString(value) || utf8.RuneCountInString(value) > limit {
		return fmt.Errorf("%s must be at most %d characters", field, limit)
	}
	for _, r := range value {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
			return fmt.Errorf("%s must be one line of plain text", field)
		}
	}
	if strings.ContainsAny(value, "<>{}`") {
		return fmt.Errorf("%s must be plain words, not markup or page content", field)
	}
	if browserLinkPattern.MatchString(value) {
		return fmt.Errorf("%s must not contain a link; the site field names the site", field)
	}
	if prose && browserDigitsPattern.MatchString(browserDatePattern.ReplaceAllString(value, "")) {
		return fmt.Errorf("%s must not contain a number of six or more digits (a code, card, account or phone number)", field)
	}
	// Fail closed: without the scan nothing is stored.
	if s.cfg.ContainsSecret == nil {
		return errors.New("the secret check is not configured, so nothing was recorded")
	}
	if s.cfg.ContainsSecret(value) {
		return fmt.Errorf("%s looks like it contains a credential or card number; describe the change without it", field)
	}
	return nil
}

func (s *Service) validateBrowserChange(in RecordBrowserChangeInput) (browserChange, error) {
	for _, field := range []*string{&in.SessionID, &in.Site, &in.Action, &in.PermissionKind, &in.PermissionRef, &in.Note, &in.ChangedAt} {
		*field = strings.TrimSpace(*field)
	}
	in.Site = strings.TrimSuffix(strings.ToLower(in.Site), ".")
	change := browserChange{RecordBrowserChangeInput: in, at: s.now().UTC()}
	if !browserSessionIDPattern.MatchString(in.SessionID) {
		return change, errors.New("session_id must be your agent session id: $CLAUDE_CODE_SESSION_ID, $ANTIGRAVITY_CONVERSATION_ID or $CODEX_THREAD_ID")
	}
	if in.Site != "" && (len(in.Site) > 253 || !browserSitePattern.MatchString(in.Site)) {
		return change, errors.New("site must be a hostname such as portal.example.com, with no scheme, path or query")
	}
	if in.ChangedAt != "" {
		at, err := time.Parse(time.RFC3339, in.ChangedAt)
		if err != nil {
			return change, errors.New("changed_at must be RFC 3339 with a zone, e.g. 2030-01-02T15:04:05Z")
		}
		if at.After(change.at.Add(browserChangeClockSkew)) {
			return change, errors.New("changed_at is in the future; record a change after making it")
		}
		change.at, change.atStated = at.UTC(), true
	}
	if in.NoChange {
		if in.Action != "" || in.PermissionKind != "" || in.PermissionRef != "" || in.Note != "" {
			return change, errors.New("no_change says the session changed nothing: send it without action, permission_kind, permission_ref or note")
		}
		return change, nil
	}
	if in.Site == "" || in.Action == "" {
		return change, errors.New("site and action are required (or no_change: true when the session changed no account)")
	}
	known := false
	for _, kind := range browserPermissionKinds {
		known = known || in.PermissionKind == kind
	}
	if !known {
		return change, fmt.Errorf("permission_kind must be one of %s", strings.Join(browserPermissionKinds, ", "))
	}
	if (in.PermissionKind == browserPermissionNone) != (in.PermissionRef == "") {
		return change, errors.New("permission_ref must name the permission relied on, e.g. bot_message:123; leave it out only with permission_kind none")
	}
	if in.PermissionRef != "" && !browserRefPattern.MatchString(in.PermissionRef) {
		return change, errors.New("permission_ref must be ids separated by single spaces, e.g. bot_message:123 gmail:18c2f0a1b2c3d4e5; no quotes, text or links")
	}
	if empty := browserEmptyRefPattern.FindStringSubmatch(in.PermissionRef); empty != nil {
		return change, fmt.Errorf("permission_ref %q has no id after the colon, so nothing was recorded: look the id up and send it whole, e.g. bot_message:123. If there is no permission to name, send permission_kind none without a permission_ref", empty[1])
	}
	if err := s.checkBrowserText("action", in.Action, browserChangeActionMax, true); err != nil {
		return change, err
	}
	if err := s.checkBrowserText("permission_ref", in.PermissionRef, browserChangeRefMax, false); err != nil {
		return change, err
	}
	return change, s.checkBrowserText("note", in.Note, browserChangeNoteMax, true)
}

// RecordBrowserChange validates and stores one record.
func (s *Service) RecordBrowserChange(ctx context.Context, in RecordBrowserChangeInput) (BrowserChangeRecord, error) {
	if s == nil || s.store == nil {
		return BrowserChangeRecord{}, errors.New("mutation store is not configured")
	}
	change, err := s.validateBrowserChange(in)
	if err != nil {
		return BrowserChangeRecord{}, invalidProposalInput(err)
	}
	store, ok := s.store.(browserChangeStore)
	if !ok {
		return BrowserChangeRecord{}, errors.New("recording a browser change needs the Postgres store")
	}
	// Who recorded it comes from the authenticated call, never from the input.
	change.recordedBy = requestActor(ctx)
	change.recordedByTokenID = requestTokenID(ctx)
	change.recordedByPrincipal = requestPrincipal(ctx)
	return store.RecordBrowserChange(ctx, change)
}

// RecordBrowserChange appends the record. A retry stores nothing new: the same
// record with the same stated time, or with no stated time within ten minutes,
// is the same change.
func (s *PostgresStore) RecordBrowserChange(ctx context.Context, change browserChange) (BrowserChangeRecord, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return BrowserChangeRecord{}, err
	}
	record := BrowserChangeRecord{SessionID: change.SessionID}
	id, err := randomID("bch")
	if err != nil {
		return record, err
	}
	var changedAt time.Time
	err = queryRowContext(ctx, s.db, `
		SELECT id, changed_at FROM @upstream_mutation_browser_changes
		WHERE session_id = $1 AND site = $2 AND action = $3 AND permission_kind = $4
		  AND permission_ref = $5 AND note = $6 AND no_change = $7
		  AND CASE WHEN $8 THEN changed_at = $9 ELSE recorded_at > now() - make_interval(secs => $10) END
		ORDER BY recorded_at DESC LIMIT 1
	`, change.SessionID, change.Site, change.Action, change.PermissionKind, change.PermissionRef, change.Note, change.NoChange,
		change.atStated, change.at, browserChangeRepeat.Seconds()).Scan(&record.ID, &changedAt)
	if err == nil {
		record.AlreadyRecorded = true
	} else if errors.Is(err, sql.ErrNoRows) {
		err = queryRowContext(ctx, s.db, `
			INSERT INTO @upstream_mutation_browser_changes (
				id, session_id, site, action, permission_kind, permission_ref, note, no_change,
				changed_at, recorded_by, recorded_by_token_id, recorded_by_principal
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
			RETURNING id, changed_at
		`, id, change.SessionID, change.Site, change.Action, change.PermissionKind, change.PermissionRef, change.Note, change.NoChange,
			change.at, change.recordedBy, change.recordedByTokenID, change.recordedByPrincipal).Scan(&record.ID, &changedAt)
	}
	if err != nil {
		return BrowserChangeRecord{}, err
	}
	record.ChangedAt = changedAt.UTC().Format(time.RFC3339)
	return record, nil
}

func recordBrowserChangeTool(service *Service) tool.Tool {
	return &tool.Typed[RecordBrowserChangeInput, BrowserChangeRecord]{
		NameStr:        RecordBrowserChangeToolName,
		TitleStr:       "Record Browser Change",
		DescriptionStr: recordBrowserChangeDescription,
		Handle: func(ctx context.Context, in RecordBrowserChangeInput) (BrowserChangeRecord, error) {
			record, err := service.RecordBrowserChange(ctx, in)
			return record, agentFacingError(err)
		},
	}
}

// browserChangeSchemaStatements is held equal to its Python twin
// (ensure_upstream_mutation_browser_change_table) by tests/test_browser_changes.py.
// The CHECK holds the shape for every writer, not only this one.
var browserChangeSchemaStatements = []string{
	`CREATE TABLE IF NOT EXISTS @upstream_mutation_browser_changes (
		id text PRIMARY KEY,
		session_id text NOT NULL,
		site text NOT NULL DEFAULT '',
		action text NOT NULL DEFAULT '',
		permission_kind text NOT NULL DEFAULT '',
		permission_ref text NOT NULL DEFAULT '',
		note text NOT NULL DEFAULT '',
		no_change boolean NOT NULL DEFAULT false,
		changed_at timestamptz NOT NULL,
		recorded_by text NOT NULL DEFAULT '',
		recorded_by_token_id text NOT NULL DEFAULT '',
		recorded_by_principal text NOT NULL DEFAULT '',
		recorded_at timestamptz NOT NULL DEFAULT now(),
		CONSTRAINT upstream_mutation_browser_changes_shape CHECK (
			length(session_id) BETWEEN 8 AND 100
			AND site ~ '^[a-z0-9.-]{0,253}$'
			AND length(action) <= 200 AND length(permission_ref) <= 200 AND length(note) <= 300
			AND (action || permission_ref || note) !~ '[<>[:cntrl:]]|://'
			AND CASE WHEN no_change
				THEN action = '' AND permission_kind = '' AND permission_ref = '' AND note = ''
				ELSE site <> '' AND action <> ''
					AND permission_kind IN ('message', 'email', 'schedule', 'workflow_run', 'mutation_request', 'grant', 'unclear', 'none')
					AND (permission_kind = 'none') = (permission_ref = '')
			END
		)
	)`,
	`CREATE INDEX IF NOT EXISTS upstream_mutation_browser_changes_session_idx ON @upstream_mutation_browser_changes (session_id, recorded_at DESC)`,
	`CREATE INDEX IF NOT EXISTS upstream_mutation_browser_changes_recorded_idx ON @upstream_mutation_browser_changes (recorded_at DESC)`,
}
