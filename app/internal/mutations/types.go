package mutations

import (
	"context"
	"errors"
	"time"
)

const (
	ReviewPath = "/mutation-review"

	GmailArchiveOperation               = "gmail.archive_threads"
	GmailUnarchiveOperation             = "gmail.unarchive_threads"
	GmailModifyThreadLabelsOperation    = "gmail.modify_thread_labels"
	GmailSendEmailOperation             = "gmail.send_email"
	GooglePeopleContactsOperation       = "google_people.contacts"
	ContactsBatchMutationOperation      = "contacts.batch_mutation"
	CalendarProvider                    = "google_calendar"
	CalendarCreateEventOperation        = "calendar.create_event"
	CalendarUpdateEventOperation        = "calendar.update_event"
	CalendarDeleteEventOperation        = "calendar.delete_event"
	AppleNotesProvider                  = "apple_notes"
	AppleNotesCreateNoteOperation       = "apple_notes.create_note"
	AppleNotesUpdateNoteOperation       = "apple_notes.update_note"
	AppleContactsProvider               = "apple_contacts"
	AppleContactsCreateContactOperation = "apple_contacts.create_contact"
	AppleContactsUpdateContactOperation = "apple_contacts.update_contact"
	AppleContactsMergeContactsOperation = "apple_contacts.merge_contacts"
	AppleMessagesProvider               = "apple_messages"
	AppleMessagesSendMessageOperation   = "apple_messages.send_message"
	AppleMessagesMarkReadOperation      = "apple_messages.mark_read"
	AndroidMessagesProvider             = "android_messages"
	AndroidMessagesSendMessageOperation = "android_messages.send_message"
	SlackProvider                       = "slack"
	SlackMarkConversationReadOperation  = "slack.mark_conversation_read"
	SlackSendMessageOperation           = "slack.send_message"
	ScreenTimelapseProvider             = "screen_timelapse"
	ScreenTimelapsePurgeMomentOperation = "screen_timelapse.purge_moment"
	ResideoProvider                     = "resideo"
	ResideoSetThermostatOperation       = "resideo.set_thermostat"
	// ResideoAccount labels the one Resideo sign-in (config.RESIDEO_ACCOUNT).
	ResideoAccount                = "home"
	PrinterProvider               = "printer"
	PrinterPrintDocumentOperation = "printer.print_document"
	// PrinterAccount is the only printer: the home Brother MFC-L2710DW.
	PrinterAccount = "home-brother"

	defaultRequestedBy = "mcp"
	// reviewerActorID is the actor recorded when a reviewer surface passes
	// none; the JSON API always names its client (app:<name>).
	reviewerActorID = "web-ui"
)

var ErrNotFound = errors.New("mutation request not found")

type Config struct {
	BaseURL               string
	GmailAccounts         []string
	ContactGoogleAccounts []string
	CalendarAccounts      []string
	GoogleDriveAccounts   []string
	AppleNotesAccounts    []string
	AppleContactsAccounts []string
	AppleMessagesAccounts []string
	// AndroidMessagesAccounts are the accounts android_messages.send_message
	// accepts (base_android_messages.messages.account).
	AndroidMessagesAccounts []string
	SlackAccounts           []string
	Now                     func() time.Time
	// ContainsSecret says whether text holds a credential or card number. The
	// browser change record (browser_changes.go) stores nothing without it.
	ContainsSecret func(string) bool
	// RequestCreated is called after a request lands in pending_review — the
	// hook the push notifier hangs off. It must not block: the proposal has
	// already been stored, and a slow provider must not slow the proposer.
	RequestCreated func(context.Context, Request)
	// RequestWithdrawn is called after an agent withdraws a pending request,
	// directly or by proposing its replacement, so the alert that asked for a
	// review of it can be replaced on the phone. Same contract as
	// RequestCreated: already stored, must not block.
	RequestWithdrawn func(context.Context, Request)
}

type Store interface {
	CreateRequest(ctx context.Context, input CreateRequestInput) (Request, error)
	ListRequests(ctx context.Context, filter RequestFilter) ([]Request, error)
	// GetRequest reads one request and the page of its mutations named by
	// page; AllMutations reads every one. Review surfaces always ask for a
	// page: an inbox cleanup is a request of a thousand mutations, and each
	// read enriches its threads from the warehouse.
	GetRequest(ctx context.Context, id string, page MutationPage) (Request, error)
	// EditMutation stores a reviewer's edit of any kind that has an editor
	// (edit_specs.go). It refuses a request that is not at the revision the
	// reviewer saw.
	EditMutation(ctx context.Context, requestID string, mutationID string, input EditMutationInput, actor string) (Mutation, error)
	// RemoveMutation leaves one mutation out of a pending request that has
	// others: it does not run when the request is approved. revision is the
	// request's as the reviewer saw it, checked under the lock an approval
	// takes; 0 is a reviewer whose build does not say.
	RemoveMutation(ctx context.Context, requestID string, mutationID string, revision int64, actor string) (Mutation, error)
	// RestoreMutation puts a mutation RemoveMutation dropped back into its
	// still-pending request, so dropping one thread from a batch is undoable.
	RestoreMutation(ctx context.Context, requestID string, mutationID string, revision int64, actor string) (Mutation, error)
	// ApproveRequest, RejectRequest and SupersedeRequest return the request
	// header — status, counts, who and when — without its mutations; a caller
	// that shows mutations reads the page it shows with GetRequest.
	ApproveRequest(ctx context.Context, id string, actor string) (Request, error)
	RejectRequest(ctx context.Context, id string, actor string, reason string) (Request, error)
	SupersedeRequest(ctx context.Context, id string, supersededBy string, actor string) (Request, error)
	WithdrawRequest(ctx context.Context, id string, input WithdrawInput) (Request, error)
}

// MutationPage selects a window of a request's mutations in request order.
// Limit 0 means every mutation from Offset on.
type MutationPage struct {
	Offset int
	Limit  int
}

// AllMutations is the page that is the whole request: what an agent's
// proposal response and the push alert need, never a review screen.
var AllMutations = MutationPage{}

type RequestFilter struct {
	Statuses []string
	Limit    int
}

type CreateRequestInput struct {
	Title       string
	Reason      string
	Context     map[string]any
	Mutations   []MutationInput
	RequestedBy string
	// RequestedByTokenID is the authenticated token behind the proposal: the
	// issued token's id, or the OAuth connector grant's id; empty for the
	// master secret. RequestedBy is only the name the caller chose to send;
	// a mutation policy grant binds to this id, never to that name.
	RequestedByTokenID string
	// RequestedByPrincipal is the workflow principal the proposing token
	// carried (asserted by its delegated issuer); a grant naming it applies.
	RequestedByPrincipal string
	// Replaces names the earlier request this proposal stands in for. The
	// store closes that request out in the same transaction — withdrawing it
	// if it is still pending, linking it if it is dead — or refuses the whole
	// proposal when it has already been approved or has run.
	Replaces *RequestReplacement
}

// RequestReplacement is the agent's statement about the request a proposal
// replaces: which one, why, and (when a reviewer has edited it) the revision
// the agent read.
type RequestReplacement struct {
	RequestID        string
	ExpectedRevision int64
	Reason           string
}

// WithdrawInput is an agent taking a pending request back. Reason is
// required; ReplacedBy optionally links the request that stands in for it;
// ExpectedRevision (0 = not stated) is required once a reviewer has changed
// the request, and must match.
type WithdrawInput struct {
	Reason            string
	ReplacedBy        string
	ExpectedRevision  int64
	Actor             string
	ProposerPrincipal string
}

type UpdateGmailEmailMutationInput struct {
	DeliveryMode      string
	Message           map[string]any
	SelectedVariantID string
	// EditorFormat is "html" when the client edited the rich HTML directly
	// (web contenteditable or mobile WebView editor), or "" for older
	// plain-text clients whose plain-div edits are patched onto stored HTML.
	EditorFormat string
	// BodyEdited, when explicitly false, tells the server the reviewer only
	// changed metadata (To/Cc/Bcc/Subject/delivery_mode/attachments) and the
	// stored body_html/body_text must stay untouched.
	BodyEdited *bool
}

// UpdateSlackMessageMutationInput is what a reviewer may change on a Slack
// send before approving it: the words. The recipient and the thread are not
// editable, because they were validated at proposal time against the
// warehouse; a wrong recipient is a request to deny, not to redirect.
type UpdateSlackMessageMutationInput struct {
	Text string
}

// UpdateTextMessageMutationInput is what a reviewer may change on a text
// (android_messages.send_message) before approving it: the words. The
// recipient is fixed at proposal time, like a Slack send's.
type UpdateTextMessageMutationInput struct {
	Text string
}

type MutationInput struct {
	// Schedule is the entry's not_before, not_after and precondition, lifted
	// off before the type parses the rest (schedule.go).
	Schedule           MutationSchedule
	Type               string
	Account            string
	Title              string
	Reason             string
	ThreadIDs          []string
	AddLabels          []string
	CreateAndAddLabels []string
	RemoveLabels       []string
	DeliveryMode       string
	Message            map[string]any
	EmailVariants      []GmailEmailVariantInput
	Operations         []map[string]any
	CalendarID         string
	EventID            string
	ExpectedEtag       string
	SendUpdates        string
	Event              map[string]any
	Patch              map[string]any
	Folder             string
	NoteID             string
	Name               string
	Body               string
	AppendBody         string
	CardID             string
	KeepCardID         string
	MergeCardIDs       []string
	Contact            map[string]any
	Remove             map[string]any
	ConversationID     string
	MessageTS          string
	UserID             string
	Text               string
	ThreadTS           string
	ReplyBroadcast     bool
	Recipient          string
	// Recipients is a group text's members (android_messages.send_message):
	// two or more numbers, all in one conversation. RecipientsRaw is the
	// value as proposed, so a comma-joined string is refused, not dropped.
	Recipients    []string
	RecipientsRaw any
	// AttachmentsRaw is the attachments array as proposed on
	// android_messages.send_message, validated strictly in android_messages.go.
	AttachmentsRaw any
	// LastSeenMessageAt is an optional RFC3339 timestamp naming the latest
	// incoming text the bot read before drafting an automatic text reply.
	LastSeenMessageAt string
	Service           string
	Chat              string
	// Raw is the entry as proposed. Types that refuse unknown keys (the Gmail
	// filter and label types) validate against it.
	Raw      map[string]any
	FilterID string
	Label    string
	NewName  string
}

type GmailEmailVariantInput struct {
	Title            string         `json:"title" jsonschema:"short two-word title shown on the review tab, like Direct Reply or Softer Ask"`
	Message          map[string]any `json:"message,omitempty" jsonschema:"optional full email message object for this variant"`
	To               []string       `json:"to,omitempty" jsonschema:"primary recipients for this variant; inherits top-level recipients when omitted"`
	CC               []string       `json:"cc,omitempty" jsonschema:"carbon-copy recipients for this variant; inherits top-level cc when omitted"`
	BCC              []string       `json:"bcc,omitempty" jsonschema:"blind-copy recipients for this variant; inherits top-level bcc when omitted"`
	Subject          string         `json:"subject,omitempty" jsonschema:"subject for this variant; inherits top-level subject when omitted"`
	BodyText         string         `json:"body_text,omitempty" jsonschema:"plain-text body for this variant"`
	BodyHTML         string         `json:"body_html,omitempty" jsonschema:"HTML body for this variant"`
	ReplyToThreadID  string         `json:"reply_to_thread_id,omitempty" jsonschema:"Gmail thread ID whose latest message this variant replies to; inherits the top-level reply when omitted"`
	ReplyToMessageID string         `json:"reply_to_message_id,omitempty" jsonschema:"Gmail message_id of the message this variant replies to; inherits the top-level reply when omitted"`
}

type Request struct {
	ID             string
	Status         string
	Title          string
	Reason         string
	Context        map[string]any
	Result         map[string]any
	Error          string
	IdempotencyKey string
	SupersededBy   string
	// ReplacesRequestID is the earlier request this one was proposed to
	// replace (the reverse of SupersededBy on that request).
	ReplacesRequestID string
	Revision          int64
	RequestedBy       string
	// RequestedByTokenID is the authenticated token that proposed the
	// request (see CreateRequestInput).
	RequestedByTokenID string
	// RequestedByPrincipal is the workflow principal it carried, if any.
	RequestedByPrincipal string
	ApprovedBy           string
	// WithdrawnBy is the agent identity that withdrew the request; the
	// reason is in Error, exactly where a reviewer's denial reason lives.
	WithdrawnBy   string
	CreatedAt     time.Time
	UpdatedAt     time.Time
	ApprovedAt    time.Time
	ExecutedAt    time.Time
	ObservedAt    time.Time
	WithdrawnAt   time.Time
	MutationCount int
	// PendingMutationCount is how many mutations an approval would run now:
	// the review's approve button, which a page of mutations cannot count.
	PendingMutationCount int
	// StaleClaimCount is how many mutations a reviewer may close now because
	// their worker never said what happened (close_unknown.go), and
	// UnknownOutcomeCount how many are recorded as may have happened.
	StaleClaimCount     int
	UnknownOutcomeCount int
	// Mutations is the page GetRequest was asked for, in request order.
	Mutations []Mutation
	// NotBefore is the earliest any mutation may run, NotAfter the latest
	// deadline (zero: none). The review shows "runs at".
	NotBefore time.Time
	NotAfter  time.Time
	// Policy is the mutation policy's decision on the request
	// (context.policy), nil when no policy could touch it.
	Policy map[string]any
	// reviewerEdited is set on the answer to a proposal that was already
	// stored and that a reviewer has edited since, so its proposer does not
	// take what it sent for what is there.
	reviewerEdited bool
	// autoApprovedBy is the approval token that approved this request as
	// CreateRequest stored it (autoApproveWithToken), so the service sends
	// its quiet alert once; nil on every other read.
	autoApprovedBy *ApprovalToken
	// autoApproveRefusals is why each of the proposer's active auto_approve
	// tokens left this request in review, set beside autoApprovedBy.
	autoApproveRefusals []AutoApproveRefusal
}

// AutoApproveRefusal is why one of the proposer's own auto_approve tokens
// did not approve what it just proposed.
type AutoApproveRefusal struct {
	ApprovalTokenID string   `json:"approval_token_id"`
	Reasons         []string `json:"reasons"`
}

type Mutation struct {
	ID             string
	RequestID      string
	RequestIndex   int64
	Provider       string
	Operation      string
	Account        string
	Status         string
	Title          string
	Reason         string
	Payload        map[string]any
	Preview        map[string]any
	Result         map[string]any
	Error          string
	IdempotencyKey string
	Revision       int64
	AttemptCount   int64
	RequestedBy    string
	ApprovedBy     string
	ClaimedBy      string
	ClaimedAt      time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
	ApprovedAt     time.Time
	ExecutedAt     time.Time
	ObservedAt     time.Time
	// NotBefore and NotAfter bound when the worker may run it (zero: none);
	// Precondition is checked right before it runs.
	NotBefore    time.Time
	NotAfter     time.Time
	Precondition map[string]any
}
