package mutations

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

var (
	slackConversationIDPattern = regexp.MustCompile(`^[CDG][A-Z0-9]+$`)
	slackMessageTSPattern      = regexp.MustCompile(`^[0-9]+\.[0-9]+$`)
	slackUserIDPattern         = regexp.MustCompile(`^[UW][A-Z0-9]+$`)
)

type Service struct {
	store          Store
	cfg            Config
	printDocSigner PrintDocumentSigner
	inlineSigner   InlineReviewSigner
	// approvalInlineSigner signs the approval token inline frame and checks
	// the master secret typed into it (approval_token_inline.go).
	approvalInlineSigner ApprovalTokenInlineSigner
	// approvalTokenHooks are the push alerts for approval tokens
	// (approval_token_api.go); nil hooks send nothing.
	approvalTokenHooks ApprovalTokenHooks
}

// SetPrintDocumentSigner attaches the HMAC signer used to mint short-lived
// inline PDF links for printer.print_document mutations.
func (s *Service) SetPrintDocumentSigner(signer PrintDocumentSigner) {
	if s == nil {
		return
	}
	s.printDocSigner = signer
}

// SetInlineReviewSigner attaches the HMAC signer used to mint and verify
// presigned MCP App inline review URLs.
func (s *Service) SetInlineReviewSigner(signer InlineReviewSigner) {
	if s == nil {
		return
	}
	s.inlineSigner = signer
}

func (s *Service) now() time.Time {
	if s != nil && s.cfg.Now != nil {
		return s.cfg.Now()
	}
	return time.Now()
}

// printDocumentInlineURL returns the URL that serves a print proposal's PDF
// inline. When a signer is configured it carries a short-lived HMAC signature,
// the only credential the PDF route accepts, so the link opens in a new tab or
// external browser without any login.
func (s *Service) printDocumentInlineURL(requestID, mutationID string) string {
	path := InlineReviewPath + "/requests/" + url.PathEscape(requestID) + "/mutations/" + url.PathEscape(mutationID) + "/pdf"
	if origin := s.origin(); origin != "" {
		path = origin + path
	}
	if s.printDocSigner == nil {
		return path
	}
	exp := s.now().Add(printDocumentLinkTTL)
	sig := s.printDocSigner.SignObjectDownload(printDocumentSignPrefix+requestID, mutationID, exp)
	return path + "?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + url.QueryEscape(sig)
}

func (s *Service) getPrintDocument(ctx context.Context, requestID, mutationID string) (PrintDocumentFile, error) {
	if s == nil || s.store == nil {
		return PrintDocumentFile{}, errors.New("mutation store is not configured")
	}
	store, ok := s.store.(printDocumentStore)
	if !ok {
		return PrintDocumentFile{}, errors.New("serving a print document needs the Postgres store")
	}
	return store.GetPrintDocument(ctx, requestID, mutationID)
}

// textMessageAttachmentInlineURL returns the short-lived presigned URL that
// serves one attachment of an android_messages.send_message proposal for
// review.
func (s *Service) textMessageAttachmentInlineURL(requestID, mutationID string, index int) string {
	path := InlineReviewPath + "/requests/" + url.PathEscape(requestID) + "/mutations/" + url.PathEscape(mutationID) + "/attachments/" + strconv.Itoa(index)
	if origin := s.origin(); origin != "" {
		path = origin + path
	}
	if s.printDocSigner == nil {
		return path
	}
	exp := s.now().Add(printDocumentLinkTTL)
	sig := s.printDocSigner.SignObjectDownload(textMessageAttachmentSignPrefix+requestID+":"+mutationID, strconv.Itoa(index), exp)
	return path + "?exp=" + strconv.FormatInt(exp.Unix(), 10) + "&sig=" + url.QueryEscape(sig)
}

func (s *Service) getTextMessageAttachment(ctx context.Context, requestID, mutationID string, index int) (TextMessageAttachmentFile, error) {
	if s == nil || s.store == nil {
		return TextMessageAttachmentFile{}, errors.New("mutation store is not configured")
	}
	store, ok := s.store.(textMessageAttachmentStore)
	if !ok {
		return TextMessageAttachmentFile{}, errors.New("serving a text message attachment needs the Postgres store")
	}
	return store.GetTextMessageAttachment(ctx, requestID, mutationID, index)
}

func (s *Service) listPrintDocumentRefs(ctx context.Context, request Request) []PrintDocumentRef {
	if s == nil || s.store == nil {
		return nil
	}
	// Single-mutation requests already carry their only mutation on the page
	// read, so avoid an extra round trip in the common case.
	if request.MutationCount <= 1 && len(request.Mutations) <= 1 {
		if len(request.Mutations) == 1 && request.Mutations[0].Operation == PrinterPrintDocumentOperation {
			filename, _ := request.Mutations[0].Payload["filename"].(string)
			return []PrintDocumentRef{{
				MutationID: request.Mutations[0].ID,
				Filename:   sanitizePDFFilename(filename),
			}}
		}
		return nil
	}
	store, ok := s.store.(printDocumentStore)
	if !ok {
		return nil
	}
	// A failed lookup only costs the frame its PDF links; the decision
	// buttons still render.
	refs, err := store.ListPrintDocumentRefs(ctx, request.ID)
	if err != nil {
		return nil
	}
	return refs
}

type ProposalResponse struct {
	RequestID   string   `json:"request_id"`
	MutationIDs []string `json:"mutation_ids"`
	ApprovalURL string   `json:"approval_url"`
	Status      string   `json:"status"`
	// Revision is the version to pass back as expected_revision if this
	// request is later withdrawn or replaced after a reviewer has edited it.
	Revision int64 `json:"revision"`
	// ReplacedRequestID and ReplacedRequestStatus report what happened to the
	// request named in replaces_request_id: withdrawn (it was still pending)
	// or its unchanged terminal status with the link added.
	ReplacedRequestID     string `json:"replaced_request_id,omitempty"`
	ReplacedRequestStatus string `json:"replaced_request_status,omitempty"`
	// AutoApproveRefusals is why the proposer's own auto_approve tokens did
	// not approve this request, which waits in review.
	AutoApproveRefusals []AutoApproveRefusal `json:"auto_approve_refusals,omitempty"`
}

type ProposeMutationInput struct {
	Title     string           `json:"title" jsonschema:"short human-readable title for the reviewed request"`
	Reason    string           `json:"reason" jsonschema:"why these mutations should be reviewed and approved"`
	Mutations []map[string]any `json:"mutations" jsonschema:"one or more mutation objects; call propose_mutation_help to see the supported types and their payload schemas"`
	Context   map[string]any   `json:"context,omitempty" jsonschema:"optional source context for human review"`
	// The replacement fields are how a corrected proposal retires the one it
	// corrects in the same call, so a reviewer can never approve both.
	ReplacesRequestID string `json:"replaces_request_id,omitempty" jsonschema:"id of an earlier request this proposal replaces: if it is still pending review it is withdrawn in the same transaction; if it failed or was denied it is linked as superseded; if it was approved or has run the proposal is refused so the change is not made twice"`
	ReplacesReason    string `json:"replaces_reason,omitempty" jsonschema:"required with replaces_request_id: why the earlier request is being replaced, recorded on it as the withdrawal reason"`
	ReplacesRevision  int64  `json:"replaces_revision,omitempty" jsonschema:"the earlier request's revision as last read (ops.upstream_mutation_requests.revision or the revision returned when it was proposed); required once a reviewer has edited that request, so a version the reviewer is still changing is never replaced blind"`
}

// WithdrawMutationInput is the withdraw_mutation tool's input: an agent taking
// back a request it (or another agent) proposed, before a human decides on it.
type WithdrawMutationInput struct {
	RequestID           string `json:"request_id" jsonschema:"the request to withdraw; it must still be pending review"`
	Reason              string `json:"reason" jsonschema:"required: why the request no longer stands (already done by hand, wrong recipient, overtaken by events, replaced by another request); shown to the reviewer and kept in the audit log"`
	ReplacedByRequestID string `json:"replaced_by_request_id,omitempty" jsonschema:"optional id of the request that stands in for this one; prefer proposing the replacement with replaces_request_id, which withdraws the old request atomically"`
	ExpectedRevision    int64  `json:"expected_revision,omitempty" jsonschema:"the request's revision as last read; required once a reviewer has edited the request, and must match its current revision"`
}

// WithdrawResponse reports the withdrawn request's final state.
type WithdrawResponse struct {
	RequestID           string `json:"request_id"`
	Status              string `json:"status"`
	ReplacedByRequestID string `json:"replaced_by_request_id,omitempty"`
	Revision            int64  `json:"revision"`
	ReviewURL           string `json:"review_url"`
}

// proposalInputError separates a caller's rejected proposal from a storage or
// infrastructure failure. The tool adapter maps this type to HTTP 400; without
// the distinction every validation message becomes an origin 502 that an edge
// proxy may replace with a generic gateway-error body.
type proposalInputError struct{ err error }

func (e *proposalInputError) Error() string { return e.err.Error() }
func (e *proposalInputError) Unwrap() error { return e.err }

func invalidProposalInput(err error) error {
	if err == nil {
		return nil
	}
	var inputErr *proposalInputError
	if errors.As(err, &inputErr) {
		return err
	}
	return &proposalInputError{err: err}
}

func NewService(store Store, cfg Config) *Service {
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	cfg.GmailAccounts = normalizeAccountList(cfg.GmailAccounts)
	cfg.ContactGoogleAccounts = normalizeAccountList(cfg.ContactGoogleAccounts)
	cfg.CalendarAccounts = normalizeAccountList(cfg.CalendarAccounts)
	cfg.GoogleDriveAccounts = normalizeAccountList(cfg.GoogleDriveAccounts)
	cfg.AppleNotesAccounts = normalizeAccountList(cfg.AppleNotesAccounts)
	cfg.AppleContactsAccounts = normalizeAccountList(cfg.AppleContactsAccounts)
	cfg.AppleMessagesAccounts = normalizeAccountList(cfg.AppleMessagesAccounts)
	cfg.AndroidMessagesAccounts = normalizeAccountList(cfg.AndroidMessagesAccounts)
	cfg.SlackAccounts = normalizeAccountList(cfg.SlackAccounts)
	return &Service{store: store, cfg: cfg}
}

func (s *Service) ProposeMutation(ctx context.Context, input ProposeMutationInput) (ProposalResponse, error) {
	mutations := make([]MutationInput, 0, len(input.Mutations))
	for index, raw := range input.Mutations {
		// A type no agent may propose is refused before anything else.
		operation := strings.TrimSpace(stringFromAny(raw["type"]))
		if operation == "" {
			operation = strings.TrimSpace(stringFromAny(raw["operation"]))
		}
		if operation == OnePasswordGetCredentialOperation {
			return ProposalResponse{}, invalidProposalInput(fmt.Errorf("mutation %d: use onepassword_request_credential to request a 1Password credential so PDW verifies the item metadata before review", index))
		}
		if !TypeRuleFor(operation).AgentProposable {
			category, _ := ForbiddenCategory(operation)
			return ProposalResponse{}, invalidProposalInput(fmt.Errorf("mutation %d: %s is forbidden: agents may never propose %s; ask Zach to do it himself", index, operation, category))
		}
		mutation, err := mutationInputFromMap(raw, index)
		if err != nil {
			return ProposalResponse{}, invalidProposalInput(err)
		}
		mutations = append(mutations, mutation)
	}
	create := CreateRequestInput{
		Title:       strings.TrimSpace(input.Title),
		Reason:      strings.TrimSpace(input.Reason),
		Context:     cloneMap(input.Context),
		Mutations:   mutations,
		RequestedBy: requestActor(ctx),
		// The id, not the name: a policy grant binds to who authenticated.
		RequestedByTokenID: requestTokenID(ctx),
		// The principal only a delegated issuer's child carries.
		RequestedByPrincipal: requestPrincipal(ctx),
	}
	if replaces := strings.TrimSpace(input.ReplacesRequestID); replaces != "" {
		create.Replaces = &RequestReplacement{
			RequestID:        replaces,
			ExpectedRevision: input.ReplacesRevision,
			Reason:           strings.TrimSpace(input.ReplacesReason),
		}
	} else if strings.TrimSpace(input.ReplacesReason) != "" || input.ReplacesRevision != 0 {
		return ProposalResponse{}, invalidProposalInput(errors.New("replaces_reason and replaces_revision only mean something with replaces_request_id"))
	}
	return s.createRequest(ctx, create)
}

// requestActor is the identity recorded as the proposer or withdrawer: the
// client name the bearer or OAuth session carries (the `pdw login` client,
// the connector's client_name), or the historical "mcp" when none is known.
func requestActor(ctx context.Context) string {
	if name := strings.TrimSpace(auth.ClientNameFromContext(ctx)); name != "" {
		return name
	}
	return defaultRequestedBy
}

// requestTokenID is the authenticated token behind the call: an issued
// token's id, or an OAuth connector grant's id. Empty for the master secret
// and for a caller with no principal.
func requestTokenID(ctx context.Context) string {
	if principal, ok := auth.PrincipalFromContext(ctx); ok {
		return principal.TokenID
	}
	return ""
}

// requestPrincipal is the workflow principal the authenticated token
// carries: set by the token store only for a delegated issuer's child, and
// only while the issuer may still assert it.
func requestPrincipal(ctx context.Context) string {
	if principal, ok := auth.PrincipalFromContext(ctx); ok && principal.TokenID != "" {
		return principal.ParentPrincipal
	}
	return ""
}

func (s *Service) createRequest(ctx context.Context, input CreateRequestInput) (ProposalResponse, error) {
	return s.createRequestNotifying(ctx, input, true)
}

// createRequestNotifying is createRequest; notify false skips the review
// alert, for a request the caller approves at once (an undo).
func (s *Service) createRequestNotifying(ctx context.Context, input CreateRequestInput, notify bool) (ProposalResponse, error) {
	if s == nil || s.store == nil {
		return ProposalResponse{}, errors.New("mutation store is not configured")
	}
	input.Title = strings.TrimSpace(input.Title)
	input.Reason = strings.TrimSpace(input.Reason)
	if input.RequestedBy == "" {
		input.RequestedBy = defaultRequestedBy
	}
	if err := s.validateCreateInput(input); err != nil {
		return ProposalResponse{}, invalidProposalInput(err)
	}
	request, err := s.store.CreateRequest(ctx, input)
	if err != nil {
		return ProposalResponse{}, err
	}
	if notify && s.cfg.RequestCreated != nil {
		s.cfg.RequestCreated(ctx, request)
	}
	// Approved as it was proposed by the proposer's own approval token: the
	// quiet alert of what was decided for Zach, as a token's approve sends.
	if token := request.autoApprovedBy; token != nil {
		if hook := s.approvalTokenHooks.Approved; hook != nil {
			hook(context.WithoutCancel(ctx), *token, request)
		}
	}
	response := s.responseForRequest(request)
	if input.Replaces != nil && request.ReplacesRequestID != "" {
		// The old request's fate is part of the answer: withdrawn, or linked
		// under its unchanged terminal status. One read, only on this path.
		if replaced, err := s.store.GetRequest(ctx, request.ReplacesRequestID, AllMutations); err == nil {
			response.ReplacedRequestID = replaced.ID
			response.ReplacedRequestStatus = replaced.Status
			if replaced.Status == StatusWithdrawn && s.cfg.RequestWithdrawn != nil {
				s.cfg.RequestWithdrawn(ctx, replaced)
			}
		}
	}
	return response, nil
}

// WithdrawMutation takes a pending request back. It is the one thing an agent
// may do to a request after proposing it; it never touches an approved,
// executing, finished, or denied request, and it can never make anything run.
func (s *Service) WithdrawMutation(ctx context.Context, input WithdrawMutationInput) (WithdrawResponse, error) {
	if s == nil || s.store == nil {
		return WithdrawResponse{}, errors.New("mutation store is not configured")
	}
	id := strings.TrimSpace(input.RequestID)
	withdraw := WithdrawInput{
		Reason:            strings.TrimSpace(input.Reason),
		ReplacedBy:        strings.TrimSpace(input.ReplacedByRequestID),
		ExpectedRevision:  input.ExpectedRevision,
		Actor:             requestActor(ctx),
		ProposerPrincipal: requestPrincipal(ctx),
	}
	if err := validateWithdrawInput(id, withdraw); err != nil {
		return WithdrawResponse{}, invalidProposalInput(err)
	}
	request, err := s.store.WithdrawRequest(ctx, id, withdraw)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return WithdrawResponse{}, invalidProposalInput(fmt.Errorf("no mutation request %s", id))
		}
		return WithdrawResponse{}, err
	}
	if s.cfg.RequestWithdrawn != nil {
		s.cfg.RequestWithdrawn(ctx, request)
	}
	return WithdrawResponse{
		RequestID:           request.ID,
		Status:              request.Status,
		ReplacedByRequestID: request.SupersededBy,
		Revision:            request.Revision,
		ReviewURL:           s.requestURL(request.ID),
	}, nil
}

func (s *Service) validateCreateInput(input CreateRequestInput) error {
	// Every missing top-level field in ONE error: a real session paid a
	// round trip for "title must not be blank", fixed it, and paid another
	// for "reason must not be blank".
	var missing []string
	if input.Title == "" {
		missing = append(missing, "title must not be blank")
	}
	if input.Reason == "" {
		missing = append(missing, "reason must not be blank")
	}
	if len(input.Mutations) == 0 {
		missing = append(missing, "mutations must include at least one mutation")
	}
	if len(missing) > 0 {
		return errors.New(strings.Join(missing, "; ") + " (required top-level fields: title, reason, mutations)")
	}
	now := time.Now().UTC()
	for index, mutation := range input.Mutations {
		if err := validateSchedule(mutation.Type, mutation.Schedule, now); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	}
	if input.Replaces != nil {
		if strings.TrimSpace(input.Replaces.RequestID) == "" {
			return errors.New("replaces_request_id must not be blank")
		}
		if strings.TrimSpace(input.Replaces.Reason) == "" {
			return errors.New("replaces_reason is required with replaces_request_id: say why the earlier request is being replaced")
		}
		if input.Replaces.ExpectedRevision < 0 {
			return errors.New("replaces_revision must be a positive revision number")
		}
	}
	for index, mutation := range input.Mutations {
		if err := s.validateMutation(index, mutation); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) validateMutation(index int, mutation MutationInput) error {
	mutationType := strings.TrimSpace(mutation.Type)
	account := normalizeAccount(mutation.Account)
	if account == "" {
		return fmt.Errorf("mutation %d must include account", index)
	}
	switch mutationType {
	case GmailArchiveOperation, GmailUnarchiveOperation:
		if err := validateConfiguredAccount(account, s.cfg.GmailAccounts, "GMAIL_ACCOUNTS"); err != nil {
			return err
		}
		if len(normalizeStringSlice(mutation.ThreadIDs)) == 0 {
			return fmt.Errorf("mutation %d must include thread_ids", index)
		}
	case GmailModifyThreadLabelsOperation:
		if err := validateConfiguredAccount(account, s.cfg.GmailAccounts, "GMAIL_ACCOUNTS"); err != nil {
			return err
		}
		if len(normalizeStringSlice(mutation.ThreadIDs)) == 0 {
			return fmt.Errorf("mutation %d must include thread_ids", index)
		}
		if err := validateGmailLabelChanges(mutation.AddLabels, mutation.CreateAndAddLabels, mutation.RemoveLabels); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case GmailSendEmailOperation:
		if err := validateConfiguredAccount(account, s.cfg.GmailAccounts, "GMAIL_ACCOUNTS"); err != nil {
			return err
		}
		deliveryMode, err := normalizeDeliveryMode(mutation.DeliveryMode)
		if err != nil {
			return err
		}
		_ = deliveryMode
		messages := []map[string]any{mutation.Message}
		if len(mutation.EmailVariants) > 0 {
			variants, err := normalizeEmailVariantInputs(mutation.Message, mutation.EmailVariants)
			if err != nil {
				return fmt.Errorf("mutation %d %w", index, err)
			}
			messages = make([]map[string]any, 0, len(variants))
			for _, variant := range variants {
				messages = append(messages, mapFromAny(variant["message"]))
			}
		}
		if err := validateGmailForward(messages); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
		for messageIndex, message := range messages {
			if err := refuseHandBuiltReplyHeaders(message); err != nil {
				return fmt.Errorf("mutation %d Gmail email variant %d %w", index, messageIndex+1, err)
			}
			if err := validateEmailAttachments(message["attachments"]); err != nil {
				return fmt.Errorf("mutation %d: %w", index, err)
			}
			if !hasAnyRecipient(message) {
				return fmt.Errorf("mutation %d Gmail email mutation variant %d must include at least one recipient", index, messageIndex+1)
			}
			if gmailForwardMessageID(message) != "" {
				// A forward's subject and body default to Gmail's: "Fwd: <subject>"
				// over the forwarded original, written in at proposal time.
				continue
			}
			if strings.TrimSpace(stringFromAny(message["subject"])) == "" {
				return fmt.Errorf("mutation %d Gmail email mutation variant %d must include subject", index, messageIndex+1)
			}
			if strings.TrimSpace(stringFromAny(message["body_text"])) == "" && strings.TrimSpace(stringFromAny(message["body_html"])) == "" {
				return fmt.Errorf("mutation %d Gmail email mutation variant %d must include body_text or body_html", index, messageIndex+1)
			}
		}
	case GooglePeopleContactsOperation, ContactsBatchMutationOperation:
		if err := validateConfiguredAccount(account, s.cfg.ContactGoogleAccounts, "CONTACT_GOOGLE_ACCOUNTS"); err != nil {
			return err
		}
		if len(mutation.Operations) == 0 {
			return fmt.Errorf("mutation %d must include operations", index)
		}
		// Normalize here as well as at storage so a malformed contact operation
		// is rejected in the propose_mutation tool response, where the agent can
		// still fix it, rather than after a human has approved it.
		if _, err := normalizeContactOperations(mutation.Operations); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case CalendarCreateEventOperation:
		if err := validateConfiguredAccount(account, s.cfg.CalendarAccounts, "CALENDAR_ACCOUNTS"); err != nil {
			return err
		}
		if _, err := normalizeCalendarSendUpdates(mutation.SendUpdates); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
		if err := validateCalendarEventForCreate(mutation.Event); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case CalendarUpdateEventOperation:
		if err := validateConfiguredAccount(account, s.cfg.CalendarAccounts, "CALENDAR_ACCOUNTS"); err != nil {
			return err
		}
		if _, err := normalizeCalendarSendUpdates(mutation.SendUpdates); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
		if strings.TrimSpace(mutation.EventID) == "" {
			return fmt.Errorf("mutation %d must include event_id", index)
		}
		if len(mutation.Patch) == 0 {
			return fmt.Errorf("mutation %d must include patch with at least one field", index)
		}
	case CalendarDeleteEventOperation:
		if err := validateConfiguredAccount(account, s.cfg.CalendarAccounts, "CALENDAR_ACCOUNTS"); err != nil {
			return err
		}
		if _, err := normalizeCalendarSendUpdates(mutation.SendUpdates); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
		if strings.TrimSpace(mutation.EventID) == "" {
			return fmt.Errorf("mutation %d must include event_id", index)
		}
	case AppleNotesCreateNoteOperation, AppleNotesUpdateNoteOperation:
		if err := validateConfiguredAccount(account, s.cfg.AppleNotesAccounts, "APPLE_NOTES_ACCOUNTS"); err != nil {
			return err
		}
		if err := validateAppleNotesMutation(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case AppleContactsCreateContactOperation, AppleContactsUpdateContactOperation, AppleContactsMergeContactsOperation:
		if err := validateConfiguredAccount(account, s.cfg.AppleContactsAccounts, "APPLE_CONTACTS_ACCOUNTS"); err != nil {
			return err
		}
		if err := validateAppleContactsMutation(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case AppleMessagesSendMessageOperation:
		return fmt.Errorf("mutation %d: apple_messages.send_message is retired (Zach texts from his Pixel now); propose %s with the same recipient and text", index, AndroidMessagesSendMessageOperation)
	case AndroidMessagesSendMessageOperation:
		if err := validateConfiguredAccount(account, s.cfg.AndroidMessagesAccounts, "ANDROID_MESSAGES_ACCOUNTS"); err != nil {
			return err
		}
		if err := validateAndroidMessagesSendMessage(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case AppleMessagesMarkReadOperation:
		if err := validateConfiguredAccount(account, s.cfg.AppleMessagesAccounts, "APPLE_MESSAGES_ACCOUNTS"); err != nil {
			return err
		}
		if err := validateAppleMessagesMarkRead(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case GmailCreateFilterOperation, GmailReplaceFilterOperation, GmailDeleteFilterOperation,
		GmailCreateLabelOperation, GmailUpdateLabelOperation, GmailDeleteLabelOperation:
		if err := validateConfiguredAccount(account, s.cfg.GmailAccounts, "GMAIL_ACCOUNTS"); err != nil {
			return err
		}
		if err := validateGmailSettingsMutation(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case SlackMarkConversationReadOperation:
		if err := validateConfiguredAccount(account, s.cfg.SlackAccounts, "SLACK_ACCOUNTS"); err != nil {
			return err
		}
		conversationID := strings.TrimSpace(mutation.ConversationID)
		if !slackConversationIDPattern.MatchString(conversationID) {
			return fmt.Errorf("mutation %d conversation_id must be a Slack C, D, or G conversation ID", index)
		}
		if !slackMessageTSPattern.MatchString(strings.TrimSpace(mutation.MessageTS)) {
			return fmt.Errorf("mutation %d message_ts must be an exact Slack timestamp such as 1593473566.000200", index)
		}
	case SlackSendMessageOperation:
		if err := validateConfiguredAccount(account, s.cfg.SlackAccounts, "SLACK_ACCOUNTS"); err != nil {
			return err
		}
		if err := validateSlackSendMessage(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case ScreenTimelapsePurgeMomentOperation:
		// Warehouse data, not an upstream account: the device is the account,
		// and the store refuses a moment that matches no rows.
		if err := validateScreenTimelapsePurge(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case GoogleDriveUploadFileOperation, GoogleDriveCreateFolderOperation, GoogleDriveAddPermissionOperation, GoogleDriveUpdatePermissionOperation, GoogleDriveRemovePermissionOperation:
		if err := validateConfiguredAccount(account, s.cfg.GoogleDriveAccounts, "GOOGLE_DRIVE_SOURCE_ACCOUNTS"); err != nil {
			return err
		}
		if _, err := drivePayload(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case PrinterPrintDocumentOperation:
		if err := validatePrintDocument(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case ResideoSetThermostatOperation:
		if _, err := thermostatChangeFromInput(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case PolicyChangeOperation:
		if _, err := policyChangeFromInput(mutation); err != nil {
			return fmt.Errorf("mutation %d %w", index, err)
		}
	case OnePasswordGetCredentialOperation:
		return fmt.Errorf("mutation %d: use onepassword_request_credential to request a 1Password credential so PDW verifies the item metadata before review", index)
	default:
		return fmt.Errorf("mutation %d has unsupported type %q; expected gmail.archive_threads, gmail.unarchive_threads, gmail.modify_thread_labels, gmail.send_email, gmail.create_filter, gmail.replace_filter, gmail.delete_filter, gmail.create_label, gmail.update_label, gmail.delete_label, google_people.contacts, contacts.batch_mutation, calendar.create_event, calendar.update_event, calendar.delete_event, apple_notes.create_note, apple_notes.update_note, apple_contacts.create_contact, apple_contacts.update_contact, apple_contacts.merge_contacts, android_messages.send_message, apple_messages.mark_read, slack.mark_conversation_read, slack.send_message, screen_timelapse.purge_moment, printer.print_document, resideo.set_thermostat, or pdw.mutation_policy", index, mutationType)
	}
	return nil
}

// SetRequestCreated installs (or replaces) the Config.RequestCreated hook
// after construction, for wiring that happens later than NewService.
func (s *Service) SetRequestCreated(hook func(context.Context, Request)) {
	if s == nil {
		return
	}
	s.cfg.RequestCreated = hook
}

// SetRequestWithdrawn installs (or replaces) the Config.RequestWithdrawn hook.
func (s *Service) SetRequestWithdrawn(hook func(context.Context, Request)) {
	if s == nil {
		return
	}
	s.cfg.RequestWithdrawn = hook
}

func (s *Service) responseForRequest(request Request) ProposalResponse {
	mutationIDs := make([]string, 0, len(request.Mutations))
	for _, mutation := range request.Mutations {
		mutationIDs = append(mutationIDs, mutation.ID)
	}
	return ProposalResponse{
		RequestID:   request.ID,
		MutationIDs: mutationIDs,
		ApprovalURL: s.requestURL(request.ID),
		Status:      request.Status,
		Revision:    request.Revision,

		AutoApproveRefusals: request.autoApproveRefusals,
	}
}

func (s *Service) requestURL(requestID string) string {
	if s == nil || s.cfg.BaseURL == "" {
		return ReviewPath + "/requests/" + url.PathEscape(requestID)
	}
	return s.cfg.BaseURL + ReviewPath + "/requests/" + url.PathEscape(requestID)
}

func mutationInputFromMap(raw map[string]any, index int) (MutationInput, error) {
	if raw == nil {
		return MutationInput{}, fmt.Errorf("mutation %d must be an object", index)
	}
	mutationType := stringFromAny(raw["type"])
	if strings.TrimSpace(mutationType) == "" {
		mutationType = stringFromAny(raw["operation"])
	}
	schedule, raw, err := scheduleFromMap(raw)
	if err != nil {
		return MutationInput{}, fmt.Errorf("mutation %d %w", index, err)
	}
	deliveryMode := stringFromAny(raw["delivery_mode"])
	if deliveryMode == "" {
		deliveryMode = "send"
	}
	account := normalizeAccount(stringFromAny(raw["account"]))
	if account == "" && strings.TrimSpace(mutationType) == ScreenTimelapsePurgeMomentOperation {
		account = normalizeAccount(stringFromAny(raw["device"]))
	}
	if account == "" && strings.TrimSpace(mutationType) == PrinterPrintDocumentOperation {
		account = PrinterAccount
	}
	if account == "" && strings.TrimSpace(mutationType) == ResideoSetThermostatOperation {
		account = ResideoAccount
	}
	if account == "" && strings.TrimSpace(mutationType) == PolicyChangeOperation {
		account = PolicyChangeAccount
	}
	if strings.TrimSpace(mutationType) == GmailSendEmailOperation {
		// A variant's top-level fields are parsed into a struct that has no
		// place for these, so they are refused here rather than dropped.
		for variantIndex, variant := range mapSliceFromAny(raw["variants"]) {
			if err := refuseHandBuiltReplyHeaders(variant); err != nil {
				return MutationInput{}, fmt.Errorf("mutation %d Gmail email variant %d %w", index, variantIndex+1, err)
			}
		}
	}
	return MutationInput{
		Schedule:           schedule,
		Type:               strings.TrimSpace(mutationType),
		Account:            account,
		Title:              strings.TrimSpace(stringFromAny(raw["title"])),
		Reason:             strings.TrimSpace(stringFromAny(raw["reason"])),
		ThreadIDs:          stringSliceFromAny(raw["thread_ids"]),
		AddLabels:          stringSliceFromAny(raw["add_labels"]),
		CreateAndAddLabels: stringSliceFromAny(raw["create_and_add_labels"]),
		RemoveLabels:       stringSliceFromAny(raw["remove_labels"]),
		DeliveryMode:       deliveryMode,
		Message:            mapFromAny(raw["message"]),
		EmailVariants:      emailVariantInputsFromAny(raw["variants"]),
		Operations:         mapSliceFromAny(raw["operations"]),
		CalendarID:         normalizeCalendarID(stringFromAny(raw["calendar_id"])),
		EventID:            strings.TrimSpace(stringFromAny(raw["event_id"])),
		ExpectedEtag:       strings.TrimSpace(stringFromAny(raw["expected_etag"])),
		SendUpdates:        strings.TrimSpace(stringFromAny(raw["send_updates"])),
		Event:              mapFromAny(raw["event"]),
		Patch:              mapFromAny(raw["patch"]),
		Folder:             strings.TrimSpace(stringFromAny(raw["folder"])),
		NoteID:             strings.TrimSpace(stringFromAny(raw["note_id"])),
		Name:               strings.TrimSpace(stringFromAny(raw["name"])),
		Body:               stringFromAny(raw["body"]),
		AppendBody:         stringFromAny(raw["append_body"]),
		CardID:             strings.TrimSpace(stringFromAny(raw["card_id"])),
		KeepCardID:         strings.TrimSpace(stringFromAny(raw["keep_card_id"])),
		MergeCardIDs:       stringSliceFromAny(raw["merge_card_ids"]),
		Contact:            mapFromAny(raw["contact"]),
		Remove:             mapFromAny(raw["remove"]),
		ConversationID:     strings.TrimSpace(stringFromAny(raw["conversation_id"])),
		MessageTS:          strings.TrimSpace(stringFromAny(raw["message_ts"])),
		UserID:             strings.TrimSpace(stringFromAny(raw["user_id"])),
		Text:               stringFromAny(raw["text"]),
		ThreadTS:           strings.TrimSpace(stringFromAny(raw["thread_ts"])),
		ReplyBroadcast:     boolFromAny(raw["reply_broadcast"]),
		Recipient:          strings.TrimSpace(stringFromAny(raw["recipient"])),
		Recipients:         stringSliceFromAny(raw["recipients"]),
		RecipientsRaw:      raw["recipients"],
		AttachmentsRaw:     raw["attachments"],
		LastSeenMessageAt:  stringFromAny(raw["last_seen_message_at"]),
		Service:            strings.TrimSpace(stringFromAny(raw["service"])),
		Chat:               strings.TrimSpace(stringFromAny(raw["chat"])),
		Raw:                cloneMap(raw),
		FilterID:           strings.TrimSpace(stringFromAny(raw["filter_id"])),
		Label:              strings.TrimSpace(stringFromAny(raw["label"])),
		NewName:            strings.TrimSpace(stringFromAny(raw["new_name"])),
	}, nil
}

// boolFromAny reads a JSON boolean, tolerating the string spellings an agent
// pastes from a shell ("true") without treating every non-empty value as yes.
func boolFromAny(value any) bool {
	switch typed := value.(type) {
	case bool:
		return typed
	case string:
		switch strings.ToLower(strings.TrimSpace(typed)) {
		case "true", "1", "yes":
			return true
		}
	case float64:
		return typed != 0
	case int:
		return typed != 0
	}
	return false
}

func validateGmailLabelChanges(addLabels []string, createAndAddLabels []string, removeLabels []string) error {
	add := normalizeUniqueStringSlice(addLabels)
	createAndAdd := normalizeUniqueStringSlice(createAndAddLabels)
	remove := normalizeUniqueStringSlice(removeLabels)
	if len(add) == 0 && len(createAndAdd) == 0 && len(remove) == 0 {
		return errors.New("must include add_labels, create_and_add_labels, or remove_labels")
	}
	if len(add)+len(createAndAdd) > 100 {
		return errors.New("add_labels and create_and_add_labels must include at most 100 labels combined")
	}
	if len(remove) > 100 {
		return errors.New("remove_labels must include at most 100 labels")
	}
	adding := map[string]bool{}
	for _, label := range add {
		adding[strings.ToLower(label)] = true
	}
	for _, label := range createAndAdd {
		key := strings.ToLower(label)
		if adding[key] {
			return fmt.Errorf("label %q must not appear in both add_labels and create_and_add_labels", label)
		}
		adding[key] = true
	}
	for _, label := range remove {
		if adding[strings.ToLower(label)] {
			for _, created := range createAndAdd {
				if strings.EqualFold(created, label) {
					return fmt.Errorf("label %q must not appear in both create_and_add_labels and remove_labels", label)
				}
			}
			return fmt.Errorf("label %q must not appear in both add_labels and remove_labels", label)
		}
	}
	return nil
}

func normalizeCalendarID(value string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return "primary"
	}
	return trimmed
}

func normalizeCalendarSendUpdates(value string) (string, error) {
	mode := strings.TrimSpace(value)
	if mode == "" {
		return "all", nil
	}
	switch mode {
	case "all", "externalOnly", "none":
		return mode, nil
	default:
		return "", fmt.Errorf("send_updates must be all, externalOnly, or none; got %q", value)
	}
}

func validateCalendarEventForCreate(event map[string]any) error {
	if len(event) == 0 {
		return errors.New("event must include at least summary, start, and end")
	}
	if _, ok := event["start"]; !ok {
		return errors.New("event must include start")
	}
	if _, ok := event["end"]; !ok {
		return errors.New("event must include end")
	}
	return nil
}

func calendarEventTitle(prefix string, event map[string]any) string {
	summary := strings.TrimSpace(stringFromAny(event["summary"]))
	if summary == "" {
		return prefix
	}
	return prefix + ": " + summary
}

func emailVariantInputsFromAny(value any) []GmailEmailVariantInput {
	items := mapSliceFromAny(value)
	out := make([]GmailEmailVariantInput, 0, len(items))
	for _, item := range items {
		out = append(out, GmailEmailVariantInput{
			Title:            stringFromAny(item["title"]),
			Message:          mapFromAny(item["message"]),
			To:               stringSliceFromAny(item["to"]),
			CC:               stringSliceFromAny(item["cc"]),
			BCC:              stringSliceFromAny(item["bcc"]),
			Subject:          stringFromAny(item["subject"]),
			BodyText:         stringFromAny(item["body_text"]),
			BodyHTML:         stringFromAny(item["body_html"]),
			ReplyToThreadID:  stringFromAny(item["reply_to_thread_id"]),
			ReplyToMessageID: stringFromAny(item["reply_to_message_id"]),
		})
	}
	return out
}

func optionalTitle(value string, fallback string) string {
	if title := strings.TrimSpace(value); title != "" {
		return title
	}
	return fallback
}

func plural(count int) string {
	if count == 1 {
		return ""
	}
	return "s"
}

func emailRequestTitle(message map[string]any) string {
	subject := strings.TrimSpace(stringFromAny(message["subject"]))
	if subject == "" {
		return "Send email"
	}
	return "Send email: " + subject
}

func normalizeDeliveryMode(value string) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(value))
	if mode == "" {
		mode = "send"
	}
	if mode != "send" && mode != "draft" {
		return "", fmt.Errorf("delivery_mode must be send or draft")
	}
	return mode, nil
}

func hasAnyRecipient(message map[string]any) bool {
	for _, field := range []string{"to", "cc", "bcc"} {
		if len(stringSliceFromAny(message[field])) > 0 {
			return true
		}
	}
	return false
}

func validateConfiguredAccount(account string, configured []string, envName string) error {
	if len(configured) == 0 {
		return nil
	}
	for _, candidate := range configured {
		if candidate == account {
			return nil
		}
	}
	return fmt.Errorf("%s is not configured in %s (%s)", account, envName, strings.Join(configured, ", "))
}

func normalizeAccount(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}

func normalizeAccountList(values []string) []string {
	out := make([]string, 0, len(values))
	seen := map[string]bool{}
	for _, value := range values {
		account := normalizeAccount(value)
		if account != "" && !seen[account] {
			out = append(out, account)
			seen[account] = true
		}
	}
	return out
}

func normalizeStringSlice(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func normalizeUniqueStringSlice(values []string) []string {
	out := make([]string, 0, len(values))
	seen := map[string]bool{}
	for _, value := range normalizeStringSlice(values) {
		if !seen[value] {
			out = append(out, value)
			seen[value] = true
		}
	}
	return out
}

func stringSliceFromAny(value any) []string {
	switch typed := value.(type) {
	case nil:
		return nil
	case []string:
		return normalizeStringSlice(typed)
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			if text := strings.TrimSpace(stringFromAny(item)); text != "" {
				out = append(out, text)
			}
		}
		return out
	default:
		return nil
	}
}

func stringFromAny(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return typed
	default:
		return fmt.Sprint(typed)
	}
}

func mapFromAny(value any) map[string]any {
	if value == nil {
		return map[string]any{}
	}
	if typed, ok := value.(map[string]any); ok {
		return cloneMap(typed)
	}
	return map[string]any{}
}

func mapSliceFromAny(value any) []map[string]any {
	switch typed := value.(type) {
	case []map[string]any:
		return cloneMapSlice(typed)
	case []any:
		out := make([]map[string]any, 0, len(typed))
		for _, item := range typed {
			if entry, ok := item.(map[string]any); ok {
				out = append(out, cloneMap(entry))
			}
		}
		return out
	default:
		return nil
	}
}

func cloneMap(input map[string]any) map[string]any {
	if input == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}

func cloneMapSlice(input []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(input))
	for _, item := range input {
		out = append(out, cloneMap(item))
	}
	return out
}
