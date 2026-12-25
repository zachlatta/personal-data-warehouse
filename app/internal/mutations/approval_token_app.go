package mutations

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// The approval token MCP App: show_approval_token renders an agent's own
// approval token request inline, with its live status and, while it is
// pending, a PDW-origin frame (approval_token_inline.go) that shows the
// request in full. The same read is on /api/tools, so a shell agent
// (pdw call show_approval_token) gets the status and the links; only the
// view's own refresh, approval_token_review_status, is MCP-only.
//
// Security boundary: the tool and the frame are read-only. The presigned
// embed_url only lets the frame display the request; approving or denying
// needs Zach's own credential, either the PDW bearer already stored in that
// browser (the SPA's unlocked token) or PDW_SECRET_TOKEN typed into the
// frame. So unlike mutation_review_status's inline frame, an agent holding
// the embed URL cannot approve its own token request with it.
const (
	// ApprovalTokenAppURI is the view show_approval_token names.
	ApprovalTokenAppURI = "ui://pdw/approval-token-review"
	// ShowApprovalTokenToolName is the model-visible read.
	ShowApprovalTokenToolName = "show_approval_token"
	// ApprovalTokenReviewStatusToolName is the app-only refresh the view polls.
	ApprovalTokenReviewStatusToolName = "approval_token_review_status"
)

//go:embed approval_token_app.html
var approvalTokenAppHTML string

// ApprovalTokenAppHTML is the view document for a PDW served at origin.
func ApprovalTokenAppHTML(origin string) string {
	quoted, _ := json.Marshal(origin)
	return strings.Replace(approvalTokenAppHTML, reviewAppOriginPlaceholder, string(quoted), 1)
}

// ApprovalTokenAppResource is the ui://pdw/approval-token-review resource.
// Its CSP, like the mutation review view's, allows only framing PDW.
func (s *Service) ApprovalTokenAppResource() mcpapps.Resource {
	origin := s.origin()
	meta := reviewAppMeta(origin)
	html := ApprovalTokenAppHTML(origin)
	return mcpapps.Resource{
		Resource: &mcp.Resource{
			URI:         ApprovalTokenAppURI,
			Name:        "approval-token-review",
			Title:       "Approval token request",
			Description: "Inline view of an agent's temporary mutation approval token request: what it asks for, its live status, and a PDW frame where Zach approves or denies with his own credential (or a link to PDW).",
			MIMEType:    mcpapps.MIMEType,
			Meta:        meta,
		},
		Read: func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			if req.Params.URI != ApprovalTokenAppURI {
				return nil, mcp.ResourceNotFoundError(req.Params.URI)
			}
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{
				URI: ApprovalTokenAppURI, MIMEType: mcpapps.MIMEType, Text: html, Meta: meta,
			}}}, nil
		},
	}
}

// ShowApprovalTokenInput names the token request.
type ShowApprovalTokenInput struct {
	ID string `json:"id" jsonschema:"the approval token request id (or a unique prefix of at least 4 characters) that POST /api/approval-token-requests returned"`
}

// ApprovalTokenView is the read: never a decision, only state.
type ApprovalTokenView struct {
	ID                string `json:"id"`
	Status            string `json:"status"`
	NeedsDecision     bool   `json:"needs_decision"`
	Terminal          bool   `json:"terminal"`
	ReviewURL         string `json:"review_url"`
	EmbedURL          string `json:"embed_url,omitempty"`
	Reason            string `json:"reason,omitempty"`
	RequestedByClient string `json:"requested_by_client,omitempty"`
	Scope             string `json:"scope,omitempty"`
	// Targets says who or what the high-risk and limited operations reach;
	// UnlimitedTargets is those of them with no limit ("ANY recipient").
	Targets             []string `json:"targets"`
	UnlimitedTargets    []string `json:"unlimited_targets"`
	Actions             []string `json:"actions"`
	AutoApprove         bool     `json:"auto_approve"`
	HighRisk            []string `json:"high_risk"`
	TTLSeconds          int64    `json:"ttl_seconds"`
	RequestExpiresAt    string   `json:"request_expires_at,omitempty"`
	ExpiresAt           string   `json:"expires_at,omitempty"`
	WithdrawReason      string   `json:"withdraw_reason,omitempty"`
	ReplacesTokenID     string   `json:"replaces_token_id,omitempty"`
	SupersededByTokenID string   `json:"superseded_by_token_id,omitempty"`
}

// terminalApprovalTokenStatuses end the view's polling.
var terminalApprovalTokenStatuses = map[string]bool{
	ApprovalTokenDenied: true, ApprovalTokenWithdrawn: true, ApprovalTokenRequestExpired: true, ApprovalTokenExpired: true, ApprovalTokenRevoked: true,
}

var approvalTokenIDPrefixPattern = regexp.MustCompile(`^[a-z2-7]{4,16}$`)

// ShowApprovalToken reads a token request for its requester. Only the
// token that asked (or, for a request the master secret made, the master
// secret) may read it: anyone else's requests are not found, and a prefix
// is matched only against the caller's own requests.
func (s *Service) ShowApprovalToken(ctx context.Context, in ShowApprovalTokenInput) (ApprovalTokenView, error) {
	store, ok := s.approvalTokens()
	if !ok {
		return ApprovalTokenView{}, errors.New("approval tokens need the Postgres store")
	}
	raw := strings.ToLower(strings.TrimSpace(in.ID))
	if raw == "" {
		return ApprovalTokenView{}, invalidProposalInput(errors.New("id is required"))
	}
	notFound := invalidProposalInput(fmt.Errorf("no approval token request %s", raw))
	if !approvalTokenIDPrefixPattern.MatchString(raw) {
		return ApprovalTokenView{}, notFound
	}
	owner := approvalTokenOwnerOf(ctx)
	ids, err := store.ApprovalTokenIDsWithPrefix(ctx, raw, owner)
	if err != nil {
		return ApprovalTokenView{}, err
	}
	switch {
	case len(ids) == 0:
		return ApprovalTokenView{}, notFound
	case len(ids) > 1 && ids[0] != raw:
		return ApprovalTokenView{}, invalidProposalInput(fmt.Errorf("%s matches more than one approval token request; give more of the id", raw))
	}
	token, err := store.GetApprovalToken(ctx, ids[0])
	if errors.Is(err, ErrApprovalTokenNotFound) {
		return ApprovalTokenView{}, notFound
	}
	if err != nil {
		return ApprovalTokenView{}, err
	}
	if !owner.owns(token) {
		return ApprovalTokenView{}, notFound
	}
	return s.approvalTokenView(token), nil
}

// approvalTokenOwnerOf binds the read to the authenticated caller: its
// token id, or the master secret itself (ScopeRoot). The client name a
// caller sends is never an identity here.
func approvalTokenOwnerOf(ctx context.Context) ApprovalTokenOwner {
	principal, ok := auth.PrincipalFromContext(ctx)
	if !ok {
		return ApprovalTokenOwner{}
	}
	return ApprovalTokenOwner{TokenID: principal.TokenID, Principal: principal.ParentPrincipal, Root: principal.Scope == auth.ScopeRoot && principal.TokenID == ""}
}

func (s *Service) approvalTokenView(token ApprovalToken) ApprovalTokenView {
	now := s.now().UTC()
	status := token.EffectiveStatus(now)
	out := ApprovalTokenView{
		ID:                  token.ID,
		Status:              status,
		NeedsDecision:       status == ApprovalTokenPending,
		Terminal:            terminalApprovalTokenStatuses[status],
		ReviewURL:           s.approvalTokenReviewURL(token.ID),
		Reason:              clip(token.Reason, 600),
		RequestedByClient:   token.RequestedByClient,
		Scope:               token.RequestedSpec.Scope,
		Targets:             targetLineTexts(token.RequestedSpec, targetLineAny, targetLineOnly, targetLineNone),
		UnlimitedTargets:    targetLineTexts(token.RequestedSpec, targetLineAny),
		Actions:             nonNilStrings(token.RequestedActions),
		AutoApprove:         slices.Contains(token.RequestedActions, ApprovalActionAutoApprove),
		HighRisk:            nonNilStrings(grantedHighRisk(token.RequestedSpec)),
		TTLSeconds:          int64(token.RequestedTTL.Seconds()),
		RequestExpiresAt:    formatTime(token.RequestExpiresAt),
		ExpiresAt:           formatTime(token.ExpiresAt),
		WithdrawReason:      clip(token.WithdrawReason, 600),
		ReplacesTokenID:     token.ReplacesTokenID,
		SupersededByTokenID: token.SupersededByTokenID,
	}
	if out.NeedsDecision {
		out.EmbedURL = s.approvalTokenInlineURL(token.ID)
	}
	return out
}

// showApprovalTokenTool's output holds a signed link, so it stays out of the
// logs.
func showApprovalTokenTool(service *Service) tool.Tool {
	return &tool.Typed[ShowApprovalTokenInput, ApprovalTokenView]{
		NameStr:  ShowApprovalTokenToolName,
		TitleStr: "Show Approval Token Request",
		DescriptionStr: "Show your own temporary mutation approval token request to Zach inline, with its live status. Read-only: it changes nothing and cannot approve, deny or claim. " +
			"needs_decision is true while Zach has not decided; review_url is where he decides in PDW, and embed_url (only while pending) is a short-lived view of the request for MCP Apps hosts. " +
			"After Zach approves, claim the token with your claim secret. On the CLI: pdw call show_approval_token --data '{\"id\":\"<id>\"}' (pdw approval-token status reads the same).",
		SuppressLogOutput: true,
		MetaField:         mcpapps.ToolMeta(ApprovalTokenAppURI),
		Handle: func(ctx context.Context, in ShowApprovalTokenInput) (ApprovalTokenView, error) {
			view, err := service.ShowApprovalToken(ctx, in)
			return view, agentFacingError(err)
		},
	}
}

// approvalTokenReviewStatusTool's output holds a signed link, so it stays out
// of the logs.
func approvalTokenReviewStatusTool(service *Service) tool.Tool {
	return &tool.Typed[ShowApprovalTokenInput, ApprovalTokenView]{
		NameStr:           ApprovalTokenReviewStatusToolName,
		TitleStr:          "Approval Token Review Status",
		DescriptionStr:    "Read-only status of an approval token request you made, for the inline approval token view: it refreshes the status and the short-lived embed_url. It cannot approve, deny or claim anything.",
		SurfacesField:     tool.SurfaceMCPOnly,
		SuppressLogOutput: true,
		MetaField:         mcpapps.ToolMeta(ApprovalTokenAppURI, mcpapps.VisibilityApp),
		Handle: func(ctx context.Context, in ShowApprovalTokenInput) (ApprovalTokenView, error) {
			view, err := service.ShowApprovalToken(ctx, in)
			return view, agentFacingError(err)
		},
	}
}
