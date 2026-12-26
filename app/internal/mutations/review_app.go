package mutations

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// The mutation review MCP App: a host that speaks MCP Apps renders each
// propose_mutation call inline (service, account, action, target, payload,
// live status) instead of a bare request id.
//
// Security boundary: agents propose and withdraw; no MCP tool approves,
// rejects, or executes a mutation directly. Inline approve and reject happen
// in a presigned frame PDW serves from its own origin (review_inline.go), or
// on the full review page the view opens with ui/open-link. The view calls the
// read-only, app-only ReviewStatusToolName, which mints a 10-minute presigned
// URL for that request's inline frame (scoped to one request id and expiry
// under a dedicated HKDF subkey) so inline review works in sandboxed host
// webviews without third-party cookies. The tool answers the connector that
// proposed the request, and a review sign-in (auth/review_signin.go) for any
// request: its link names the grant. For a connector, the view runs in the
// proposing agent's MCP session, and because _meta.ui.visibility: ["app"] is
// host-enforced metadata rather than server-enforced, presigned inline
// approval relies on the MCP host hiding app-only tools from the model rather
// than cryptographically preventing the proposing MCP session (or a proxied
// view in that session) from self-approving. Feedback typed into the view goes
// back to the agent as a user message (ui/message).
const (
	// ReviewAppURI is the view propose_mutation names in _meta.ui.resourceUri.
	ReviewAppURI = "ui://pdw/mutation-review"
	// ReviewStatusToolName is the app-only read the view polls.
	ReviewStatusToolName = "mutation_review_status"
	// reviewStatusMutationLimit bounds the mutations one status read returns.
	// The view says how many more there are; the inline frame and the full
	// review page through all of them.
	reviewStatusMutationLimit = 25
)

//go:embed review_app.html
var reviewAppHTML string

// reviewAppOriginPlaceholder is where the view learns PDW's origin, the one
// origin it may frame for inline approval (review_inline.go).
const reviewAppOriginPlaceholder = `"__PDW_ORIGIN__"`

// ReviewAppHTML is the self-contained view document for a PDW served at
// origin ("" when PDW has no public base URL: no inline approval).
func ReviewAppHTML(origin string) string {
	quoted, _ := json.Marshal(origin)
	// json.Marshal escapes <, > and &, so the value cannot close the script.
	return strings.Replace(reviewAppHTML, reviewAppOriginPlaceholder, string(quoted), 1)
}

// reviewAppMeta is the view's _meta.ui. The view itself fetches nothing;
// the one thing its CSP allows is framing PDW's own origin, where the
// reviewer approves or rejects (review_inline.go). Without a public base URL
// every list is empty and the view falls back to opening the review page.
func reviewAppMeta(origin string) mcp.Meta {
	frames := []any{}
	if origin != "" {
		frames = append(frames, origin)
	}
	return mcp.Meta{"ui": map[string]any{
		"csp": map[string]any{
			"connectDomains":  []any{},
			"resourceDomains": []any{},
			"frameDomains":    frames,
			"baseUriDomains":  []any{},
		},
		"prefersBorder": true,
	}}
}

// ReviewAppResource is the ui://pdw/mutation-review resource.
func (s *Service) ReviewAppResource() mcpapps.Resource {
	origin := s.origin()
	meta := reviewAppMeta(origin)
	html := ReviewAppHTML(origin)
	return mcpapps.Resource{
		Resource: &mcp.Resource{
			URI:         ReviewAppURI,
			Name:        "mutation-review",
			Title:       "Mutation review",
			Description: "Inline view of a proposed PDW mutation request: what it changes, its live review status, and presigned approve or reject controls (or a link to PDW's review page).",
			MIMEType:    mcpapps.MIMEType,
			Meta:        meta,
		},
		Read: func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			if req.Params.URI != ReviewAppURI {
				return nil, mcp.ResourceNotFoundError(req.Params.URI)
			}
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{
				URI:      ReviewAppURI,
				MIMEType: mcpapps.MIMEType,
				Text:     html,
				Meta:     meta,
			}}}, nil
		},
	}
}

// ReviewStatusInput names the request the view shows.
type ReviewStatusInput struct {
	RequestID string `json:"request_id" jsonschema:"the request_id propose_mutation returned"`
}

// ReviewStatus is what the view renders: never a decision, only state.
type ReviewStatus struct {
	RequestID     string                 `json:"request_id"`
	Title         string                 `json:"title"`
	Reason        string                 `json:"reason,omitempty"`
	Status        string                 `json:"status"`
	Terminal      bool                   `json:"terminal"`
	Revision      int64                  `json:"revision"`
	ReviewURL     string                 `json:"review_url"`
	InlineURL     string                 `json:"inline_url,omitempty"`
	RequestedBy   string                 `json:"requested_by,omitempty"`
	CreatedAt     string                 `json:"created_at,omitempty"`
	UpdatedAt     string                 `json:"updated_at,omitempty"`
	Error         string                 `json:"error,omitempty"`
	MutationCount int                    `json:"mutation_count"`
	Mutations     []ReviewStatusMutation `json:"mutations"`
}

// ReviewStatusMutation is one mutation as the view lists it.
type ReviewStatusMutation struct {
	ID      string         `json:"id"`
	Type    string         `json:"type"`
	Service string         `json:"service"`
	Account string         `json:"account,omitempty"`
	Status  string         `json:"status"`
	Error   string         `json:"error,omitempty"`
	Payload map[string]any `json:"payload,omitempty"`
}

// terminalRequestStatuses end the view's polling: nothing further happens
// to the request without a new proposal.
var terminalRequestStatuses = map[string]bool{
	"succeeded": true, "observed": true, "rejected": true, StatusWithdrawn: true,
	StatusCancelled: true, "failed_terminal": true, StatusSkippedPrecondition: true,
}

// ReviewStatus reads a request for the view. A connector reads only what it
// proposed: the review queue is not agent-readable in SQL, and this must not
// become a way to read another agent's proposals. A review sign-in, which only
// a person with the master secret can make, reads any request, and the link it
// gets is the right to decide it.
func (s *Service) ReviewStatus(ctx context.Context, in ReviewStatusInput) (ReviewStatus, error) {
	if s == nil || s.store == nil {
		return ReviewStatus{}, errors.New("mutation store is not configured")
	}
	id := strings.TrimSpace(in.RequestID)
	if id == "" {
		return ReviewStatus{}, invalidProposalInput(errors.New("request_id is required"))
	}
	notFound := invalidProposalInput(fmt.Errorf("no mutation request %s", id))
	request, err := s.store.GetRequest(ctx, id, MutationPage{Limit: reviewStatusMutationLimit})
	if errors.Is(err, ErrNotFound) {
		return ReviewStatus{}, notFound
	}
	if err != nil {
		return ReviewStatus{}, err
	}
	if principal, ok := auth.PrincipalFromContext(ctx); ok && principal.Scope == auth.ScopeOAuthReview {
		status := s.reviewStatusFor(request)
		if status.InlineURL != "" {
			status.InlineURL = s.inlineReviewURL(request.ID, principal.TokenID)
		}
		return status, nil
	}
	if !proposedByCaller(ctx, request) {
		return ReviewStatus{}, notFound
	}
	return s.reviewStatusFor(request), nil
}

// proposedByCaller binds the read to who proposed: the token id when the
// request recorded one, else the client name.
func proposedByCaller(ctx context.Context, request Request) bool {
	if request.RequestedByTokenID != "" {
		return request.RequestedByTokenID == requestTokenID(ctx)
	}
	return request.RequestedBy == requestActor(ctx)
}

// ownError is a mutation's error unless it only repeats the request's, which the
// view shows by itself (mutation_view.js's withOwnError). It compares the whole
// texts: the two are clipped to different lengths.
func ownError(request Request, m Mutation) string {
	if strings.TrimSpace(m.Error) == strings.TrimSpace(request.Error) {
		return ""
	}
	return m.Error
}

func (s *Service) reviewStatusFor(request Request) ReviewStatus {
	out := ReviewStatus{
		RequestID:     request.ID,
		Title:         request.Title,
		Reason:        clip(request.Reason, 600),
		Status:        request.shownStatus(),
		Terminal:      terminalRequestStatuses[request.Status],
		Revision:      request.Revision,
		ReviewURL:     s.requestURL(request.ID),
		RequestedBy:   request.RequestedBy,
		CreatedAt:     formatTime(request.CreatedAt),
		UpdatedAt:     formatTime(request.UpdatedAt),
		Error:         clip(request.Error, 600),
		MutationCount: request.MutationCount,
		Mutations:     []ReviewStatusMutation{},
	}
	if request.Status == StatusPendingReview {
		out.InlineURL = s.inlineReviewURL(request.ID, "")
	}
	for _, m := range request.Mutations {
		out.Mutations = append(out.Mutations, ReviewStatusMutation{
			ID:      m.ID,
			Type:    m.Operation,
			Service: m.Provider,
			Account: m.Account,
			Status:  m.shownStatus(time.Now()),
			Error:   clip(ownError(request, m), 400),
			Payload: payloadPreview(m.Payload),
		})
	}
	if out.MutationCount < len(out.Mutations) {
		out.MutationCount = len(out.Mutations)
	}
	return out
}

func formatTime(t time.Time) string {
	if t.IsZero() || t.Unix() == 0 {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// payloadPreview is a bounded copy of a payload for display: long strings
// clipped, long lists cut, and byte fields (an upload's base64) left out.
func payloadPreview(payload map[string]any) map[string]any {
	if len(payload) == 0 {
		return nil
	}
	out := map[string]any{}
	keys := make([]string, 0, len(payload))
	for k := range payload {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if isBytesField(k) {
			out[k] = "(bytes omitted)"
			continue
		}
		out[k] = previewValue(payload[k], 0)
		if len(out) >= 40 {
			break
		}
	}
	return out
}

func isBytesField(key string) bool {
	k := strings.ToLower(key)
	return strings.Contains(k, "base64") || k == "data" || k == "bytes"
}

func previewValue(v any, depth int) any {
	switch value := v.(type) {
	case string:
		return clip(value, 500)
	case []any:
		if value == nil {
			return []any{}
		}
		if depth >= 2 {
			return fmt.Sprintf("(%d items)", len(value))
		}
		limit := min(len(value), 10)
		list := make([]any, 0, limit+1)
		for _, item := range value[:limit] {
			list = append(list, previewValue(item, depth+1))
		}
		if len(value) > limit {
			list = append(list, fmt.Sprintf("… %d more", len(value)-limit))
		}
		return list
	case []string:
		items := make([]any, len(value))
		for i, item := range value {
			items[i] = item
		}
		return previewValue(items, depth)
	case map[string]any:
		if depth >= 2 {
			return fmt.Sprintf("(%d fields)", len(value))
		}
		nested := map[string]any{}
		for k, item := range value {
			if isBytesField(k) {
				nested[k] = "(bytes omitted)"
				continue
			}
			nested[k] = previewValue(item, depth+1)
		}
		return nested
	default:
		return value
	}
}

func clip(s string, limit int) string {
	if utf8.RuneCountInString(s) <= limit {
		return s
	}
	runes := []rune(s)
	return string(runes[:limit]) + "…"
}

// ReviewSignInTools is everything a review sign-in may call.
func ReviewSignInTools(service *Service) []tool.Tool {
	return []tool.Tool{reviewStatusTool(service, "Read-only status of any mutation request, for PDW's review view. For a pending request it returns a short-lived presigned inline_url the view frames for approve, edit and reject.")}
}

const proposerStatusDescription = "Read-only status of a mutation request you proposed, for the inline mutation review view. It cannot approve, deny, edit or run anything itself; for a pending request it returns a short-lived presigned inline_url the view frames for approve and reject."

// reviewStatusTool is the view's one tool: app-only and read-only.
// ReviewStatus decides which requests the caller may read. Its output holds a
// signed link, so it stays out of the logs.
func reviewStatusTool(service *Service, description string) tool.Tool {
	return &tool.Typed[ReviewStatusInput, ReviewStatus]{
		NameStr:        ReviewStatusToolName,
		TitleStr:       "Mutation Review Status",
		DescriptionStr: description,
		SurfacesField:  tool.SurfaceMCPOnly,
		// Some chat apps let a view call only tools that are listed as read-only.
		ReadOnlyHint: true,
		MetaField:    mcpapps.ToolMeta(ReviewAppURI, mcpapps.VisibilityApp),
		Handle: func(ctx context.Context, in ReviewStatusInput) (ReviewStatus, error) {
			status, err := service.ReviewStatus(ctx, in)
			return status, agentFacingError(err)
		},
	}
}
