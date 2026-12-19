package onepassword

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

const (
	// DefaultApprovalTTL is how long an approved 1Password credential request
	// remains claimable after Zach approves it.
	DefaultApprovalTTL = 10 * time.Minute

	defaultSearchLimit = 50
	maxSearchLimit     = 200
)

var (
	namePattern          = regexp.MustCompile(`^[a-z]([a-z0-9_]{0,22}[a-z0-9])?$`)
	errConnectionMissing = errors.New("1Password connection not found")
	errUnavailable       = errors.New("1Password connection is unavailable; check Connections in the PDW web interface")
)

// ApprovalGate is the mutation-review approval boundary implemented by
// *mutations.Service.
type ApprovalGate interface {
	ProposeOnePasswordCredential(ctx context.Context, p mutations.OnePasswordCredentialProposal) (mutations.ProposalResponse, error)
	ClaimOnePasswordCredential(ctx context.Context, requestID string, ttl time.Duration) (mutations.ClaimedOnePasswordCredential, error)
	CompleteOnePasswordCredential(ctx context.Context, claimed mutations.ClaimedOnePasswordCredential) error
	ReleaseOnePasswordCredential(ctx context.Context, claimed mutations.ClaimedOnePasswordCredential, reason string) error
	ReviewURL(requestID string) string
}

// Service manages 1Password connections, metadata discovery, and
// approval-gated credential retrieval.
type Service struct {
	store         Store
	approvals     ApprovalGate
	clientFactory ClientFactory
	approvalTTL   time.Duration
	now           func() time.Time
	hasReviewUI   bool
}

// Options configures optional overrides for tests.
type Options struct {
	ClientFactory ClientFactory
	ApprovalTTL   time.Duration
	Now           func() time.Time
	// HasReviewUI enables the ui://pdw/mutation-review MCP Apps metadata on
	// onepassword_request_credential when PDW has a configured BaseURL.
	HasReviewUI bool
}

func New(store Store, approvals ApprovalGate, opts ...Options) *Service {
	var cfg Options
	if len(opts) > 0 {
		cfg = opts[0]
	}
	factory := cfg.ClientFactory
	if factory == nil {
		factory = NewSDKClient
	}
	ttl := cfg.ApprovalTTL
	if ttl <= 0 {
		ttl = DefaultApprovalTTL
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Service{
		store:         store,
		approvals:     approvals,
		clientFactory: factory,
		approvalTTL:   ttl,
		now:           now,
		hasReviewUI:   cfg.HasReviewUI,
	}
}

func allowed(ctx context.Context, c *record) bool {
	return c.Enabled && !c.Deleted && (c.AllClients || slices.Contains(c.Clients, pdwauth.ClientNameFromContext(ctx)))
}

func exists(c *record) error {
	if c.Version == 0 || c.Deleted {
		return errConnectionMissing
	}
	return nil
}

func vaultAllowed(c *record, v Vault) bool {
	if len(c.AllowedVaults) == 0 {
		return true
	}
	for _, entry := range c.AllowedVaults {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if entry == v.ID || strings.EqualFold(entry, v.Title) {
			return true
		}
	}
	return false
}

func (s *Service) allowedConnections(ctx context.Context) ([]record, error) {
	records, err := s.store.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]record, 0, len(records))
	for i := range records {
		if allowed(ctx, &records[i]) {
			out = append(out, records[i])
		}
	}
	return out, nil
}

func (s *Service) resolveAllowedConnection(ctx context.Context, name string) (record, error) {
	records, err := s.allowedConnections(ctx)
	if err != nil {
		return record{}, err
	}
	name = strings.TrimSpace(name)
	if name == "" {
		switch len(records) {
		case 0:
			return record{}, errUnavailable
		case 1:
			return records[0], nil
		default:
			names := make([]string, 0, len(records))
			for _, r := range records {
				names = append(names, r.Name)
			}
			return record{}, fmt.Errorf("multiple 1Password connections are available (%s); specify connection", strings.Join(names, ", "))
		}
	}
	for _, r := range records {
		if r.Name == name {
			return r, nil
		}
	}
	return record{}, errUnavailable
}

// TestConnection verifies a stored Service Account token against 1Password,
// records its accessible vaults (non-secret metadata), and updates status.
func (s *Service) TestConnection(ctx context.Context, name string) (summary, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var current record
	if err := s.store.Update(ctx, name, func(c *record) error {
		if err := exists(c); err != nil {
			return err
		}
		current = *c
		return nil
	}); err != nil {
		return summary{}, err
	}
	if strings.TrimSpace(current.ServiceAccountToken) == "" {
		return summary{}, errors.New("connection has no service account token")
	}

	client, err := s.clientFactory(ctx, current.ServiceAccountToken)
	var vaults []Vault
	if err == nil {
		vaults, err = client.ListVaults(ctx)
	}
	checkedAt := s.now().UTC()
	var out summary
	updateErr := s.store.Update(ctx, name, func(c *record) error {
		if err := exists(c); err != nil {
			return err
		}
		c.LastCheckedAt = checkedAt
		if err != nil {
			c.Status = "error"
			c.LastError = redactError(err, current.ServiceAccountToken)
		} else {
			c.Status = "connected"
			c.LastError = ""
			c.Vaults = vaults
		}
		out = summarize(*c)
		return nil
	})
	if updateErr != nil {
		return summary{}, updateErr
	}
	if err != nil {
		return out, errors.New(redactError(err, current.ServiceAccountToken))
	}
	return out, nil
}

// SearchInput filters 1Password item metadata (never secret values).
type SearchInput struct {
	Connection string `json:"connection,omitempty" jsonschema:"1Password connection name (optional when only one connection is shared with this client)"`
	Query      string `json:"query,omitempty" jsonschema:"case-insensitive substring to match against item title, website URLs, tags, or vault title"`
	URL        string `json:"url,omitempty" jsonschema:"website URL or hostname to match against item websites (e.g. https://portal.example.com/login)"`
	Vault      string `json:"vault,omitempty" jsonschema:"optional vault ID or vault title filter"`
	Category   string `json:"category,omitempty" jsonschema:"optional 1Password item category filter (e.g. Login, Password, API Credential)"`
	Limit      int    `json:"limit,omitempty" jsonschema:"maximum items to return (default 50, max 200)"`
}

// SearchOutput returns non-secret vault and item metadata.
type SearchOutput struct {
	Connection string         `json:"connection"`
	Vaults     []Vault        `json:"vaults"`
	Items      []ItemOverview `json:"items"`
	Truncated  bool           `json:"truncated,omitempty"`
	Next       string         `json:"next,omitempty"`
}

// SearchItems lists non-secret item metadata across allowed vaults.
func (s *Service) SearchItems(ctx context.Context, in SearchInput) (SearchOutput, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	conn, err := s.resolveAllowedConnection(ctx, in.Connection)
	if err != nil {
		return SearchOutput{}, err
	}
	client, err := s.clientFactory(ctx, conn.ServiceAccountToken)
	if err != nil {
		return SearchOutput{}, errors.New(redactError(err, conn.ServiceAccountToken))
	}
	allVaults, err := client.ListVaults(ctx)
	if err != nil {
		return SearchOutput{}, errors.New(redactError(err, conn.ServiceAccountToken))
	}

	vaultFilter := strings.TrimSpace(in.Vault)
	var vaults []Vault
	for _, v := range allVaults {
		if !vaultAllowed(&conn, v) {
			continue
		}
		if vaultFilter != "" && v.ID != vaultFilter && !strings.EqualFold(v.Title, vaultFilter) {
			continue
		}
		vaults = append(vaults, v)
	}

	limit := in.Limit
	if limit <= 0 {
		limit = defaultSearchLimit
	}
	if limit > maxSearchLimit {
		limit = maxSearchLimit
	}
	queryLower := strings.ToLower(strings.TrimSpace(in.Query))
	categoryLower := strings.ToLower(strings.TrimSpace(in.Category))
	targetHost := extractHost(in.URL)

	items := make([]ItemOverview, 0)
	truncated := false
	for _, v := range vaults {
		vaultItems, err := client.ListItems(ctx, v.ID)
		if err != nil {
			return SearchOutput{}, errors.New(redactError(err, conn.ServiceAccountToken))
		}
		for _, item := range vaultItems {
			item.VaultID = v.ID
			item.VaultTitle = v.Title
			if categoryLower != "" && strings.ToLower(item.Category) != categoryLower {
				continue
			}
			if targetHost != "" && !itemMatchesHost(item, targetHost) {
				continue
			}
			if queryLower != "" && !itemMatchesQuery(item, queryLower) {
				continue
			}
			items = append(items, item)
		}
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].Title != items[j].Title {
			return strings.ToLower(items[i].Title) < strings.ToLower(items[j].Title)
		}
		return items[i].ID < items[j].ID
	})
	if len(items) > limit {
		items = items[:limit]
		truncated = true
	}

	return SearchOutput{
		Connection: conn.Name,
		Vaults:     vaults,
		Items:      items,
		Truncated:  truncated,
		Next:       "Call onepassword_request_credential with connection, vault_id, item_id, and reason to request human approval before retrieving secrets.",
	}, nil
}

// RequestCredentialInput asks Zach to approve retrieving one specific item.
type RequestCredentialInput struct {
	Connection string `json:"connection,omitempty" jsonschema:"1Password connection name (optional when only one connection is shared with this client)"`
	VaultID    string `json:"vault_id" jsonschema:"1Password vault ID from onepassword_search"`
	ItemID     string `json:"item_id" jsonschema:"1Password item ID from onepassword_search"`
	Reason     string `json:"reason" jsonschema:"required human-readable explanation of why this login/credential is needed right now"`
	URL        string `json:"url,omitempty" jsonschema:"optional website or service URL you are logging into, shown to the reviewer"`
}

// RequestCredentialOutput reports the created review request (never secrets).
type RequestCredentialOutput struct {
	RequestID   string   `json:"request_id"`
	Status      string   `json:"status"`
	ApprovalURL string   `json:"approval_url,omitempty"`
	Connection  string   `json:"connection"`
	VaultID     string   `json:"vault_id"`
	VaultTitle  string   `json:"vault_title"`
	ItemID      string   `json:"item_id"`
	ItemTitle   string   `json:"item_title"`
	Category    string   `json:"category,omitempty"`
	Websites    []string `json:"websites,omitempty"`
	Next        string   `json:"next"`
}

// RequestCredential verifies the target item's metadata live against 1Password
// (never fetching secrets) and queues a human-reviewed approval request.
func (s *Service) RequestCredential(ctx context.Context, in RequestCredentialInput) (RequestCredentialOutput, error) {
	if s.approvals == nil {
		return RequestCredentialOutput{}, errors.New("mutation review is not configured; 1Password secret retrieval requires human approval")
	}
	vaultID := strings.TrimSpace(in.VaultID)
	itemID := strings.TrimSpace(in.ItemID)
	reason := strings.TrimSpace(in.Reason)
	if vaultID == "" || itemID == "" || reason == "" {
		return RequestCredentialOutput{}, errors.New("vault_id, item_id, and reason are required")
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	conn, err := s.resolveAllowedConnection(ctx, in.Connection)
	if err != nil {
		return RequestCredentialOutput{}, err
	}
	client, err := s.clientFactory(ctx, conn.ServiceAccountToken)
	if err != nil {
		return RequestCredentialOutput{}, errors.New(redactError(err, conn.ServiceAccountToken))
	}
	vaults, err := client.ListVaults(ctx)
	if err != nil {
		return RequestCredentialOutput{}, errors.New(redactError(err, conn.ServiceAccountToken))
	}
	var matchedVault *Vault
	for i := range vaults {
		if vaults[i].ID == vaultID {
			if !vaultAllowed(&conn, vaults[i]) {
				return RequestCredentialOutput{}, errors.New("vault is not allowed for this 1Password connection")
			}
			matchedVault = &vaults[i]
			break
		}
	}
	if matchedVault == nil {
		return RequestCredentialOutput{}, errors.New("vault not found on this 1Password connection")
	}

	// Verify the item exists via metadata-only ListItems so the reviewer sees
	// authoritative title/websites from 1Password without ever fetching secrets.
	items, err := client.ListItems(ctx, vaultID)
	if err != nil {
		return RequestCredentialOutput{}, errors.New(redactError(err, conn.ServiceAccountToken))
	}
	var matchedItem *ItemOverview
	for i := range items {
		if items[i].ID == itemID {
			matchedItem = &items[i]
			break
		}
	}
	if matchedItem == nil {
		return RequestCredentialOutput{}, errors.New("item not found in vault")
	}

	websites := make([]string, 0, len(matchedItem.Websites))
	for _, w := range matchedItem.Websites {
		if u := strings.TrimSpace(w.URL); u != "" {
			websites = append(websites, u)
		}
	}
	resp, err := s.approvals.ProposeOnePasswordCredential(ctx, mutations.OnePasswordCredentialProposal{
		Connection: conn.Name,
		VaultID:    matchedVault.ID,
		VaultTitle: matchedVault.Title,
		ItemID:     matchedItem.ID,
		ItemTitle:  matchedItem.Title,
		Category:   matchedItem.Category,
		Websites:   websites,
		TargetURL:  strings.TrimSpace(in.URL),
		Reason:     reason,
	})
	if err != nil {
		return RequestCredentialOutput{}, err
	}
	return RequestCredentialOutput{
		RequestID:   resp.RequestID,
		Status:      resp.Status,
		ApprovalURL: resp.ApprovalURL,
		Connection:  conn.Name,
		VaultID:     matchedVault.ID,
		VaultTitle:  matchedVault.Title,
		ItemID:      matchedItem.ID,
		ItemTitle:   matchedItem.Title,
		Category:    matchedItem.Category,
		Websites:    websites,
		Next:        fmt.Sprintf("Wait for approval at %s, then call onepassword_get_credential with request_id (one-time use within %s of approval).", resp.ApprovalURL, s.approvalTTL.Round(time.Second)),
	}, nil
}

// GetCredentialInput retrieves an explicitly approved 1Password item once.
type GetCredentialInput struct {
	RequestID string `json:"request_id" jsonschema:"request_id returned by onepassword_request_credential after human approval"`
}

// GetCredentialOutput delivers the ephemeral credential directly to the
// approved requester. It is never logged, stored in Postgres, or indexed, and
// all secrets live inside credential.credential_secret so PDW's transcript
// redaction masks them deterministically if echoed in conversation history.
type GetCredentialOutput struct {
	RequestID   string               `json:"request_id"`
	Status      string               `json:"status"`
	ApprovalURL string               `json:"approval_url,omitempty"`
	Message     string               `json:"message,omitempty"`
	Connection  string               `json:"connection,omitempty"`
	Credential  *DeliveredCredential `json:"credential,omitempty"`
}

// redactionPlaceholderWords mirrors credential_redaction's placeholder word
// list so base64 output can never accidentally skip transcript redaction.
var redactionPlaceholderWords = []string{
	"xxxx", "redacted", "example", "placeholder", "changeme", "your", "dummy",
}

// EncodeSecretBundle encodes b as base64 JSON guaranteed to satisfy PDW's
// existing Go and Python credential_redaction rules (key ends in "secret",
// >=8 chars, letter+digit, no whitespace, no placeholder substring).
func EncodeSecretBundle(b SecretBundle) (string, error) {
	b.Version = 1
	b.Pad = ""
	for attempt := range 32 {
		if attempt > 0 {
			b.Pad = strconv.Itoa(attempt)
		}
		raw, err := json.Marshal(b)
		if err != nil {
			return "", err
		}
		encoded := base64.StdEncoding.EncodeToString(raw)
		if !containsPlaceholderWord(encoded) {
			return encoded, nil
		}
	}
	return "", errors.New("failed to encode secret bundle safely")
}

// DecodeSecretBundle decodes a credential_secret produced by EncodeSecretBundle.
func DecodeSecretBundle(encoded string) (SecretBundle, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return SecretBundle{}, err
	}
	var b SecretBundle
	if err := json.Unmarshal(raw, &b); err != nil {
		return SecretBundle{}, err
	}
	return b, nil
}

func containsPlaceholderWord(s string) bool {
	lower := strings.ToLower(s)
	for _, word := range redactionPlaceholderWords {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}

// DeliverCredential converts a raw ItemCredential into a DeliveredCredential
// whose secrets are isolated inside the base64_json credential_secret field.
func DeliverCredential(cred ItemCredential) (*DeliveredCredential, error) {
	encoded, err := EncodeSecretBundle(SecretBundle{
		Version:  1,
		Password: cred.Password,
		OTPCode:  cred.OTPCode,
		Notes:    cred.Notes,
		Fields:   cred.Fields,
	})
	if err != nil {
		return nil, err
	}
	return &DeliveredCredential{
		ID:                       cred.ID,
		VaultID:                  cred.VaultID,
		VaultTitle:               cred.VaultTitle,
		Title:                    cred.Title,
		Category:                 cred.Category,
		Username:                 cred.Username,
		Websites:                 cred.Websites,
		Tags:                     cred.Tags,
		CredentialSecretEncoding: "base64_json",
		CredentialSecret:         encoded,
	}, nil
}

// GetCredential verifies explicit human approval, caller binding, and
// short-lived TTL, consumes the one-time approval, fetches the live item from
// 1Password, and returns it ephemerally without persisting or logging secrets.
func (s *Service) GetCredential(ctx context.Context, in GetCredentialInput) (GetCredentialOutput, error) {
	if s.approvals == nil {
		return GetCredentialOutput{}, errors.New("mutation review is not configured; 1Password secret retrieval requires human approval")
	}
	requestID := strings.TrimSpace(in.RequestID)
	if requestID == "" {
		return GetCredentialOutput{}, errors.New("request_id is required")
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	claimed, err := s.approvals.ClaimOnePasswordCredential(ctx, requestID, s.approvalTTL)
	if err != nil {
		if errors.Is(err, mutations.ErrOnePasswordStillPending) {
			return GetCredentialOutput{
				RequestID:   requestID,
				Status:      "pending_review",
				ApprovalURL: s.approvals.ReviewURL(requestID),
				Message:     "Still awaiting human approval. Ask Zach to approve the request, then call onepassword_get_credential again.",
			}, nil
		}
		return GetCredentialOutput{}, err
	}

	// Re-check connection access at retrieval time: disabling/removing the
	// connection or revoking client/vault access blocks secret retrieval even
	// if an approval was already granted.
	conn, err := s.resolveAllowedConnection(ctx, claimed.Connection)
	if err != nil {
		_ = s.approvals.ReleaseOnePasswordCredential(ctx, claimed, "1Password connection unavailable or access revoked")
		return GetCredentialOutput{}, err
	}
	client, err := s.clientFactory(ctx, conn.ServiceAccountToken)
	if err != nil {
		redacted := redactError(err, conn.ServiceAccountToken)
		_ = s.approvals.ReleaseOnePasswordCredential(ctx, claimed, redacted)
		return GetCredentialOutput{}, errors.New(redacted)
	}
	if len(conn.AllowedVaults) > 0 {
		vaults, vErr := client.ListVaults(ctx)
		if vErr != nil {
			redacted := redactError(vErr, conn.ServiceAccountToken)
			_ = s.approvals.ReleaseOnePasswordCredential(ctx, claimed, redacted)
			return GetCredentialOutput{}, errors.New(redacted)
		}
		vaultOK := false
		for _, v := range vaults {
			if v.ID == claimed.VaultID && vaultAllowed(&conn, v) {
				vaultOK = true
				break
			}
		}
		if !vaultOK {
			_ = s.approvals.ReleaseOnePasswordCredential(ctx, claimed, "vault is no longer allowed for this 1Password connection")
			return GetCredentialOutput{}, errors.New("vault is no longer allowed for this 1Password connection")
		}
	}

	cred, err := client.GetItem(ctx, claimed.VaultID, claimed.ItemID)
	if err != nil {
		redacted := redactError(err, conn.ServiceAccountToken)
		_ = s.approvals.ReleaseOnePasswordCredential(ctx, claimed, redacted)
		return GetCredentialOutput{}, errors.New(redacted)
	}
	if cred.VaultTitle == "" {
		cred.VaultTitle = claimed.VaultTitle
	}
	delivered, err := DeliverCredential(cred)
	if err != nil {
		_ = s.approvals.ReleaseOnePasswordCredential(ctx, claimed, "failed to encode retrieved credential")
		return GetCredentialOutput{}, errors.New("failed to encode retrieved credential")
	}
	if err := s.approvals.CompleteOnePasswordCredential(ctx, claimed); err != nil {
		return GetCredentialOutput{}, errors.New("failed to record credential retrieval receipt; retry or submit a new request")
	}
	return GetCredentialOutput{
		RequestID:  claimed.RequestID,
		Status:     "retrieved",
		Connection: conn.Name,
		Credential: delivered,
	}, nil
}

func extractHost(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.TrimPrefix(strings.ToLower(u.Hostname()), "www.")
}

func hostsMatch(itemHost, targetHost string) bool {
	if itemHost == "" || targetHost == "" {
		return false
	}
	return itemHost == targetHost ||
		strings.HasSuffix(itemHost, "."+targetHost) ||
		strings.HasSuffix(targetHost, "."+itemHost)
}

func itemMatchesHost(item ItemOverview, targetHost string) bool {
	for _, w := range item.Websites {
		if hostsMatch(extractHost(w.URL), targetHost) {
			return true
		}
	}
	return false
}

func itemMatchesQuery(item ItemOverview, queryLower string) bool {
	if strings.Contains(strings.ToLower(item.Title), queryLower) {
		return true
	}
	if strings.Contains(strings.ToLower(item.VaultTitle), queryLower) {
		return true
	}
	for _, w := range item.Websites {
		if strings.Contains(strings.ToLower(w.URL), queryLower) {
			return true
		}
	}
	for _, tag := range item.Tags {
		if strings.Contains(strings.ToLower(tag), queryLower) {
			return true
		}
	}
	return false
}
