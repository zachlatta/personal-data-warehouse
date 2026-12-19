package onepassword

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	op "github.com/1password/onepassword-sdk-go"
	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

type memoryStore struct {
	mu      sync.Mutex
	records map[string]record
}

func newMemoryStore() *memoryStore {
	return &memoryStore{records: map[string]record{}}
}

func (m *memoryStore) List(_ context.Context) ([]record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]record, 0, len(m.records))
	for _, r := range m.records {
		if !r.Deleted {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memoryStore) Update(_ context.Context, id string, fn func(*record) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.records[id]
	if !ok {
		c = record{Name: id}
	}
	beforeConfig, _ := json.Marshal(c.configuration())
	if err := fn(&c); err != nil {
		return err
	}
	afterConfig, _ := json.Marshal(c.configuration())
	if !ok || !bytes.Equal(beforeConfig, afterConfig) {
		c.Version++
	}
	m.records[id] = c
	return nil
}

type fakeVaultClient struct {
	vaults      []Vault
	items       map[string][]ItemOverview
	credentials map[string]ItemCredential
	listErr     error
	getErr      error
	getCalls    int
}

func (f *fakeVaultClient) ListVaults(_ context.Context) ([]Vault, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return append([]Vault(nil), f.vaults...), nil
}

func (f *fakeVaultClient) ListItems(_ context.Context, vaultID string) ([]ItemOverview, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return append([]ItemOverview(nil), f.items[vaultID]...), nil
}

func (f *fakeVaultClient) GetItem(_ context.Context, vaultID, itemID string) (ItemCredential, error) {
	f.getCalls++
	if f.getErr != nil {
		return ItemCredential{}, f.getErr
	}
	cred, ok := f.credentials[vaultID+"/"+itemID]
	if !ok {
		return ItemCredential{}, errors.New("item not found")
	}
	return cred, nil
}

type fakeApprovalRecord struct {
	proposal     mutations.OnePasswordCredentialProposal
	status       string
	requestedBy  string
	tokenID      string
	approvedBy   string
	approvedAt   time.Time
	receipt      map[string]any
	releaseError string
}

type fakeApprovalGate struct {
	mu      sync.Mutex
	now     func() time.Time
	records map[string]*fakeApprovalRecord
	seq     int
}

func newFakeApprovalGate(now func() time.Time) *fakeApprovalGate {
	return &fakeApprovalGate{now: now, records: map[string]*fakeApprovalRecord{}}
}

func (g *fakeApprovalGate) ProposeOnePasswordCredential(ctx context.Context, p mutations.OnePasswordCredentialProposal) (mutations.ProposalResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.seq++
	id := "req-" + string(rune('0'+g.seq))
	var tokenID string
	if pr, ok := pdwauth.PrincipalFromContext(ctx); ok {
		tokenID = pr.TokenID
	}
	g.records[id] = &fakeApprovalRecord{
		proposal:    p,
		status:      "pending_review",
		requestedBy: pdwauth.ClientNameFromContext(ctx),
		tokenID:     tokenID,
	}
	return mutations.ProposalResponse{
		RequestID:   id,
		MutationIDs: []string{"mut-" + id},
		ApprovalURL: g.ReviewURL(id),
		Status:      "pending_review",
		Revision:    1,
	}, nil
}

func (g *fakeApprovalGate) approve(id, actor string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if rec, ok := g.records[id]; ok {
		rec.status = "approved"
		rec.approvedBy = actor
		rec.approvedAt = g.now().UTC()
	}
}

func (g *fakeApprovalGate) reject(id string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if rec, ok := g.records[id]; ok {
		rec.status = "rejected"
	}
}

func (g *fakeApprovalGate) ClaimOnePasswordCredential(ctx context.Context, requestID string, ttl time.Duration) (mutations.ClaimedOnePasswordCredential, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	rec, ok := g.records[requestID]
	if !ok {
		return mutations.ClaimedOnePasswordCredential{}, mutations.ErrNotFound
	}
	var callerTokenID string
	if pr, ok := pdwauth.PrincipalFromContext(ctx); ok {
		callerTokenID = pr.TokenID
	}
	callerClient := pdwauth.ClientNameFromContext(ctx)
	if callerTokenID != rec.tokenID {
		return mutations.ClaimedOnePasswordCredential{}, mutations.ErrOnePasswordCallerMismatch
	}
	if rec.tokenID == "" && rec.requestedBy != "" && callerClient != rec.requestedBy {
		return mutations.ClaimedOnePasswordCredential{}, mutations.ErrOnePasswordCallerMismatch
	}
	switch rec.status {
	case "pending_review":
		return mutations.ClaimedOnePasswordCredential{}, mutations.ErrOnePasswordStillPending
	case "succeeded":
		return mutations.ClaimedOnePasswordCredential{}, mutations.ErrOnePasswordAlreadyConsumed
	case "executing":
		return mutations.ClaimedOnePasswordCredential{}, mutations.ErrOnePasswordInFlight
	case "approved":
	default:
		return mutations.ClaimedOnePasswordCredential{}, mutations.ErrOnePasswordNotApproved
	}
	if rec.approvedBy == "" || strings.HasPrefix(rec.approvedBy, mutations.PolicyActorPrefix) {
		return mutations.ClaimedOnePasswordCredential{}, mutations.ErrOnePasswordNotApproved
	}
	if ttl > 0 && g.now().UTC().Sub(rec.approvedAt) > ttl {
		rec.status = "failed_terminal"
		return mutations.ClaimedOnePasswordCredential{}, mutations.ErrOnePasswordApprovalExpired
	}
	rec.status = "executing"
	return mutations.ClaimedOnePasswordCredential{
		RequestID:  requestID,
		MutationID: "mut-" + requestID,
		Connection: rec.proposal.Connection,
		VaultID:    rec.proposal.VaultID,
		VaultTitle: rec.proposal.VaultTitle,
		ItemID:     rec.proposal.ItemID,
		ItemTitle:  rec.proposal.ItemTitle,
		ApprovedBy: rec.approvedBy,
		ApprovedAt: rec.approvedAt,
	}, nil
}

func (g *fakeApprovalGate) CompleteOnePasswordCredential(ctx context.Context, claimed mutations.ClaimedOnePasswordCredential) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	rec := g.records[claimed.RequestID]
	rec.status = "succeeded"
	rec.receipt = map[string]any{
		"retrieved_by": pdwauth.ClientNameFromContext(ctx),
		"vault_id":     claimed.VaultID,
		"item_id":      claimed.ItemID,
	}
	return nil
}

func (g *fakeApprovalGate) ReleaseOnePasswordCredential(_ context.Context, claimed mutations.ClaimedOnePasswordCredential, reason string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	rec := g.records[claimed.RequestID]
	if rec.status == "executing" {
		rec.status = "approved"
		rec.releaseError = reason
	}
	return nil
}

func (g *fakeApprovalGate) ReviewURL(requestID string) string {
	return "https://pdw.example.test/mutation-review/requests/" + requestID
}

func ctxWithClient(client, tokenID string) context.Context {
	return pdwauth.WithPrincipal(context.Background(), pdwauth.Principal{
		Scope:      pdwauth.ScopeAgent,
		TokenID:    tokenID,
		ClientName: client,
	})
}

func TestSearchReturnsMetadataOnlyAndNeverCallsGetItem(t *testing.T) {
	store := newMemoryStore()
	_ = store.Update(context.Background(), "personal", func(c *record) error {
		c.ServiceAccountToken = "ops_test_secret_token"
		c.Enabled = true
		c.Clients = []string{"codex"}
		c.AllowedVaults = []string{"Personal"}
		return nil
	})
	fake := &fakeVaultClient{
		vaults: []Vault{
			{ID: "v1", Title: "Personal", ActiveItemCount: 2},
			{ID: "v2", Title: "PrivateFinance", ActiveItemCount: 1},
		},
		items: map[string][]ItemOverview{
			"v1": {
				{ID: "i1", VaultID: "v1", Title: "Example Portal", Category: "Login", Websites: []Website{{URL: "https://portal.example.com"}}},
				{ID: "i2", VaultID: "v1", Title: "GitHub", Category: "Login", Websites: []Website{{URL: "https://github.com"}}},
			},
			"v2": {
				{ID: "i3", VaultID: "v2", Title: "Bank Login", Category: "Login", Websites: []Website{{URL: "https://bank.example"}}},
			},
		},
	}
	svc := New(store, newFakeApprovalGate(time.Now), Options{
		ClientFactory: func(_ context.Context, _ string) (VaultClient, error) { return fake, nil },
	})

	// Disallowed client sees no tools and cannot search.
	otherCtx := ctxWithClient("other", "tok-other")
	if tools, err := svc.Tools(otherCtx); err != nil || len(tools) != 0 {
		t.Fatalf("disallowed client got tools=%v err=%v", tools, err)
	}
	if _, err := svc.SearchItems(otherCtx, SearchInput{}); err == nil {
		t.Fatal("expected error for disallowed client")
	}

	// Allowed client sees 3 tools, all with LogOutput() == false.
	codexCtx := ctxWithClient("codex", "tok-codex")
	tools, err := svc.Tools(codexCtx)
	if err != nil || len(tools) != 3 {
		t.Fatalf("allowed client got %d tools err=%v", len(tools), err)
	}
	for _, tl := range tools {
		policy, ok := tl.(interface{ LogOutput() bool })
		if !ok || policy.LogOutput() {
			t.Fatalf("tool %s must suppress output logging", tl.Name())
		}
	}

	// URL match filters by subdomain and respects AllowedVaults.
	res, err := svc.SearchItems(codexCtx, SearchInput{URL: "https://app.portal.example.com/login"})
	if err != nil {
		t.Fatalf("SearchItems: %v", err)
	}
	if len(res.Vaults) != 1 || res.Vaults[0].Title != "Personal" {
		t.Fatalf("allowed_vaults filter failed: %+v", res.Vaults)
	}
	if len(res.Items) != 1 || res.Items[0].ID != "i1" || res.Items[0].Title != "Example Portal" {
		t.Fatalf("expected Example Portal match, got %+v", res.Items)
	}
	if fake.getCalls != 0 {
		t.Fatalf("SearchItems must never call GetItem, called %d times", fake.getCalls)
	}
}

func TestApprovalGatedCredentialRetrievalLifecycle(t *testing.T) {
	now := time.Date(2026, 12, 18, 22, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	store := newMemoryStore()
	_ = store.Update(context.Background(), "personal", func(c *record) error {
		c.ServiceAccountToken = "ops_test_secret_token"
		c.Enabled = true
		c.Clients = []string{"codex"}
		return nil
	})
	fake := &fakeVaultClient{
		vaults: []Vault{{ID: "v1", Title: "Personal", ActiveItemCount: 1}},
		items: map[string][]ItemOverview{
			"v1": {{ID: "i1", VaultID: "v1", Title: "Example Portal", Category: "Login", Websites: []Website{{URL: "https://portal.example.com"}}}},
		},
		credentials: map[string]ItemCredential{
			"v1/i1": {
				ID:       "i1",
				VaultID:  "v1",
				Title:    "Example Portal",
				Category: "Login",
				Username: "user@example.com",
				Password: "super-secret-password",
				OTPCode:  "123456",
			},
		},
	}
	gate := newFakeApprovalGate(clock)
	svc := New(store, gate, Options{
		ClientFactory: func(_ context.Context, _ string) (VaultClient, error) { return fake, nil },
		ApprovalTTL:   10 * time.Minute,
		Now:           clock,
	})

	codexCtx := ctxWithClient("codex", "tok-1")
	otherCtx := ctxWithClient("codex", "tok-2")

	// 1. Request credential: verifies live metadata, never calls GetItem.
	reqOut, err := svc.RequestCredential(codexCtx, RequestCredentialInput{
		VaultID: "v1",
		ItemID:  "i1",
		Reason:  "Log into the example portal to check status",
		URL:     "https://portal.example.com/login",
	})
	if err != nil {
		t.Fatalf("RequestCredential: %v", err)
	}
	if reqOut.Status != "pending_review" || reqOut.ItemTitle != "Example Portal" || reqOut.VaultTitle != "Personal" {
		t.Fatalf("unexpected request output: %+v", reqOut)
	}
	if fake.getCalls != 0 {
		t.Fatalf("RequestCredential must not call GetItem")
	}

	// 2. Unapproved retrieval returns pending_review and never fetches secret.
	pending, err := svc.GetCredential(codexCtx, GetCredentialInput{RequestID: reqOut.RequestID})
	if err != nil {
		t.Fatalf("GetCredential pending: %v", err)
	}
	if pending.Status != "pending_review" || pending.Credential != nil || fake.getCalls != 0 {
		t.Fatalf("pending retrieval leaked or fetched: %+v calls=%d", pending, fake.getCalls)
	}

	// 3. Policy auto-approval is rejected even if injected.
	gate.approve(reqOut.RequestID, "policy:auto@1")
	if _, err := svc.GetCredential(codexCtx, GetCredentialInput{RequestID: reqOut.RequestID}); !errors.Is(err, mutations.ErrOnePasswordNotApproved) {
		t.Fatalf("expected ErrOnePasswordNotApproved for policy actor, got %v", err)
	}
	if fake.getCalls != 0 {
		t.Fatalf("policy-approved call must not call GetItem")
	}

	// 4. Explicit human approval: wrong token cannot hijack it.
	gate.approve(reqOut.RequestID, "app:ios")
	if _, err := svc.GetCredential(otherCtx, GetCredentialInput{RequestID: reqOut.RequestID}); !errors.Is(err, mutations.ErrOnePasswordCallerMismatch) {
		t.Fatalf("expected ErrOnePasswordCallerMismatch, got %v", err)
	}
	if fake.getCalls != 0 {
		t.Fatalf("hijack attempt must not call GetItem")
	}

	// 5. Transient GetItem failure releases claim so requester can retry, and redacts token.
	fake.getErr = errors.New("upstream error using ops_test_secret_token")
	_, err = svc.GetCredential(codexCtx, GetCredentialInput{RequestID: reqOut.RequestID})
	if err == nil || strings.Contains(err.Error(), "ops_test_secret_token") {
		t.Fatalf("expected redacted error, got %v", err)
	}
	fake.getErr = nil

	// 6. Approved requester retrieves credential once.
	got, err := svc.GetCredential(codexCtx, GetCredentialInput{RequestID: reqOut.RequestID})
	if err != nil {
		t.Fatalf("GetCredential approved: %v", err)
	}
	if got.Status != "retrieved" || got.Credential == nil || got.Credential.Username != "user@example.com" || got.Credential.CredentialSecretEncoding != "base64_json" {
		t.Fatalf("unexpected credential output: %+v", got)
	}
	bundle, err := DecodeSecretBundle(got.Credential.CredentialSecret)
	if err != nil {
		t.Fatalf("DecodeSecretBundle: %v", err)
	}
	if bundle.Password != "super-secret-password" || bundle.OTPCode != "123456" {
		t.Fatalf("unexpected secret bundle: %+v", bundle)
	}
	// Verify raw JSON response does not contain unencoded secrets outside credential_secret.
	gotJSON, _ := json.Marshal(got)
	if strings.Contains(string(gotJSON), "super-secret-password") || strings.Contains(string(gotJSON), "123456") {
		t.Fatalf("response exposed plaintext secret outside credential_secret: %s", gotJSON)
	}

	// Verify stored receipt contains NO secret.
	receiptRaw, _ := json.Marshal(gate.records[reqOut.RequestID].receipt)
	if strings.Contains(string(receiptRaw), "super-secret-password") || strings.Contains(string(receiptRaw), "123456") {
		t.Fatalf("receipt leaked secret: %s", receiptRaw)
	}

	// 7. Replay is refused (strictly one-time use).
	if _, err := svc.GetCredential(codexCtx, GetCredentialInput{RequestID: reqOut.RequestID}); !errors.Is(err, mutations.ErrOnePasswordAlreadyConsumed) {
		t.Fatalf("expected ErrOnePasswordAlreadyConsumed on replay, got %v", err)
	}

	// 8. Expired approval is refused without calling GetItem.
	req2, err := svc.RequestCredential(codexCtx, RequestCredentialInput{VaultID: "v1", ItemID: "i1", Reason: "Second check"})
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	gate.approve(req2.RequestID, "app:web")
	now = now.Add(11 * time.Minute)
	callsBefore := fake.getCalls
	if _, err := svc.GetCredential(codexCtx, GetCredentialInput{RequestID: req2.RequestID}); !errors.Is(err, mutations.ErrOnePasswordApprovalExpired) {
		t.Fatalf("expected ErrOnePasswordApprovalExpired, got %v", err)
	}
	if fake.getCalls != callsBefore {
		t.Fatalf("expired approval must not call GetItem")
	}

	// 9. Rejected request is refused.
	req3, err := svc.RequestCredential(codexCtx, RequestCredentialInput{VaultID: "v1", ItemID: "i1", Reason: "Third check"})
	if err != nil {
		t.Fatalf("third request: %v", err)
	}
	gate.reject(req3.RequestID)
	if _, err := svc.GetCredential(codexCtx, GetCredentialInput{RequestID: req3.RequestID}); !errors.Is(err, mutations.ErrOnePasswordNotApproved) {
		t.Fatalf("expected ErrOnePasswordNotApproved, got %v", err)
	}
}

func TestAdminHTTPRequiresRootAndNeverReturnsToken(t *testing.T) {
	store := newMemoryStore()
	fake := &fakeVaultClient{
		vaults: []Vault{{ID: "v1", Title: "Personal", ActiveItemCount: 3}},
	}
	svc := New(store, newFakeApprovalGate(time.Now), Options{
		ClientFactory: func(_ context.Context, _ string) (VaultClient, error) { return fake, nil },
	})
	authSvc := pdwauth.NewService([]byte("master-secret-for-test"), time.Now)
	mux := http.NewServeMux()
	svc.Register(mux, authSvc.RequireStaticBearer())

	// Non-root principal (e.g. full/agent) is rejected by RequireRoot.
	req := httptest.NewRequest(http.MethodGet, APIPath, nil)
	req = req.WithContext(pdwauth.WithPrincipal(req.Context(), pdwauth.Principal{Scope: pdwauth.ScopeFull, ClientName: "codex"}))
	rec := httptest.NewRecorder()
	pdwauth.RequireRoot(http.HandlerFunc(svc.connections)).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for ScopeFull, got %d", rec.Code)
	}

	// Root creates a connection.
	createBody := `{"name":"personal","service_account_token":"ops_super_secret_token","allowed_vaults":["Personal"],"clients":["codex"]}`
	req = httptest.NewRequest(http.MethodPost, APIPath, strings.NewReader(createBody))
	req.Header.Set("Authorization", "Bearer web:master-secret-for-test")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create failed: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "ops_super_secret_token") {
		t.Fatalf("create response leaked token: %s", rec.Body.String())
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected Cache-Control: no-store, got %q", rec.Header().Get("Cache-Control"))
	}

	// Test connection verifies vaults and updates status.
	req = httptest.NewRequest(http.MethodPost, APIPath+"/personal/test", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer web:master-secret-for-test")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("test failed: %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"Personal"`) || strings.Contains(rec.Body.String(), "ops_super_secret_token") {
		t.Fatalf("unexpected test response: %s", rec.Body.String())
	}

	// Failed test redacts token from error.
	fake.listErr = errors.New("auth rejected for ops_super_secret_token")
	req = httptest.NewRequest(http.MethodPost, APIPath+"/personal/test", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer web:master-secret-for-test")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on test failure, got %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "ops_super_secret_token") {
		t.Fatalf("error response leaked token: %s", rec.Body.String())
	}
}

func TestItemToCredentialNeverLeaksRawTOTPSeed(t *testing.T) {
	code := "654321"
	errMsg := "failed to compute"
	item := op.Item{
		ID:       "i1",
		VaultID:  "v1",
		Title:    "Portal",
		Category: op.ItemCategoryLogin,
		Fields: []op.ItemField{
			{ID: "username", Title: "username", FieldType: op.ItemFieldTypeText, Value: "alice@example.com"},
			{ID: "password", Title: "password", FieldType: op.ItemFieldTypeConcealed, Value: "pw-123"},
			{
				ID:        "totp_ok",
				Title:     "one-time password",
				FieldType: op.ItemFieldTypeTOTP,
				Value:     "otpauth://totp/Portal?secret=SUPERSECRETSEED",
				Details:   ptr(op.NewItemFieldDetailsTypeVariantOTP(&op.OTPFieldDetails{Code: &code})),
			},
			{
				ID:        "totp_err",
				Title:     "broken otp",
				FieldType: op.ItemFieldTypeTOTP,
				Value:     "otpauth://totp/Broken?secret=ANOTHERSECRETSEED",
				Details:   ptr(op.NewItemFieldDetailsTypeVariantOTP(&op.OTPFieldDetails{ErrorMessage: &errMsg})),
			},
		},
	}
	cred := itemToCredential(item)
	if cred.Username != "alice@example.com" || cred.Password != "pw-123" || cred.OTPCode != "654321" {
		t.Fatalf("unexpected cred: %+v", cred)
	}
	raw, _ := json.Marshal(cred)
	if strings.Contains(string(raw), "SUPERSECRETSEED") || strings.Contains(string(raw), "ANOTHERSECRETSEED") {
		t.Fatalf("itemToCredential leaked raw TOTP seed: %s", raw)
	}
}

func TestSealUnsealEncryptionAndAAD(t *testing.T) {
	box1 := newCipher("secret-one")
	box2 := newCipher("secret-two")
	sealed, err := seal(box1, "personal", []byte(`{"token":"ops_abc"}`))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if strings.Contains(sealed, "ops_abc") {
		t.Fatal("plaintext appeared in ciphertext")
	}
	plain, err := unseal(box1, "personal", sealed)
	if err != nil || string(plain) != `{"token":"ops_abc"}` {
		t.Fatalf("unseal: %q err=%v", plain, err)
	}
	if _, err := unseal(box2, "personal", sealed); err == nil {
		t.Fatal("wrong key must not unseal")
	}
	if _, err := unseal(box1, "other", sealed); err == nil {
		t.Fatal("wrong connection name AAD must not unseal")
	}
}

func ptr[T any](v T) *T { return &v }
