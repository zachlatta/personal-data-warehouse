package accesstokens

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// postgresService opens a real Postgres when PDW_TEST_POSTGRES_URL points at a
// throwaway database, and skips otherwise: every other test here runs against
// the memory store, so without this the SQL that production runs is untested.
func postgresService(t *testing.T) (*Service, *PostgresStore, *clock) {
	t.Helper()
	url := strings.TrimSpace(os.Getenv("PDW_TEST_POSTGRES_URL"))
	if url == "" {
		t.Skip("PDW_TEST_POSTGRES_URL is not set")
	}
	store, err := NewPostgresStore(url, 30*time.Second)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	c := &clock{now: time.Now().UTC().Truncate(time.Microsecond)}
	return NewService(store, c.Now, nil), store, c
}

func TestPostgresStoreRoundTripsTheTokenLifecycle(t *testing.T) {
	svc, store, c := postgresService(t)
	ctx := context.Background()
	feed := mustIssue(t, svc, IssueRequest{ClientName: "feed-consumer", Scope: pdwauth.Scope("feed:voice-memos")})
	for i := 0; i < 2; i++ {
		c.Advance(time.Second)
		if err := svc.RecordFeedUse(ctx, feed.Token.ID); err != nil {
			t.Fatal(err)
		}
	}
	used, _, err := store.Get(ctx, feed.Token.ID)
	if err != nil || used.RequestCount != 2 || !used.LastUsedAt.Equal(c.Now()) {
		t.Fatalf("feed usage: %+v %v", used, err)
	}
	var updated time.Time
	if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT updated_at FROM @app_access_tokens WHERE id=$1`), feed.Token.ID).Scan(&updated); err != nil {
		t.Fatal(err)
	}
	if !updated.Equal(feed.Token.CreatedAt) {
		t.Fatal("per-poll usage touched indexed updated_at, preventing HOT updates")
	}
	busy := mustIssue(t, svc, IssueRequest{ClientName: "pg-busy", Label: "integration", IdleTimeout: 2 * time.Hour, CreatedBy: "test"})
	idle := mustIssue(t, svc, IssueRequest{ClientName: "pg-idle", IdleTimeout: 2 * time.Hour})
	bounded := mustIssue(t, svc, IssueRequest{ClientName: "pg-bounded", TTL: 3 * time.Hour})

	got, hash, err := store.Get(ctx, busy.Token.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Label != "integration" || got.IdleTimeout != 2*time.Hour || !got.ExpiresAt.IsZero() || !got.RevokedAt.IsZero() || got.Scope != pdwauth.ScopeFull {
		t.Fatalf("round trip = %+v", got)
	}
	if strings.Contains(busy.Secret, hash) || len(hash) != 64 {
		t.Fatalf("stored hash looks wrong: %q", hash)
	}
	if b, _, _ := store.Get(ctx, bounded.Token.ID); !b.ExpiresAt.Equal(bounded.Token.ExpiresAt) {
		t.Fatalf("expires_at = %v, want %v", b.ExpiresAt, bounded.Token.ExpiresAt)
	}

	for i := 0; i < 3; i++ {
		c.Advance(time.Hour)
		if _, err := authenticate(svc, busy.Secret); err != nil {
			t.Fatalf("busy hour %d: %v", i, err)
		}
	}
	if _, err := authenticate(svc, idle.Secret); err == nil {
		t.Fatal("idle token survived 3h unused against a 2h idle limit")
	}
	if _, err := authenticate(svc, bounded.Secret); err == nil {
		t.Fatal("bounded token survived its 3h ttl")
	}
	if got, _, _ := store.Get(ctx, busy.Token.ID); !got.LastUsedAt.Equal(c.Now()) {
		t.Fatalf("last_used_at = %v, want %v", got.LastUsedAt, c.Now())
	}

	if err := svc.Revoke(ctx, busy.Token.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := authenticate(svc, busy.Secret); err == nil {
		t.Fatal("revoked token authenticated")
	}
	if err := svc.Revoke(ctx, "nonexistent00000"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("revoke unknown: %v", err)
	}

	tokens, err := svc.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	for _, tok := range tokens {
		seen[tok.ID] = tok.Status(c.Now())
	}
	if seen[busy.Token.ID] != StatusRevoked || seen[idle.Token.ID] != StatusIdleExpired || seen[bounded.Token.ID] != StatusExpired {
		t.Fatalf("statuses = %v", seen)
	}
}

func TestPostgresStoreRedeemsABootstrapCodeExactlyOnce(t *testing.T) {
	svc, store, c := postgresService(t)
	ctx := context.Background()
	code, err := svc.CreateBootstrap(ctx, BootstrapRequest{ClientName: "pg-cowork", CreatedBy: "claude", TokenTTL: 2 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var winners []Issued
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if issued, err := svc.Redeem(ctx, code.Code); err == nil {
				mu.Lock()
				winners = append(winners, issued)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(winners) != 1 {
		t.Fatalf("%d concurrent redemptions succeeded, want 1", len(winners))
	}
	issued := winners[0]
	row, _, err := store.Get(ctx, code.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.RedeemedTokenID != issued.Token.ID || row.RedeemedAt.IsZero() {
		t.Fatalf("code row = %+v", row)
	}
	p, err := authenticate(svc, issued.Secret)
	if err != nil || p.Scope != pdwauth.ScopeAgent {
		t.Fatalf("agent token: %+v %v", p, err)
	}
	c.Advance(2*time.Hour + time.Second)
	if _, err := authenticate(svc, issued.Secret); err == nil {
		t.Fatal("agent token outlived its ttl")
	}
}

func TestPostgresStoreKeepsOAuthGrants(t *testing.T) {
	svc, store, c := postgresService(t)
	ctx := context.Background()
	id, err := svc.CreateOAuthGrant(ctx, "pg-connector")
	if err != nil {
		t.Fatal(err)
	}
	legacy := "pglegacy" + strings.ToLower(id[:8])
	for i := 0; i < 2; i++ {
		if err := svc.EnsureOAuthGrant(ctx, legacy, "pg-connector"); err != nil {
			t.Fatalf("ensure %d: %v", i, err)
		}
	}
	got, _, err := store.Get(ctx, id)
	if err != nil || got.Kind != KindOAuth || got.Scope != pdwauth.ScopeOAuthQuery || got.IdleTimeout != OAuthGrantIdleTimeout {
		t.Fatalf("round trip = %+v, %v", got, err)
	}
	c.Advance(2 * time.Minute)
	if err := svc.CheckOAuthGrant(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := svc.Revoke(ctx, legacy); err != nil {
		t.Fatal(err)
	}
	if err := svc.CheckOAuthGrant(ctx, legacy); err == nil {
		t.Fatal("revoked grant accepted")
	}
}

// The delegated issuer against the SQL production runs: the live-child cap
// holds under concurrent mints, the columns round-trip, narrowing the issuer
// reaches a live child, and revoking the issuer revokes every child row.
func TestPostgresStoreEnforcesTheIssuersChildLimits(t *testing.T) {
	svc, store, c := postgresService(t)
	ctx := context.Background()
	issued := mustIssue(t, svc, IssueRequest{ClientName: "pg-issuer", Scope: pdwauth.ScopeIssuer, TTL: 48 * time.Hour, AllowedPrincipals: []string{"workflow:pg-heating"}})
	issuer := pdwauth.Principal{Scope: pdwauth.ScopeIssuer, TokenID: issued.Token.ID, ClientName: "rotom"}
	req := ChildRequest{Name: "intelligence-run-pg", TTL: time.Hour, IdleTimeout: 30 * time.Minute, ParentPrincipal: "workflow:pg-heating",
		Labels: map[string]string{"run_id": "r1", "workflow_id": "pg-heating", "host": "h1"}}

	var wg sync.WaitGroup
	var mu sync.Mutex
	minted, capped := 0, 0
	var first Issued
	for i := 0; i < MaxLiveChildren+20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			child, err := svc.IssueChild(ctx, issuer, req)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				minted++
				if first.Secret == "" {
					first = child
				}
			case errors.Is(err, ErrChildCap):
				capped++
			default:
				t.Errorf("mint: %v", err)
			}
		}()
	}
	wg.Wait()
	if minted != MaxLiveChildren || capped != 20 {
		t.Fatalf("minted %d, capped %d; want %d and 20", minted, capped, MaxLiveChildren)
	}

	got, _, err := store.Get(ctx, first.Token.ID)
	if err != nil || got.ParentTokenID != issued.Token.ID || got.Principal != "workflow:pg-heating" || got.Labels["host"] != "h1" || got.Scope != pdwauth.ScopeAgent {
		t.Fatalf("child round trip = %+v %v", got, err)
	}
	parent, _, err := store.Get(ctx, issued.Token.ID)
	if err != nil || len(parent.AllowedPrincipals) != 1 || parent.AllowedPrincipals[0] != "workflow:pg-heating" {
		t.Fatalf("issuer round trip = %+v %v", parent, err)
	}
	children, err := svc.ListChildren(ctx, issued.Token.ID)
	if err != nil || len(children) != MaxLiveChildren {
		t.Fatalf("listed %d children: %v", len(children), err)
	}
	p, err := authenticate(svc, first.Secret)
	if err != nil || p.ParentPrincipal != "workflow:pg-heating" {
		t.Fatalf("child principal = %+v %v", p, err)
	}
	if _, err := svc.SetAllowedPrincipals(ctx, issued.Token.ID, nil); err != nil {
		t.Fatal(err)
	}
	if p, err := authenticate(svc, first.Secret); err != nil || p.ParentPrincipal != "" {
		t.Fatalf("after narrowing = %+v %v", p, err)
	}

	// Children that idled out free their slots in the SQL count too.
	c.Advance(31 * time.Minute)
	if _, err := svc.IssueChild(ctx, issuer, ChildRequest{Name: req.Name, Labels: req.Labels}); err != nil {
		t.Fatalf("mint after the others idled out: %v", err)
	}

	// An empty id names no token: the cascade must not read every ordinary
	// token's empty parent_token_id as "a child of this one".
	if err := svc.Revoke(ctx, " "); !errors.Is(err, ErrNotFound) {
		t.Fatalf("revoke of an empty id = %v, want ErrNotFound", err)
	}
	if p, err := authenticate(svc, issued.Secret); err != nil || p.Scope != pdwauth.ScopeIssuer {
		t.Fatalf("an empty-id revoke reached the issuer: %+v %v", p, err)
	}

	if err := svc.Revoke(ctx, issued.Token.ID); err != nil {
		t.Fatal(err)
	}
	var unrevoked int
	if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(
		`SELECT count(*) FROM @app_access_tokens WHERE parent_token_id = $1 AND revoked_at = '1970-01-01 00:00:00+00'::timestamptz`),
		issued.Token.ID).Scan(&unrevoked); err != nil {
		t.Fatal(err)
	}
	if unrevoked != 0 {
		t.Fatalf("%d children outlived the issuer's revoke", unrevoked)
	}
	if _, err := svc.IssueChild(ctx, issuer, req); !errors.Is(err, ErrIssuerInactive) {
		t.Fatalf("a revoked issuer minted: %v", err)
	}
}
