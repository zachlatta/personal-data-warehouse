package accesstokens

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// The token service is the grant store the review sign-in uses.
var _ pdwauth.ReviewGrants = (*Service)(nil)

func TestReviewGrants(t *testing.T) {
	svc, c := newTestService(t)
	testReviewGrants(t, svc, c)
}

func TestPostgresStoreKeepsReviewGrants(t *testing.T) {
	svc, _, c := postgresService(t)
	testReviewGrants(t, svc, c)
}

func testReviewGrants(t *testing.T, svc *Service, c *clock) {
	ctx := context.Background()
	// A run's own ids: the Postgres tests share one database.
	run := fmt.Sprint(time.Now().UnixNano())
	create := func(t *testing.T, name string) string {
		t.Helper()
		id := "review-" + name + "-" + run
		end, err := svc.CreateReviewGrant(ctx, pdwauth.ReviewGrant{ID: id, ClientName: "example-page", SignedInAt: c.Now(), RefreshHash: "first"})
		if err != nil || !end.Equal(c.Now().Add(pdwauth.ReviewGrantLifetime)) {
			t.Fatalf("create: %v, end %v", err, end)
		}
		return id
	}
	ended := func(t *testing.T, id, why string) {
		t.Helper()
		if reason := rejectedBecause(t, svc.CheckReviewGrant(ctx, id)); !strings.Contains(reason, why) {
			t.Fatalf("reason = %q, want %q", reason, why)
		}
	}

	t.Run("each refresh token renews once", func(t *testing.T) {
		id := create(t, "rotate")
		end, err := svc.RotateReviewGrant(ctx, id, "first", "second")
		if err != nil || !end.Equal(c.Now().Add(pdwauth.ReviewGrantLifetime)) {
			t.Fatalf("rotate: %v, end %v", err, end)
		}
		if reason := rejectedBecause(t, errOf(svc.RotateReviewGrant(ctx, id, "first", "third"))); !strings.Contains(reason, "already used") {
			t.Fatalf("reason = %q", reason)
		}
		ended(t, id, "revoked")
		if errOf(svc.RotateReviewGrant(ctx, id, "second", "third")) == nil {
			t.Fatal("the newest refresh token outlived the end of its grant")
		}
	})

	t.Run("a code opens one grant", func(t *testing.T) {
		id := create(t, "code")
		again := pdwauth.ReviewGrant{ID: id, ClientName: "example-page", SignedInAt: c.Now(), RefreshHash: "other"}
		if reason := rejectedBecause(t, errOf(svc.CreateReviewGrant(ctx, again))); !strings.Contains(reason, "already used") {
			t.Fatalf("reason = %q", reason)
		}
		ended(t, id, "revoked")
	})

	t.Run("of refreshes at once one wins", func(t *testing.T) {
		id := create(t, "race")
		var wg sync.WaitGroup
		var mu sync.Mutex
		won := 0
		for i := range 8 {
			wg.Go(func() {
				if errOf(svc.RotateReviewGrant(ctx, id, "first", fmt.Sprint("next-", i))) == nil {
					mu.Lock()
					won++
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		if won != 1 {
			t.Fatalf("%d refreshes won", won)
		}
		ended(t, id, "revoked")
	})

	t.Run("it is no connector grant, nor the reverse", func(t *testing.T) {
		id := create(t, "kind")
		if err := svc.CheckOAuthGrant(ctx, id); !errors.Is(err, pdwauth.ErrUnknownToken) {
			t.Fatalf("a review grant answered a connector: %v", err)
		}
		connector, err := svc.CreateOAuthGrant(ctx, "example-connector")
		if err != nil {
			t.Fatal(err)
		}
		for name, err := range map[string]error{
			"check":  svc.CheckReviewGrant(ctx, connector),
			"use":    svc.UseReviewGrant(ctx, connector),
			"rotate": errOf(svc.RotateReviewGrant(ctx, connector, "", "next")),
		} {
			if !errors.Is(err, pdwauth.ErrUnknownToken) {
				t.Errorf("%s: a connector grant answered the review sign-in: %v", name, err)
			}
		}
		if err := svc.CheckOAuthGrant(ctx, connector); err != nil {
			t.Fatalf("the connector grant was harmed: %v", err)
		}
	})

	t.Run("only use keeps it alive, and never past its hard end", func(t *testing.T) {
		used, looked := create(t, "used"), create(t, "looked")
		signedIn := c.Now()
		for range 2 {
			c.Advance(20 * 24 * time.Hour)
			if err := svc.UseReviewGrant(ctx, used); err != nil {
				t.Fatal(err)
			}
			_ = svc.CheckReviewGrant(ctx, looked)
		}
		ended(t, looked, "idle_expired")
		if errOf(svc.RotateReviewGrant(ctx, looked, "first", "second")) == nil {
			t.Fatal("an idle grant was renewed")
		}
		for c.Now().Before(signedIn.Add(pdwauth.ReviewGrantLifetime - 11*24*time.Hour)) {
			c.Advance(10 * 24 * time.Hour)
			if err := svc.UseReviewGrant(ctx, used); err != nil {
				t.Fatal(err)
			}
		}
		c.Advance(11 * 24 * time.Hour)
		ended(t, used, "expired")
		if errOf(svc.RotateReviewGrant(ctx, used, "first", "second")) == nil {
			t.Fatal("a grant was renewed after its hard end")
		}
	})
}

func errOf(_ time.Time, err error) error { return err }
