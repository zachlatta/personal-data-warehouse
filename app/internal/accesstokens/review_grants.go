package accesstokens

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// Review grants (auth/review_signin.go) are rows beside the connector grants,
// kind oauth and scope review. A connector grant has no use for its secret
// column; a review grant keeps the hash of its one current refresh token there,
// so replacing the token is one row update every process sees.

// ErrSecretReplaced is ReplaceSecret's answer to a secret that is no longer the
// token's.
var ErrSecretReplaced = errors.New("the secret was replaced before")

const reviewSignInAgain = "; sign in again"

// CreateReviewGrant implements pdwauth.ReviewGrants.
func (s *Service) CreateReviewGrant(ctx context.Context, grant pdwauth.ReviewGrant) (time.Time, error) {
	if s.grantsDown != nil {
		return time.Time{}, s.grantsDown
	}
	now := s.now().UTC()
	token := Token{
		ID: grant.ID, Kind: KindOAuth, Scope: pdwauth.ScopeOAuthReview, ClientName: grant.ClientName,
		Label: "review sign-in", CreatedBy: "oauth", CreatedAt: now, LastUsedAt: now,
		IdleTimeout: pdwauth.ReviewGrantIdleTimeout, ExpiresAt: grant.SignedInAt.UTC().Add(pdwauth.ReviewGrantLifetime),
	}
	created, err := s.store.InsertNew(ctx, token, grant.RefreshHash)
	if err != nil {
		return time.Time{}, err
	}
	if !created {
		if err := s.store.Revoke(ctx, grant.ID, now); err != nil {
			return time.Time{}, err
		}
		s.logger.WarnContext(ctx, "review sign-in code used twice; its grant is ended", "token_id", grant.ID)
		return time.Time{}, &pdwauth.TokenRejectedError{Reason: "authorization code already used" + reviewSignInAgain}
	}
	s.logger.InfoContext(ctx, "review grant created", "token_id", grant.ID, "client", grant.ClientName, "expires_at", token.ExpiresAt)
	return token.ExpiresAt, nil
}

// RotateReviewGrant implements pdwauth.ReviewGrants.
func (s *Service) RotateReviewGrant(ctx context.Context, id, presentedHash, nextHash string) (time.Time, error) {
	if s.grantsDown != nil {
		return time.Time{}, s.grantsDown
	}
	now := s.now().UTC()
	var hardEnd time.Time
	err := s.store.ReplaceSecret(ctx, id, presentedHash, nextHash, now, func(token Token) error {
		hardEnd = token.ExpiresAt
		return reviewGrantStanding(token, now)
	})
	switch {
	case errors.Is(err, ErrNotFound):
		return time.Time{}, pdwauth.ErrUnknownToken
	case errors.Is(err, ErrSecretReplaced):
		s.logger.WarnContext(ctx, "review refresh token used twice; its grant is ended", "token_id", id)
		return time.Time{}, &pdwauth.TokenRejectedError{Reason: "refresh token already used" + reviewSignInAgain}
	case err != nil:
		return time.Time{}, err
	}
	return hardEnd, nil
}

// UseReviewGrant implements pdwauth.ReviewGrants.
func (s *Service) UseReviewGrant(ctx context.Context, id string) error {
	token, err := s.liveReviewGrant(ctx, id)
	if err != nil {
		return err
	}
	if now := s.now().UTC(); now.Sub(token.LastUsedAt) >= touchEvery {
		if err := s.store.Touch(ctx, id, now); err != nil {
			s.logger.WarnContext(ctx, "review grant last_used_at update failed", "token_id", id, "error", err)
		}
	}
	return nil
}

// CheckReviewGrant implements pdwauth.ReviewGrants.
func (s *Service) CheckReviewGrant(ctx context.Context, id string) error {
	_, err := s.liveReviewGrant(ctx, id)
	return err
}

// liveReviewGrant reads the row every time: a revoke in any process counts on
// the next request.
func (s *Service) liveReviewGrant(ctx context.Context, id string) (Token, error) {
	if s.grantsDown != nil {
		return Token{}, s.grantsDown
	}
	token, _, err := s.store.Get(ctx, id)
	if errors.Is(err, ErrNotFound) {
		return Token{}, pdwauth.ErrUnknownToken
	}
	if err != nil {
		return Token{}, err
	}
	return token, reviewGrantStanding(token, s.now().UTC())
}

func reviewGrantStanding(token Token, now time.Time) error {
	if token.Kind != KindOAuth || token.Scope != pdwauth.ScopeOAuthReview {
		return pdwauth.ErrUnknownToken
	}
	if status := token.Status(now); status != StatusActive {
		return &pdwauth.TokenRejectedError{Reason: fmt.Sprintf("review grant %s is %s%s", token.ID, status, reviewSignInAgain)}
	}
	return nil
}

func (m *MemoryStore) InsertNew(_ context.Context, token Token, hash string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.rows[token.ID]; exists {
		return false, nil
	}
	m.rows[token.ID] = memoryRow{token: token, hash: hash}
	return true, nil
}

func (m *MemoryStore) ReplaceSecret(_ context.Context, id, oldHash, newHash string, at time.Time, check func(Token) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[id]
	if !ok {
		return ErrNotFound
	}
	if err := check(row.token); err != nil {
		return err
	}
	if row.hash != oldHash {
		row.token.RevokedAt = at
		m.rows[id] = row
		return ErrSecretReplaced
	}
	row.hash, row.token.LastUsedAt = newHash, at
	m.rows[id] = row
	return nil
}

func (s *PostgresStore) InsertNew(ctx context.Context, token Token, hash string) (bool, error) {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return false, err
	}
	defer cancel()
	result, err := execInsertToken(ctx, s.db, token, hash, " ON CONFLICT (id) DO NOTHING")
	if err != nil {
		return false, err
	}
	rows, err := result.RowsAffected()
	return rows == 1, err
}

// ReplaceSecret holds the row's lock across the check and the update, so of
// concurrent calls with one secret the first replaces it and the next finds it
// replaced.
func (s *PostgresStore) ReplaceSecret(ctx context.Context, id, oldHash, newHash string, at time.Time, check func(Token) error) error {
	ctx, cancel, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	token, hash, err := scanToken(tx.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT `+tokenColumns+` FROM @app_access_tokens WHERE id = $1 FOR UPDATE`), id))
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if err := check(token); err != nil {
		return err
	}
	if hash != oldHash {
		if _, err := tx.ExecContext(ctx, warehouse.ExpandRelations(`UPDATE @app_access_tokens SET revoked_at = $2, updated_at = $2 WHERE id = $1`), id, at.UTC()); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		return ErrSecretReplaced
	}
	if _, err := tx.ExecContext(ctx, warehouse.ExpandRelations(`UPDATE @app_access_tokens SET secret_sha256 = $2, last_used_at = $3, updated_at = $3 WHERE id = $1`), id, newHash, at.UTC()); err != nil {
		return err
	}
	return tx.Commit()
}
