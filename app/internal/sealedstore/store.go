// Package sealedstore keeps one kind of owner-managed connection in a private
// table, AES-GCM sealed under the PDW app secret. MCP servers and 1Password
// accounts are both stored through it.
package sealedstore

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// Record is a connection as it is sealed.
type Record[R any] interface {
	*R
	// SetName names a connection that has no row yet.
	SetName(string)
	// Configuration is the optimistic-lock surface edited by administrators.
	// Everything else is runtime state: persisting it must not bump the
	// version, which would invalidate an administrator's loaded page.
	Configuration() any
	Removed() bool
	Revision() (version *int64, updatedAt *time.Time)
	// Plain are the values of Spec.PlainColumns, stored in plain text beside
	// the sealed payload so SQL can read them. The first is the status.
	Plain() []any
}

// Spec says what differs between two kinds of connection.
type Spec struct {
	// Table is the logical id in the warehouse catalog.
	Table string
	// KeyLabel is mixed into the sealing key. Changing it makes every stored
	// row unreadable.
	KeyLabel      string
	UpdateTimeout time.Duration
	// PlainColumns are "name definition". They are added here as well as by
	// the Python ensure path, because the app deploys before that path runs.
	PlainColumns []string
}

// Store serializes all changes to a connection under its row lock.
type Store[R any, P Record[R]] struct {
	// Schema and Relation are the catalog's; a test points them at its own.
	Schema, Relation string
	// DB is the pool, for sibling stores to share (pgpool.AppPoolBudget).
	DB          *sql.DB
	spec        Spec
	mu          sync.Mutex
	initialized bool
	// boxes[0] seals; every box opens, so a row sealed under a previous
	// master secret still reads during a rotation window.
	boxes boxes
}

// New keeps connections sealed under secret. previous are master secrets
// being rotated out: rows sealed under them still open, and
// ResealUnderCurrentSecret moves them to secret.
func New[R any, P Record[R]](db *sql.DB, spec Spec, secret string, previous ...string) (*Store[R, P], error) {
	if db == nil {
		return nil, errors.New("credential store requires a database pool")
	}
	if secret == "" {
		return nil, errors.New("credential encryption requires the PDW app secret")
	}
	return &Store[R, P]{
		DB: db, spec: spec, boxes: newBoxes(spec.KeyLabel, secret, previous...),
		Schema: warehouse.SchemaOf(spec.Table), Relation: warehouse.SQLRelation(spec.Table),
	}, nil
}

type boxes []cipher.AEAD

func newBoxes(label, secret string, previous ...string) boxes {
	all := boxes{newCipher(label, secret)}
	for _, p := range previous {
		if p != "" && p != secret {
			all = append(all, newCipher(label, p))
		}
	}
	return all
}

func newCipher(label, secret string) cipher.AEAD {
	key := sha256.Sum256([]byte(label + "\x00" + secret))
	block, _ := aes.NewCipher(key[:])
	box, _ := cipher.NewGCM(block)
	return box
}

// seal binds the ciphertext to id, so it cannot be moved to another row.
func (b boxes) seal(id string, raw []byte) (string, error) {
	nonce := make([]byte, b[0].NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return base64.RawStdEncoding.EncodeToString(b[0].Seal(nonce, nonce, raw, []byte(id))), nil
}

// open unseals with the current box, then the previous ones, and reports
// whether the current box was the one that opened it.
func (b boxes) open(id, encoded string) (raw []byte, current bool, err error) {
	sealed, err := base64.RawStdEncoding.DecodeString(encoded)
	if err != nil || len(sealed) < b[0].NonceSize() {
		return nil, false, errors.New("invalid encrypted connection")
	}
	for i, box := range b {
		nonce, body := sealed[:box.NonceSize()], sealed[box.NonceSize():]
		if raw, err = box.Open(nil, nonce, body, []byte(id)); err == nil {
			return raw, i == 0, nil
		}
	}
	return nil, false, err
}

// ResealUnderCurrentSecret rewrites every connection still sealed under a
// previous master secret, so the previous secret can be dropped. It returns
// how many it rewrote.
func (s *Store[R, P]) ResealUnderCurrentSecret(ctx context.Context) (int, error) {
	if len(s.boxes) < 2 {
		return 0, nil
	}
	return s.rewriteStale(ctx, `payload <> ''`)
}

// BackfillPlainStatus fills the plain status of rows last written before that
// column existed. Removed and disabled connections are never polled, so nothing
// else rewrites them, and marts_ops.mcp_connection_health listed a connection
// removed long ago as an unknown one. It returns how many it rewrote.
func (s *Store[R, P]) BackfillPlainStatus(ctx context.Context) (int, error) {
	return s.rewriteStale(ctx, `payload <> '' AND status = ''`)
}

// rewriteStale passes the rows matching where through update, which rewrites
// the ones sealed under a previous secret or whose plain status is out of date.
func (s *Store[R, P]) rewriteStale(ctx context.Context, where string) (int, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	var listed []byte
	if err := s.DB.QueryRowContext(ctx, `SELECT coalesce(json_agg(name ORDER BY name), '[]') FROM `+s.Relation+` WHERE `+where).Scan(&listed); err != nil {
		return 0, err
	}
	var names []string
	if err := json.Unmarshal(listed, &names); err != nil {
		return 0, err
	}
	rewritten := 0
	for _, name := range names {
		changed, err := s.update(ctx, name, func(*R) error { return nil })
		if err != nil {
			return rewritten, fmt.Errorf("rewrite %s: %w", name, err)
		}
		if changed {
			rewritten++
		}
	}
	return rewritten, nil
}

func (s *Store[R, P]) ensure(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.initialized {
		return nil
	}
	_, err := s.DB.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS `+warehouse.QuoteIdent(s.Schema)+`; `+
		`CREATE TABLE IF NOT EXISTS `+s.Relation+` (name text PRIMARY KEY, payload text NOT NULL DEFAULT '', updated_at timestamptz NOT NULL DEFAULT now()); `+
		`ALTER TABLE `+s.Relation+` ADD COLUMN IF NOT EXISTS `+strings.Join(s.spec.PlainColumns, `, ADD COLUMN IF NOT EXISTS `)+`; `+
		`REVOKE ALL ON `+s.Relation+` FROM PUBLIC`)
	s.initialized = err == nil
	return err
}

// List returns every connection that has not been removed.
func (s *Store[R, P]) List(ctx context.Context) ([]R, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT name,payload FROM `+s.Relation+` WHERE payload <> '' ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	result := []R{}
	for rows.Next() {
		var id, payload string
		if err := rows.Scan(&id, &payload); err != nil {
			return nil, err
		}
		raw, _, err := s.boxes.open(id, payload)
		if err != nil {
			return nil, err
		}
		var c R
		if err := json.Unmarshal(raw, &c); err != nil {
			return nil, err
		}
		if !P(&c).Removed() {
			result = append(result, c)
		}
	}
	return result, rows.Err()
}

// Update runs fn on the connection under its row lock. Nothing is written when
// fn returns an error.
func (s *Store[R, P]) Update(ctx context.Context, id string, fn func(*R) error) error {
	_, err := s.update(ctx, id, fn)
	return err
}

// update writes the connection back if fn changed it, it is still sealed under
// a previous secret, or its plain status is out of date, and reports whether
// it did.
func (s *Store[R, P]) update(ctx context.Context, id string, fn func(*R) error) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, s.spec.UpdateTimeout)
	defer cancel()
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, `INSERT INTO `+s.Relation+` (name) VALUES ($1) ON CONFLICT DO NOTHING`, id); err != nil {
		return false, err
	}
	var payload, storedStatus string
	if err = tx.QueryRowContext(ctx, `SELECT payload,status FROM `+s.Relation+` WHERE name=$1 FOR UPDATE`, id).Scan(&payload, &storedStatus); err != nil {
		return false, err
	}
	var stored []byte
	sealedCurrent := true
	if payload != "" {
		if stored, sealedCurrent, err = s.boxes.open(id, payload); err != nil {
			return false, err
		}
	}
	c, raw, err := apply[R, P](id, stored, fn)
	if err != nil {
		return false, err
	}
	plain := P(&c).Plain()
	if raw == nil && sealedCurrent && storedStatus == plain[0] {
		return false, tx.Commit()
	}
	if raw == nil {
		raw = stored
	}
	if payload, err = s.boxes.seal(id, raw); err != nil {
		return false, err
	}
	set := `payload=$2,updated_at=now()`
	for i, column := range s.spec.PlainColumns {
		name, _, _ := strings.Cut(column, " ")
		set += fmt.Sprintf(",%s=$%d", name, i+3)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE `+s.Relation+` SET `+set+` WHERE name=$1`, append([]any{id, payload}, plain...)...); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// apply runs fn on the stored record, or a new one when stored is nil, and
// returns what to store: nil when fn changed nothing.
func apply[R any, P Record[R]](id string, stored []byte, fn func(*R) error) (c R, raw []byte, err error) {
	P(&c).SetName(id)
	if stored != nil {
		if err = json.Unmarshal(stored, &c); err != nil {
			return c, nil, err
		}
	}
	snapshot := func() (all, configuration []byte, err error) {
		if all, err = json.Marshal(c); err == nil {
			configuration, err = json.Marshal(P(&c).Configuration())
		}
		return all, configuration, err
	}
	before, beforeConfig, err := snapshot()
	if err != nil {
		return c, nil, err
	}
	if err = fn(&c); err != nil {
		return c, nil, err
	}
	after, afterConfig, err := snapshot()
	if err != nil || stored != nil && bytes.Equal(before, after) {
		return c, nil, err
	}
	version, updatedAt := P(&c).Revision()
	if stored == nil || !bytes.Equal(beforeConfig, afterConfig) {
		*version++
	}
	*updatedAt = time.Now().UTC()
	raw, err = json.Marshal(c)
	return c, raw, err
}

// Memory keeps connections in this process, unsealed, for tests.
type Memory[R any, P Record[R]] struct {
	mu   sync.Mutex
	rows map[string][]byte
}

// List returns every connection that has not been removed.
func (m *Memory[R, P]) List(context.Context) ([]R, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []R{}
	for _, raw := range m.rows {
		var c R
		if err := json.Unmarshal(raw, &c); err != nil {
			return nil, err
		}
		if !P(&c).Removed() {
			out = append(out, c)
		}
	}
	return out, nil
}

// Update runs fn on the connection and keeps the result unless fn fails.
func (m *Memory[R, P]) Update(_ context.Context, id string, fn func(*R) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, raw, err := apply[R, P](id, m.rows[id], fn)
	if raw != nil && err == nil {
		if m.rows == nil {
			m.rows = map[string][]byte{}
		}
		m.rows[id] = raw
	}
	return err
}
