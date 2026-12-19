// Package onepassword connects owner-managed 1Password Service Accounts to PDW.
// Service Account tokens are AES-GCM encrypted under PDW_SECRET_TOKEN in the
// private catalogued table (denied to pdw_query). Agents can discover item
// metadata (titles, vaults, URLs) for shared connections, while actual secret
// retrieval is strictly gated behind explicit human approval in Mutation Review,
// bound to the requesting caller, short-lived, one-time use, and never stored
// or logged by PDW.
package onepassword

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
	"sync"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// Vault is non-secret 1Password vault metadata.
type Vault struct {
	ID              string `json:"id"`
	Title           string `json:"title"`
	Description     string `json:"description,omitempty"`
	ActiveItemCount uint32 `json:"active_item_count"`
}

// Website is a website entry attached to a 1Password item.
type Website struct {
	URL   string `json:"url"`
	Label string `json:"label,omitempty"`
}

// ItemOverview is non-secret item metadata returned by item discovery.
// It never contains passwords, OTP secrets, or concealed fields.
type ItemOverview struct {
	ID         string    `json:"item_id"`
	VaultID    string    `json:"vault_id"`
	VaultTitle string    `json:"vault_title,omitempty"`
	Title      string    `json:"title"`
	Category   string    `json:"category"`
	Websites   []Website `json:"websites,omitempty"`
	Tags       []string  `json:"tags,omitempty"`
	UpdatedAt  time.Time `json:"updated_at,omitempty"`
}

// CredentialField is one field of a retrieved 1Password item.
type CredentialField struct {
	ID      string `json:"id,omitempty"`
	Title   string `json:"title"`
	Section string `json:"section,omitempty"`
	Type    string `json:"type"`
	Value   string `json:"value"`
}

// ItemCredential is the raw item fetched live from 1Password by VaultClient.
// It is never serialized directly into tool responses, Postgres, or logs;
// GetCredential wraps all secret values into DeliveredCredential's
// credential_secret envelope so PDW's transcript redaction boundary masks
// every secret deterministically.
type ItemCredential struct {
	ID         string            `json:"item_id"`
	VaultID    string            `json:"vault_id"`
	VaultTitle string            `json:"vault_title,omitempty"`
	Title      string            `json:"title"`
	Category   string            `json:"category"`
	Username   string            `json:"username,omitempty"`
	Password   string            `json:"password,omitempty"`
	OTPCode    string            `json:"otp_code,omitempty"`
	Notes      string            `json:"notes,omitempty"`
	Websites   []Website         `json:"websites,omitempty"`
	Tags       []string          `json:"tags,omitempty"`
	Fields     []CredentialField `json:"fields,omitempty"`
}

// SecretBundle is the JSON object base64-encoded inside
// DeliveredCredential.CredentialSecret. Grouping every secret (password,
// short OTP codes, multi-line notes, and custom/concealed fields) into a
// single non-whitespace base64 string under the "credential_secret" key
// ensures PDW's existing Go and Python transcript redactors mask 100% of
// retrieved secrets before conversation storage, timeline, or search.
type SecretBundle struct {
	Version  int               `json:"v"`
	Password string            `json:"password,omitempty"`
	OTPCode  string            `json:"otp_code,omitempty"`
	Notes    string            `json:"notes,omitempty"`
	Fields   []CredentialField `json:"fields,omitempty"`
	Pad      string            `json:"pad,omitempty"`
}

// DeliveredCredential is the ephemeral credential payload returned by
// onepassword_get_credential. Non-secret metadata stays readable; all secrets
// live exclusively inside CredentialSecret (base64-encoded JSON SecretBundle).
type DeliveredCredential struct {
	ID                       string    `json:"item_id"`
	VaultID                  string    `json:"vault_id"`
	VaultTitle               string    `json:"vault_title,omitempty"`
	Title                    string    `json:"title"`
	Category                 string    `json:"category"`
	Username                 string    `json:"username,omitempty"`
	Websites                 []Website `json:"websites,omitempty"`
	Tags                     []string  `json:"tags,omitempty"`
	CredentialSecretEncoding string    `json:"credential_secret_encoding"`
	CredentialSecret         string    `json:"credential_secret"`
}

type record struct {
	Name                string
	ServiceAccountToken string
	AllowedVaults       []string
	Enabled             bool
	AllClients          bool
	Clients             []string
	Deleted             bool
	Version             int64
	Status              string
	LastError           string
	Vaults              []Vault
	LastCheckedAt       time.Time
	UpdatedAt           time.Time
}

// configuration is the optimistic-lock surface edited by administrators.
// Health check snapshots (Status, LastError, Vaults, LastCheckedAt) do not
// bump Version so a background or concurrent test does not invalidate an
// administrator's open form.
func (c record) configuration() any {
	return struct {
		Name, ServiceAccountToken    string
		Enabled, AllClients, Deleted bool
		Clients, AllowedVaults       []string
	}{c.Name, c.ServiceAccountToken, c.Enabled, c.AllClients, c.Deleted, c.Clients, c.AllowedVaults}
}

// Store serializes all changes to a 1Password connection record.
type Store interface {
	List(context.Context) ([]record, error)
	Update(context.Context, string, func(*record) error) error
}

// PostgresStore keeps 1Password connections AES-GCM sealed under PDW_SECRET_TOKEN.
type PostgresStore struct {
	mu          sync.Mutex
	initialized bool
	schema      string
	relation    string
	db          *sql.DB
	ownsDB      bool
	boxes       []cipher.AEAD
}

// NewPostgresStore opens a dedicated pool for private.onepassword_connections.
func NewPostgresStore(databaseURL, secret string, previous ...string) (*PostgresStore, error) {
	if secret == "" {
		return nil, errors.New("1Password credential encryption requires the PDW app secret")
	}
	db, err := pgpool.Open(databaseURL, pgpool.PoolMCPProxy)
	if err != nil {
		return nil, err
	}
	s, err := NewPostgresStoreWithDB(db, secret, previous...)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	s.ownsDB = true
	return s, nil
}

// NewPostgresStoreWithDB reuses an existing bounded pool so sibling connection
// stores stay within pgpool.AppPoolBudget.
func NewPostgresStoreWithDB(db *sql.DB, secret string, previous ...string) (*PostgresStore, error) {
	if db == nil {
		return nil, errors.New("1Password store requires a database pool")
	}
	if secret == "" {
		return nil, errors.New("1Password credential encryption requires the PDW app secret")
	}
	boxes := []cipher.AEAD{newCipher(secret)}
	for _, p := range previous {
		if p != "" && p != secret {
			boxes = append(boxes, newCipher(p))
		}
	}
	return &PostgresStore{
		db:       db,
		boxes:    boxes,
		schema:   warehouse.SchemaOf("onepassword_connections"),
		relation: warehouse.SQLRelation("onepassword_connections"),
	}, nil
}

func (s *PostgresStore) Close() error {
	if s.ownsDB && s.db != nil {
		return s.db.Close()
	}
	return nil
}

func plainStatus(c record) string {
	switch {
	case c.Deleted:
		return "deleted"
	case !c.Enabled:
		return "disabled"
	}
	return c.Status
}

func newCipher(secret string) cipher.AEAD {
	key := sha256.Sum256([]byte("pdw/onepassword-connections/v1\x00" + secret))
	block, _ := aes.NewCipher(key[:])
	box, _ := cipher.NewGCM(block)
	return box
}

func seal(box cipher.AEAD, id string, raw []byte) (string, error) {
	nonce := make([]byte, box.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return base64.RawStdEncoding.EncodeToString(box.Seal(nonce, nonce, raw, []byte(id))), nil
}

func unseal(box cipher.AEAD, id, encoded string) ([]byte, error) {
	raw, err := base64.RawStdEncoding.DecodeString(encoded)
	if err != nil || len(raw) < box.NonceSize() {
		return nil, errors.New("invalid encrypted 1Password connection")
	}
	return box.Open(nil, raw[:box.NonceSize()], raw[box.NonceSize():], []byte(id))
}

func (s *PostgresStore) open(id, encoded string) ([]byte, bool, error) {
	var err error
	for i, box := range s.boxes {
		var raw []byte
		if raw, err = unseal(box, id, encoded); err == nil {
			return raw, i == 0, nil
		}
	}
	return nil, false, err
}

// ResealUnderCurrentSecret rewrites every connection still sealed under a
// previous master secret so the old secret can be dropped.
func (s *PostgresStore) ResealUnderCurrentSecret(ctx context.Context) (int, error) {
	if len(s.boxes) < 2 {
		return 0, nil
	}
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT name FROM `+s.relation+` WHERE payload <> '' ORDER BY name`)
	if err != nil {
		return 0, err
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return 0, err
		}
		names = append(names, name)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	resealed := 0
	for _, name := range names {
		changed := false
		if err := s.update(ctx, name, func(*record) error { return nil }, &changed); err != nil {
			return resealed, fmt.Errorf("reseal %s: %w", name, err)
		}
		if changed {
			resealed++
		}
	}
	return resealed, nil
}

func (s *PostgresStore) ensure(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.initialized {
		return nil
	}
	_, err := s.db.ExecContext(ctx,
		`CREATE SCHEMA IF NOT EXISTS `+warehouse.QuoteIdent(s.schema)+`; `+
			`CREATE TABLE IF NOT EXISTS `+s.relation+` (`+
			`name text PRIMARY KEY, `+
			`payload text NOT NULL DEFAULT '', `+
			`updated_at timestamptz NOT NULL DEFAULT now(), `+
			`status text NOT NULL DEFAULT '', `+
			`last_error text NOT NULL DEFAULT ''); `+
			`REVOKE ALL ON `+s.relation+` FROM PUBLIC`)
	if err == nil {
		s.initialized = true
	}
	return err
}

func (s *PostgresStore) List(ctx context.Context) ([]record, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT name, payload FROM `+s.relation+` ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	result := []record{}
	for rows.Next() {
		var id, payload string
		if err := rows.Scan(&id, &payload); err != nil {
			return nil, err
		}
		if payload == "" {
			continue
		}
		raw, _, err := s.open(id, payload)
		if err != nil {
			return nil, err
		}
		var c record
		if err := json.Unmarshal(raw, &c); err != nil {
			return nil, err
		}
		if !c.Deleted {
			result = append(result, c)
		}
	}
	return result, rows.Err()
}

func (s *PostgresStore) Update(ctx context.Context, id string, fn func(*record) error) error {
	return s.update(ctx, id, fn, nil)
}

func (s *PostgresStore) update(ctx context.Context, id string, fn func(*record) error, written *bool) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := s.ensure(ctx); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, `INSERT INTO `+s.relation+` (name) VALUES ($1) ON CONFLICT DO NOTHING`, id); err != nil {
		return err
	}
	var payload string
	if err = tx.QueryRowContext(ctx, `SELECT payload FROM `+s.relation+` WHERE name=$1 FOR UPDATE`, id).Scan(&payload); err != nil {
		return err
	}
	c := record{Name: id}
	sealedCurrent := true
	if payload != "" {
		raw, current, err := s.open(id, payload)
		sealedCurrent = current
		if err != nil {
			return err
		}
		if err = json.Unmarshal(raw, &c); err != nil {
			return err
		}
	}
	before, err := json.Marshal(c)
	if err != nil {
		return err
	}
	beforeConfig, err := json.Marshal(c.configuration())
	if err != nil {
		return err
	}
	if err = fn(&c); err != nil {
		return err
	}
	after, err := json.Marshal(c)
	if err != nil {
		return err
	}
	unchanged := bytes.Equal(before, after) && payload != ""
	if unchanged && sealedCurrent {
		return tx.Commit()
	}
	afterConfig, err := json.Marshal(c.configuration())
	if err != nil {
		return err
	}
	if payload == "" || !bytes.Equal(beforeConfig, afterConfig) {
		c.Version++
	}
	if !unchanged {
		c.UpdatedAt = time.Now().UTC()
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	payload, err = seal(s.boxes[0], id, raw)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE `+s.relation+` SET payload=$2, updated_at=now(), status=$3, last_error=$4 WHERE name=$1`, id, payload, plainStatus(c), c.LastError); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if written != nil {
		*written = true
	}
	return nil
}
