// Package onepassword connects owner-managed 1Password Service Accounts to PDW.
// Service Account tokens are AES-GCM encrypted under PDW_SECRET_TOKEN in the
// private catalogued table (denied to pdw_query). Agents can discover item
// metadata (titles, vaults, URLs) for shared connections, while actual secret
// retrieval is strictly gated behind explicit human approval in Mutation Review,
// bound to the requesting caller, short-lived, one-time use, and never stored
// or logged by PDW.
package onepassword

import (
	"context"
	"database/sql"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/sealedstore"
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

func (c *record) SetName(name string) { c.Name = name }
func (c *record) Removed() bool       { return c.Deleted }
func (c *record) Revision() (*int64, *time.Time) {
	return &c.Version, &c.UpdatedAt
}

// Configuration leaves out health check snapshots (Status, LastError, Vaults,
// LastCheckedAt), which are runtime state.
func (c *record) Configuration() any {
	return struct {
		Name, ServiceAccountToken    string
		Enabled, AllClients, Deleted bool
		Clients, AllowedVaults       []string
	}{c.Name, c.ServiceAccountToken, c.Enabled, c.AllClients, c.Deleted, c.Clients, c.AllowedVaults}
}

// Plain says deleted or disabled for a connection that is, whatever its last
// runtime status was.
func (c *record) Plain() []any {
	status := c.Status
	switch {
	case c.Deleted:
		status = "deleted"
	case !c.Enabled:
		status = "disabled"
	}
	return []any{status, c.LastError}
}

// Store serializes all changes to a 1Password connection record.
type Store interface {
	List(context.Context) ([]record, error)
	Update(context.Context, string, func(*record) error) error
}

// PostgresStore keeps connections in the private onepassword_connections table.
type PostgresStore = sealedstore.Store[record, *record]

// NewPostgresStore seals under secret; previous are master secrets being
// rotated out. db is another store's pool, so both stay within
// pgpool.AppPoolBudget.
func NewPostgresStore(db *sql.DB, secret string, previous ...string) (*PostgresStore, error) {
	return sealedstore.New[record](db, sealedstore.Spec{
		Table: "onepassword_connections", KeyLabel: "pdw/onepassword-connections/v1", UpdateTimeout: 30 * time.Second,
		PlainColumns: []string{"status text NOT NULL DEFAULT ''", "last_error text NOT NULL DEFAULT ''"},
	}, secret, previous...)
}
