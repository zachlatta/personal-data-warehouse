// Package mcpproxy connects owner-managed remote MCP servers to PDW. Upstream
// credentials are separate from PDW credentials and never reach downstream clients.
package mcpproxy

import (
	"context"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/sealedstore"
	"golang.org/x/oauth2"
)

type pendingAuth struct {
	State    string
	Browser  string
	Verifier string
	Expires  time.Time
	// Phone flows only: the app cannot set the browser cookie itself, so it
	// opens a one-time start link that sets it and forwards to AuthURL, and
	// the callback returns to the app instead of the web page.
	AuthURL string
	Handoff string
	Return  string
	// Loopback flows finish by pasting the redirect into the authenticated
	// API, which stands in for the browser cookie as the flow's binding.
	Loopback bool
}
type record struct {
	Generation string
	Name       string
	URL        string
	Enabled    bool
	AllClients bool
	Clients    []string
	// Loopback redirects OAuth to loopbackRedirectURL instead of PDW's
	// callback, for providers that accept only local clients' redirects.
	Loopback bool
	Deleted  bool
	Version  int64
	Token    oauth2.Token
	OAuth    oauth2.Config
	Resource string
	Issuer   string
	Pending  *pendingAuth
	Tools    []*mcp.Tool
	// Resources are the upstream's ui:// MCP App views from its
	// resources/list at the last discovery (see apps.go).
	Resources []*mcp.Resource
	Status    string
	// StatusChangedAt is when Status last changed; LastError is the redacted
	// cause of the last failure (a "transient:" prefix leaves Status alone).
	// Both are also written in plain text beside the sealed payload, with
	// Status, so marts_ops.mcp_connection_health can read them.
	StatusChangedAt        time.Time
	LastError              string
	UpdatedAt              time.Time
	LastDiscoveryAttemptAt time.Time
	LastDiscoveredAt       time.Time
	DiscoveryStatus        string
}

func (c *record) SetName(name string) { c.Name = name }
func (c *record) Removed() bool       { return c.Deleted }
func (c *record) Revision() (*int64, *time.Time) {
	return &c.Version, &c.UpdatedAt
}

// Configuration leaves out discovery snapshots, health, OAuth handshakes and
// token rotation, which are runtime state.
func (c *record) Configuration() any {
	return struct {
		Generation, Name, URL                  string
		Enabled, AllClients, Loopback, Deleted bool
		Clients                                []string
	}{c.Generation, c.Name, c.URL, c.Enabled, c.AllClients, c.Loopback, c.Deleted, c.Clients}
}

// Plain says deleted or disabled for a connection that is, whatever its last
// runtime status was.
func (c *record) Plain() []any {
	status, changedAt := c.Status, c.StatusChangedAt
	switch {
	case c.Deleted:
		status = "deleted"
	case !c.Enabled:
		status = "disabled"
	}
	if changedAt.IsZero() {
		changedAt = time.Unix(0, 0).UTC()
	}
	return []any{status, changedAt, c.LastError}
}

// Store serializes all changes to a connection, including rotating refresh
// tokens. Implementations must roll back when the callback returns an error.
type Store interface {
	List(context.Context) ([]record, error)
	Update(context.Context, string, func(*record) error) error
}

// PostgresStore keeps connections in the private mcp_connections table.
type PostgresStore = sealedstore.Store[record, *record]

// NewPostgresStore opens the pool and seals under secret; previous are master
// secrets being rotated out.
func NewPostgresStore(databaseURL, secret string, previous ...string) (*PostgresStore, error) {
	db, err := pgpool.Open(databaseURL, pgpool.PoolMCPProxy)
	if err != nil {
		return nil, err
	}
	store, err := sealedstore.New[record](db, sealedstore.Spec{
		Table: "mcp_connections", KeyLabel: "pdw/mcp-connections/v1", UpdateTimeout: 90 * time.Second,
		PlainColumns: []string{
			"status text NOT NULL DEFAULT ''",
			"status_changed_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'",
			"last_error text NOT NULL DEFAULT ''",
		},
	}, secret, previous...)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

type memoryStore = sealedstore.Memory[record, *record]

// NewMemoryStore is an empty in-process Store for tests, here and in the
// packages that serve a Service's tools.
func NewMemoryStore() Store { return newMemoryStore() }

func newMemoryStore() *memoryStore { return &memoryStore{} }
