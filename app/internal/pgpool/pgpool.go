package pgpool

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// AppPoolBudget is the maximum sum of MaxOpenConns across every Postgres pool
// opened by the pdw-mcp app process.
//
// Budget arithmetic against Postgres max_connections = 60:
//   - 5 slots are reserved for superusers (superuser_reserved_connections).
//   - ~9 slots are used by Dagster workers and schedules.
//   - ~6-10 slots are used by the MCP proxy / ad-hoc admin sessions.
//   - That leaves ~40 slots as the hard ceiling for the app process (which
//     includes both the unprivileged query/timeline pools and the superuser
//     app-state stores). With DefaultConnMaxIdleTime = 2m, low-traffic stores
//     release their idle connections back to Postgres at rest instead of
//     pinning ~22 idle superuser slots.
const (
	AppPoolBudget = 40

	DefaultConnMaxIdleTime = 2 * time.Minute
	DefaultConnMaxLifetime = 30 * time.Minute
)

// Spec declares one named Postgres connection pool and its bounds.
type Spec struct {
	Name    string
	MaxOpen int
	MaxIdle int
	// Server is true for pools opened inside the long-lived pdw-mcp server
	// process and therefore counted against AppPoolBudget.
	Server bool
	// Pinned disables idle/lifetime eviction for session-scoped advisory locks.
	Pinned bool
}

var (
	// Query & timeline read pools (pdw_query_login).
	PoolQuery    = Spec{Name: "query", MaxOpen: 12, MaxIdle: 6, Server: true}
	PoolTimeline = Spec{Name: "timeline", MaxOpen: 2, MaxIdle: 1, Server: true}

	// Active server state pools.
	PoolSearchTimings = Spec{Name: "search-timings", MaxOpen: 2, MaxIdle: 1, Server: true}
	PoolMCPProxy      = Spec{Name: "mcpproxy", MaxOpen: 2, MaxIdle: 1, Server: true}
	PoolMutations     = Spec{Name: "mutations", MaxOpen: 4, MaxIdle: 2, Server: true}
	PoolAccessTokens  = Spec{Name: "accesstokens", MaxOpen: 2, MaxIdle: 1, Server: true}
	PoolNotifications = Spec{Name: "notifications", MaxOpen: 2, MaxIdle: 1, Server: true}
	PoolFeed          = Spec{Name: "feed", MaxOpen: 2, MaxIdle: 1, Server: true}

	// Low-traffic server state & ingest pools (1 open, 1 idle, evicted after 2m).
	PoolScripts           = Spec{Name: "scripts", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolIngest            = Spec{Name: "ingest", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolScreenTimelapse   = Spec{Name: "screen-timelapse-ingest", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolHeartbeatIngest   = Spec{Name: "heartbeat-ingest", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolSourceObsIngest   = Spec{Name: "source-observation-ingest", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolCredentialIngest  = Spec{Name: "credential-ingest", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolSlackSession      = Spec{Name: "slacksession", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolWhoopSession      = Spec{Name: "whoopsession", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolHackerNewsSession = Spec{Name: "hackernewssession", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolChatGPTSession    = Spec{Name: "chatgptsession", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolPush              = Spec{Name: "push", MaxOpen: 1, MaxIdle: 1, Server: true}
	PoolExternalFeeds     = Spec{Name: "externalfeeds", MaxOpen: 1, MaxIdle: 1, Server: true}

	// Out-of-process CLI / worker pools (not counted in the server budget).
	PoolPlaidUploader  = Spec{Name: "plaid-uploader", MaxOpen: 2, MaxIdle: 1, Server: false}
	PoolMutationWorker = Spec{Name: "mutation-worker", MaxOpen: 2, MaxIdle: 1, Server: false}
	PoolMutationLock   = Spec{Name: "mutation-lock", MaxOpen: 1, MaxIdle: 1, Server: false, Pinned: true}
)

// AllSpecs lists every declared pool in the app module.
var AllSpecs = []Spec{
	PoolQuery,
	PoolTimeline,
	PoolSearchTimings,
	PoolMCPProxy,
	PoolMutations,
	PoolAccessTokens,
	PoolNotifications,
	PoolFeed,
	PoolScripts,
	PoolIngest,
	PoolScreenTimelapse,
	PoolHeartbeatIngest,
	PoolSourceObsIngest,
	PoolCredentialIngest,
	PoolSlackSession,
	PoolWhoopSession,
	PoolHackerNewsSession,
	PoolChatGPTSession,
	PoolPush,
	PoolExternalFeeds,
	PoolPlaidUploader,
	PoolMutationWorker,
	PoolMutationLock,
}

// ApplicationName returns the Postgres application_name stamped on connections
// opened for the given pool name.
func ApplicationName(name string) string {
	return "pdw-app/" + name
}

// Open opens a bounded pgx *sql.DB pool with application_name=pdw-app/<name>,
// MaxOpenConns, MaxIdleConns, ConnMaxIdleTime, and ConnMaxLifetime configured.
func Open(databaseURL string, spec Spec) (*sql.DB, error) {
	if spec.Name == "" {
		return nil, fmt.Errorf("pgpool: pool name must not be empty")
	}
	if spec.MaxOpen <= 0 {
		return nil, fmt.Errorf("pgpool: pool %q MaxOpen must be positive, got %d", spec.Name, spec.MaxOpen)
	}
	cfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = make(map[string]string)
	}
	cfg.RuntimeParams["application_name"] = ApplicationName(spec.Name)
	db := stdlib.OpenDB(*cfg)
	ApplyLimits(db, spec)
	return db, nil
}

// ApplyLimits applies the spec's pool bounds to db.
func ApplyLimits(db *sql.DB, spec Spec) {
	maxIdle := spec.MaxIdle
	if maxIdle <= 0 {
		maxIdle = min(spec.MaxOpen, 2)
	}
	if maxIdle > spec.MaxOpen {
		maxIdle = spec.MaxOpen
	}
	db.SetMaxOpenConns(spec.MaxOpen)
	db.SetMaxIdleConns(maxIdle)
	if spec.Pinned {
		db.SetConnMaxIdleTime(0)
		db.SetConnMaxLifetime(0)
		return
	}
	db.SetConnMaxIdleTime(DefaultConnMaxIdleTime)
	db.SetConnMaxLifetime(DefaultConnMaxLifetime)
}

// Connect is Open, plus a check within timeout that the database answers.
func Connect(ctx context.Context, databaseURL string, spec Spec, timeout time.Duration) (*sql.DB, error) {
	db, err := Open(databaseURL, spec)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}
