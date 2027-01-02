package sessionpublish

import (
	"errors"
	"strings"

	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
)

const healthColumns = `
    status text NOT NULL DEFAULT 'ok',
    error text NOT NULL DEFAULT '',`

// cookieSite is a site whose whole credential is one session cookie. Its poller
// clears expired_* and status itself once the new cookie works.
func cookieSite(name, endpoint, table string, pool pgpool.Spec) Site {
	return Site{
		Name: name, Endpoint: endpoint, Table: table, Pool: pool,
		Columns: `
    session_token text NOT NULL DEFAULT '',
    source_browser text NOT NULL DEFAULT '',
    token_sha256 text NOT NULL DEFAULT '',
    expired_at timestamptz,
    expired_token_sha256 text NOT NULL DEFAULT '',` + healthColumns,
		AddedColumns: []string{
			"expired_at timestamptz",
			"expired_token_sha256 text NOT NULL DEFAULT ''",
			"status text NOT NULL DEFAULT 'ok'",
			"error text NOT NULL DEFAULT ''",
		},
		Fields:     []string{"session_token", "source_browser"},
		Required:   []string{"session_token"},
		Hashed:     "session_token",
		HashColumn: "token_sha256",
		Acked:      []string{"source_browser"},
	}
}

// chatGPTSite also has the expiry of the token inside the cookie, which the
// poller reads and records.
func chatGPTSite() Site {
	site := cookieSite("chatgpt", "/ingest/chatgpt/session", "chatgpt_sessions", pgpool.PoolChatGPTSession)
	site.Columns += "\n    token_expires_at timestamptz,"
	site.AddedColumns = append(site.AddedColumns, "token_expires_at timestamptz")
	return site
}

// Sites is every session a local `pdw <site> publish-session` can publish.
var Sites = []Site{
	chatGPTSite(),
	// The login-only lists (upvoted, hidden) need the browser's `user` cookie.
	cookieSite("hacker news", "/ingest/hacker-news/session", "hacker_news_sessions", pgpool.PoolHackerNewsSession),
	{
		// WHOOP's private API enforces MFA, so there is no unattended login: the
		// browser session is the credential, a 24h access token plus a 30-day
		// refresh token. Every refresh issues a new refresh token, so the poller,
		// not this endpoint, keeps it alive.
		Name: "whoop private", Endpoint: "/ingest/whoop-private/session",
		Table: "whoop_private_sessions", Pool: pgpool.PoolWhoopSession,
		Columns: `
    access_token text NOT NULL DEFAULT '',
    refresh_token text NOT NULL DEFAULT '',
    access_expires_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
    refresh_expires_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
    refresh_token_sha256 text NOT NULL DEFAULT '',
    source_browser text NOT NULL DEFAULT '',` + healthColumns,
		Fields: []string{"access_token", "refresh_token", "access_expires_at", "refresh_expires_at", "source_browser"},
		// The access token expires in 24h and the poller can always mint a new
		// one, but without a refresh token the credential is dead on arrival.
		Required:     []string{"refresh_token"},
		Hashed:       "refresh_token",
		HashColumn:   "refresh_token_sha256",
		Acked:        []string{"source_browser", "access_expires_at", "refresh_expires_at"},
		ClearsHealth: true,
	},
	{
		// The Slack *client* session Zach pastes. Only reviewed Slack writes
		// spend it; the sync polls with the workspace token.
		Name: "slack client", Endpoint: "/ingest/slack/session",
		Table: "slack_sessions", Pool: pgpool.PoolSlackSession,
		Columns: `
    session_token text NOT NULL DEFAULT '',
    session_cookie text NOT NULL DEFAULT '',
    token_sha256 text NOT NULL DEFAULT '',
    team_id text NOT NULL DEFAULT '',
    enterprise_id text NOT NULL DEFAULT '',
    user_id text NOT NULL DEFAULT '',
    team_url text NOT NULL DEFAULT '',
    source_app text NOT NULL DEFAULT '',
    user_agent text NOT NULL DEFAULT '',
    cookie_expires_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,` + healthColumns,
		AddedColumns: []string{"user_agent text NOT NULL DEFAULT ''"},
		Fields: []string{
			"session_token", "session_cookie", "team_id", "enterprise_id", "user_id",
			"team_url", "source_app", "user_agent", "cookie_expires_at",
		},
		// An xoxc token without the `d` cookie authenticates as nobody: storing
		// one alone would look present in every dashboard and 401 on first use.
		Required:     []string{"session_token", "session_cookie"},
		Hashed:       "session_token",
		HashColumn:   "token_sha256",
		Acked:        []string{"source_app", "team_id", "enterprise_id", "user_id", "cookie_expires_at"},
		ClearsHealth: true,
		// Enterprise Grid orgs report an E-prefixed id from auth.test where every
		// warehouse row is keyed by the workspace T-id. Storing one as the other
		// would fork the dataset silently. See slack_session.py.
		Validate: func(credential Credential) error {
			if strings.HasPrefix(credential["team_id"], "E") {
				return errors.New("team_id must be a workspace id, not an enterprise id")
			}
			return nil
		},
	},
}
