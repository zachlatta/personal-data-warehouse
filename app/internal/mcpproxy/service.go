package mcpproxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
	"golang.org/x/oauth2"
)

var namePattern = regexp.MustCompile(`^[a-z]([a-z0-9_]{0,22}[a-z0-9])?$`)
var toolPattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)
var errConnectionNotFound = errors.New("connection not found")
var errUnavailable = errors.New("MCP connection is unavailable; check Connections in the PDW web interface")

type Service struct {
	store   Store
	baseURL string
	client  *http.Client
	pool    sessionPool
	// onAuthorizationFailed is called when a connection enters
	// authorization_failed; see OnAuthorizationFailed.
	onAuthorizationFailed func(connection, cause string)
}

func New(store Store, baseURL string, client *http.Client) *Service {
	if client == nil {
		client = safeClient()
	}
	return &Service{store: store, baseURL: strings.TrimRight(baseURL, "/"), client: client, pool: sessionPool{sessions: map[poolSlot]*pooledSession{}}}
}
func allowed(ctx context.Context, c *record) bool {
	return c.Enabled && !c.Deleted && (c.AllClients || slices.Contains(c.Clients, pdwauth.ClientNameFromContext(ctx)))
}
func exists(c *record) error {
	if c.Version == 0 || c.Deleted {
		return errConnectionNotFound
	}
	return nil
}
func (s *Service) Tools(ctx context.Context) ([]tool.Tool, error) {
	tools, _, _, err := s.Snapshot(ctx)
	return tools, err
}

// Snapshot is the tools and MCP Apps views (ui:// resources) of every
// connection the caller in ctx is allowed, and those connections that have no
// tools for the model, from one read of the store.
func (s *Service) Snapshot(ctx context.Context) ([]tool.Tool, []mcpapps.Resource, []tool.ToollessConnection, error) {
	records, err := s.store.List(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	result := []tool.Tool{}
	var views []mcpapps.Resource
	var toolless []tool.ToollessConnection
	for i := range records {
		c := &records[i]
		if !allowed(ctx, c) {
			continue
		}
		forModel := 0
		for _, def := range c.Tools {
			t := &proxyTool{service: s, connection: c.Name, url: c.URL, generation: c.Generation, definition: def}
			result = append(result, t)
			if !mcpapps.CardOnly(t) {
				forModel++
			}
		}
		if forModel == 0 {
			toolless = append(toolless, toollessConnection(c))
		}
		views = append(views, s.uiResources(c)...)
	}
	return result, views, toolless, nil
}

// toollessConnection says why a connection offers the model no tools: its
// stored cause, and whether PDW has any credential for it.
func toollessConnection(c *record) tool.ToollessConnection {
	out := tool.ToollessConnection{Name: c.Name, Status: c.Status}
	if out.Status == "" {
		out.Status = "not_connected"
	}
	switch {
	case c.Status == statusConnected && len(c.Tools) > 0:
		out.Reason = "every tool its server lists is for its card only"
		return out
	case c.Status == statusConnected:
		out.Reason = "its server lists no tools"
		return out
	case c.LastError != "":
		out.Reason = c.LastError
	default:
		out.Reason = "PDW has not read its tools"
	}
	if c.Token.AccessToken == "" {
		out.Reason = "PDW holds no sign-in for it; " + out.Reason
	}
	return out
}

type bearerTransport struct {
	base     http.RoundTripper
	token    string
	endpoint string
}

func (t bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.String() != t.endpoint {
		return nil, errors.New("upstream changed the credential destination")
	}
	copy := r.Clone(r.Context())
	copy.Header = r.Header.Clone()
	copy.Header.Del("Authorization")
	if t.token != "" {
		copy.Header.Set("Authorization", "Bearer "+t.token)
	}
	if id := TraceIDFromContext(r.Context()); id != "" {
		copy.Header.Set(TraceHeader, id)
	}
	return t.base.RoundTrip(copy)
}
func (s *Service) authorizedClient(ctx context.Context, c *record) (*http.Client, error) {
	if c.OAuth.ClientID != "" {
		if c.Token.AccessToken == "" {
			return nil, errUnavailable
		}
		oauthClient := *s.client
		base := s.client.Transport
		if base == nil {
			base = http.DefaultTransport
		}
		oauthClient.Transport = resourceTransport{base: base, endpoint: c.OAuth.Endpoint.TokenURL, resource: c.Resource}
		oauthCtx := context.WithValue(ctx, oauth2.HTTPClient, &oauthClient)
		token, err := c.OAuth.TokenSource(oauthCtx, &c.Token).Token()
		var classified *refreshError
		if err != nil {
			classified = classifyRefreshError(err, c.Token.AccessToken, c.Token.RefreshToken)
			if classified.transient && ctx.Err() == nil {
				// One retry: a token endpoint blip is not worth a failed call.
				token, err = c.OAuth.TokenSource(oauthCtx, &c.Token).Token()
				if err != nil {
					classified = classifyRefreshError(err, c.Token.AccessToken, c.Token.RefreshToken)
				}
			}
		}
		if err != nil {
			return nil, classified
		}
		c.Token = *token
	}
	base := s.client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	return &http.Client{Transport: bearerTransport{base: base, token: c.Token.AccessToken, endpoint: c.URL}, Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

// prepare commits rotated credentials before an MCP session or call can time out.
// Only the token refresh holds the database lock, not the upstream tool call.
func (s *Service) prepare(ctx context.Context, id string, check func(*record) error) (record, *http.Client, error) {
	var prepared record
	var client *http.Client
	var authErr error
	entered := ""
	err := s.store.Update(ctx, id, func(c *record) error {
		if err := exists(c); err != nil {
			return err
		}
		if check != nil {
			if err := check(c); err != nil {
				return err
			}
		}
		var err error
		client, err = s.authorizedClient(ctx, c)
		if err != nil {
			authErr = err
			var refresh *refreshError
			if !errors.As(err, &refresh) {
				// errUnavailable: no credential was ever stored.
				setStatus(c, statusAuthorizationFailed)
				return nil
			}
			c.LastError = refresh.lastError()
			if !refresh.transient {
				if c.Status != statusAuthorizationFailed {
					entered = refresh.cause
				}
				setStatus(c, statusAuthorizationFailed)
			}
			return nil
		}
		prepared = *c
		return nil
	})
	if err != nil {
		return record{}, nil, err
	}
	if entered != "" && s.onAuthorizationFailed != nil {
		s.onAuthorizationFailed(id, entered)
	}
	return prepared, client, authErr
}

// openSession's error names the redacted cause, which is also stored as the
// connection's last_error: "Unauthorized" and an unreachable host need
// different repairs.
func openSession(ctx context.Context, c record, client *http.Client) (*mcp.ClientSession, error) {
	session, err := mcp.NewClient(&mcp.Implementation{Name: "pdw-proxy", Version: "1"}, nil).Connect(ctx, &mcp.StreamableClientTransport{Endpoint: c.URL, HTTPClient: client, MaxRetries: -1, DisableStandaloneSSE: true}, nil)
	if err != nil {
		return nil, fmt.Errorf("could not connect to upstream MCP; authenticate or check its availability; cause: %s", redactCause(err.Error(), refreshCauseLimit, c.Token.AccessToken))
	}
	return session, nil
}

// status records a connection's new status and why. A nil cause clears the
// last one: a session opened, so an earlier failure to connect is over.
func (s *Service) status(ctx context.Context, original record, status string, cause error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = s.store.Update(ctx, original.Name, func(c *record) error {
		if c.Deleted || c.Generation != original.Generation || c.URL != original.URL {
			return errUnavailable
		}
		setStatus(c, status)
		c.LastError = ""
		if cause != nil {
			c.LastError = cause.Error()
		}
		return nil
	})
}
func validSchema(schema any) bool {
	raw, err := json.Marshal(schema)
	if err != nil {
		return false
	}
	var object map[string]any
	return json.Unmarshal(raw, &object) == nil && object["type"] == "object"
}

// Refresh replaces the complete snapshot, leaving the previous set on failure.
func (s *Service) Refresh(ctx context.Context, id string) (refreshErr error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	var original record
	c, client, err := s.prepare(ctx, id, func(c *record) error {
		if !c.Enabled {
			return errUnavailable
		}
		original = *c
		c.LastDiscoveryAttemptAt = time.Now().UTC()
		return nil
	})
	defer func() {
		if refreshErr == nil || original.Version == 0 {
			return
		}
		statusCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer done()
		_ = s.store.Update(statusCtx, id, func(current *record) error {
			if current.Deleted || current.Generation != original.Generation || current.URL != original.URL {
				return errUnavailable
			}
			current.DiscoveryStatus = "error"
			return nil
		})
	}()
	if err != nil {
		return err
	}
	session, err := openSession(ctx, c, client)
	if err != nil {
		s.status(ctx, c, "connection_failed", err)
		return err
	}
	defer session.Close()
	defs := []*mcp.Tool{}
	seen := map[string]bool{}
	for def, err := range session.Tools(ctx, nil) {
		if err != nil {
			err = fmt.Errorf("could not discover upstream tools; cause: %s", redactCause(err.Error(), refreshCauseLimit, c.Token.AccessToken))
			s.status(ctx, c, "discovery_failed", err)
			return err
		}
		if def == nil || !toolPattern.MatchString(def.Name) || len(id)+2+len(def.Name) > 128 || seen[def.Name] || len(defs) >= 1000 || !validSchema(def.InputSchema) || (def.OutputSchema != nil && !validSchema(def.OutputSchema)) {
			err := errors.New("upstream tool definitions are invalid or exceed limits")
			s.status(ctx, c, "discovery_failed", err)
			return err
		}
		seen[def.Name] = true
		defs = append(defs, def)
	}
	views := discoverUIResources(ctx, session)
	return s.store.Update(ctx, id, func(current *record) error {
		if current.Deleted || !current.Enabled || current.Generation != c.Generation || current.URL != c.URL {
			return errUnavailable
		}
		current.Tools = defs
		current.Resources = views
		setStatus(current, statusConnected)
		current.DiscoveryStatus = "ok"
		current.LastDiscoveredAt = time.Now().UTC()
		return nil
	})
}

type proxyTool struct {
	service    *Service
	connection string
	url        string
	generation string
	definition *mcp.Tool
}

func (t *proxyTool) Name() string  { return t.connection + "__" + t.definition.Name }
func (t *proxyTool) Title() string { return t.definition.Title }
func (t *proxyTool) Description() string {
	description := "[" + t.connection + "] " + t.definition.Description
	if t.remindsToRecord() {
		return remindInDescription(description)
	}
	return description
}

// UpstreamDescription is the description without the connection's name or a reminder.
func (t *proxyTool) UpstreamDescription() string { return t.definition.Description }
func (t *proxyTool) Surfaces() tool.Surface      { return tool.SurfaceAll }
func (t *proxyTool) RawInputSchema() any         { return t.definition.InputSchema }
func (t *proxyTool) InputSchema() (*jsonschema.Schema, error) {
	raw, err := json.Marshal(t.definition.InputSchema)
	if err != nil {
		return nil, err
	}
	var schema jsonschema.Schema
	err = json.Unmarshal(raw, &schema)
	return &schema, err
}

// upstreamCallBudget bounds one live call to a connected server. It stays
// under Cloudflare's 100s origin timeout so the caller gets this error, which
// names the budget, rather than Cloudflare's bare one.
var upstreamCallBudget = 60 * time.Second

// Invoke answers the model: it refuses a tool that is for the card only, and
// the result carries no upstream _meta but ui (modelResult), and a browser's
// carries PDW's reminder there. RegisterMCP, whose caller is the host that keeps
// _meta and such a tool from the model, uses call instead.
func (t *proxyTool) Invoke(ctx context.Context, input json.RawMessage) (any, bool, error) {
	if mcpapps.CardOnly(t) {
		return nil, true, &mcpapps.CardOnlyError{Tool: t.Name()}
	}
	result, err := t.call(ctx, input)
	if err != nil {
		return nil, true, err
	}
	out := modelResult(result)
	if t.remindsToRecord() {
		remindInResult(out)
	}
	return out, result.IsError, nil
}

// call returns the upstream's result whole, _meta included.
func (t *proxyTool) call(ctx context.Context, input json.RawMessage) (*mcp.CallToolResult, error) {
	if len(input) == 0 {
		input = json.RawMessage(`{}`)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(input, &object); err != nil || object == nil {
		return nil, &tool.InvalidInputError{Message: "tool arguments must be a JSON object"}
	}
	// Answered from the cached schema, without a connection or a call: an
	// argument the tool's closed schema does not list cannot succeed upstream.
	if message := unknownArguments(t.Name(), t.definition.InputSchema, object); message != "" {
		return nil, &tool.InvalidInputError{Message: message}
	}
	ctx, cancel := context.WithTimeout(ctx, upstreamCallBudget)
	defer cancel()
	c, client, err := t.service.prepare(ctx, t.connection, func(c *record) error {
		if !allowed(ctx, c) || c.URL != t.url || c.Generation != t.generation {
			return errUnavailable
		}
		for _, def := range c.Tools {
			if def.Name == t.definition.Name {
				return nil
			}
		}
		return errUnavailable
	})
	if err != nil {
		return nil, err
	}
	params := &mcp.CallToolParams{Name: t.definition.Name, Arguments: input}
	session, reused, release, err := t.service.pool.get(ctx, c, client)
	if err != nil {
		t.service.status(ctx, c, "connection_failed", err)
		return nil, err
	}
	result, err := session.CallTool(ctx, params)
	release(err != nil)
	if err != nil && reused && errors.Is(err, mcp.ErrSessionMissing) && ctx.Err() == nil {
		// The upstream no longer knows the pooled session (it restarted or
		// expired it) and rejected the call without running it, so one retry
		// on a new session cannot repeat a write.
		session, _, release, err = t.service.pool.get(ctx, c, client)
		if err != nil {
			t.service.status(ctx, c, "connection_failed", err)
			return nil, err
		}
		result, err = session.CallTool(ctx, params)
		release(err != nil)
	}
	if err != nil {
		t.service.status(ctx, c, "call_failed", nil)
		readOnly := t.definition.Annotations != nil && t.definition.Annotations.ReadOnlyHint
		return nil, upstreamFailure(ctx, t.connection, t.definition.Name, readOnly, c.Token.AccessToken, err)
	}
	t.service.status(ctx, c, "connected", nil)
	if result == nil {
		return nil, errUnavailable
	}

	return result, nil
}
func (t *proxyTool) RegisterMCP(server *mcp.Server, hooks tool.Hooks) {
	def := *t.definition
	def.Name = t.Name()
	def.Description = t.Description()
	// The upstream's _meta (MCP Apps' ui.resourceUri and ui.visibility among
	// it) is kept, with its view URI moved into this connection's namespace.
	def.Meta = t.mcpMeta()
	server.AddTool(&def, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if hooks.OnCall != nil {
			hooks.OnCall(ctx, t.Name())
		}
		started := time.Now()
		result, err := t.call(ctx, req.Params.Arguments)
		if hooks.OnResult != nil {
			hooks.OnResult(ctx, t.Name(), tool.CallResult{Duration: time.Since(started), Size: tool.ResultSize(result), IsError: err != nil || result.IsError, Err: err})
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", t.Name(), err)
		}
		return result, nil
	})
}

// Preserve the MCP resource audience when renewing a token, too. oauth2's
// built-in refresher otherwise omits RFC 8707 resource indicators.
type resourceTransport struct {
	base               http.RoundTripper
	endpoint, resource string
}

func (t resourceTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.String() != t.endpoint || t.resource == "" || r.Method != http.MethodPost {
		return t.base.RoundTrip(r)
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	r.Body.Close()
	if err != nil {
		return nil, err
	}
	values, err := url.ParseQuery(string(raw))
	if err != nil {
		return nil, err
	}
	values.Set("resource", t.resource)
	copy := r.Clone(r.Context())
	encoded := values.Encode()
	copy.Body = io.NopCloser(strings.NewReader(encoded))
	copy.ContentLength = int64(len(encoded))
	copy.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(encoded)), nil }
	return t.base.RoundTrip(copy)
}
