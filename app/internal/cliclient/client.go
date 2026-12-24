// Package cliclient is a thin HTTP client for the personal data warehouse
// /api/tools surface. It mirrors the contract described in app/README.md:
// GET /api/tools to discover tools, POST /api/tools/{name} to invoke one.
// Auth is a single Bearer header of the form "<client_name>:<token>".
package cliclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Client talks to the warehouse HTTP API.
type Client struct {
	baseURL    string
	clientName string
	token      string
	traceID    string
	http       *http.Client
}

// ToolInfo mirrors one entry of GET /api/tools' data array.
type ToolInfo struct {
	Name        string          `json:"name"`
	Title       string          `json:"title"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

// ToollessConnection is a connection that offers no tools; Message says why.
type ToollessConnection struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Message string `json:"message"`
}

// Catalog is GET /api/tools: the tools, and the connections that have none.
type Catalog struct {
	Tools    []ToolInfo           `json:"data"`
	Toolless []ToollessConnection `json:"connections_without_tools"`
}

// APIError carries the structured error envelope the server returns. When the
// body is not the expected JSON shape, Code is set to "http_error" and
// Message holds the response body verbatim.
type APIError struct {
	Status  int
	Code    string
	Message string
}

func (e *APIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("%s (http %d): %s", e.Code, e.Status, e.Message)
	}
	return fmt.Sprintf("http %d: %s", e.Status, e.Message)
}

// New returns a Client. baseURL must be an http(s) URL; clientName must be
// non-empty and contain no colon (the API uses ':' to split it from the
// token); token must be non-empty.
func New(baseURL, clientName, token string) (*Client, error) {
	if strings.TrimSpace(baseURL) == "" {
		return nil, fmt.Errorf("base url is required")
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("base url: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("base url scheme must be http or https, got %q", u.Scheme)
	}
	if strings.TrimSpace(clientName) == "" {
		return nil, fmt.Errorf("client name is required")
	}
	if strings.ContainsAny(clientName, ":\r\n\t") {
		return nil, fmt.Errorf("client name must not contain ':' or control characters")
	}
	if strings.TrimSpace(token) == "" {
		return nil, fmt.Errorf("token is required")
	}
	return &Client{
		baseURL:    strings.TrimRight(baseURL, "/"),
		clientName: clientName,
		token:      token,
		http:       &http.Client{},
	}, nil
}

// SetHTTPClient overrides the default *http.Client. Useful for tests and for
// callers that want a custom transport or timeout.
func (c *Client) SetHTTPClient(h *http.Client) {
	if h != nil {
		c.http = h
	}
}

// SetTraceID names the agent session this client's calls belong to. It is
// sent as X-Trace-ID, and the server forwards it to proxied MCP connections so
// an upstream (the skills service) can group one session's calls.
func (c *Client) SetTraceID(id string) {
	c.traceID = id
}

// ListTools fetches the tools of GET /api/tools.
func (c *Client) ListTools(ctx context.Context) ([]ToolInfo, error) {
	catalog, err := c.Catalog(ctx)
	return catalog.Tools, err
}

// Catalog fetches GET /api/tools.
func (c *Client) Catalog(ctx context.Context) (Catalog, error) {
	var catalog Catalog
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/tools", nil)
	if err != nil {
		return catalog, err
	}
	c.authorize(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return catalog, transportError(req, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return catalog, err
	}
	if resp.StatusCode != http.StatusOK {
		return catalog, decodeAPIError(resp.StatusCode, body)
	}
	if err := json.Unmarshal(body, &catalog); err != nil {
		return Catalog{}, fmt.Errorf("decode tool list: %w", err)
	}
	return catalog, nil
}

// CallTool invokes POST /api/tools/{name} with input as the request body and
// returns the raw "data" field of the response.
func (c *Client) CallTool(ctx context.Context, name string, input json.RawMessage) (json.RawMessage, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("tool name is required")
	}
	if strings.ContainsAny(name, "/?#") {
		return nil, fmt.Errorf("tool name must not contain '/', '?', or '#'")
	}
	var body io.Reader
	if len(input) > 0 {
		body = bytes.NewReader(input)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/tools/"+name, body)
	if err != nil {
		return nil, err
	}
	if len(input) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	c.authorize(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, transportError(req, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		err := decodeAPIError(resp.StatusCode, raw)
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.Code == "timeout" {
			apiErr.Message = timeoutAdvice(name)
		}
		return nil, err
	}
	var wrapper struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &wrapper); err != nil {
		return nil, fmt.Errorf("decode tool call response: %w", err)
	}
	return wrapper.Data, nil
}

func (c *Client) authorize(req *http.Request) {
	req.Header.Set("Authorization", "Bearer "+c.clientName+":"+c.token)
	if c.traceID != "" {
		req.Header.Set("X-Trace-ID", c.traceID)
	}
}

func decodeAPIError(status int, body []byte) error {
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err == nil && envelope.Error.Code != "" {
		return &APIError{Status: status, Code: envelope.Error.Code, Message: envelope.Error.Message}
	}
	msg := strings.TrimSpace(string(body))
	if status == http.StatusUnauthorized {
		return &APIError{Status: status, Code: "unauthorized", Message: msg}
	}
	// Gateway timeouts (Cloudflare 524, plus 504/408) return an HTML body that
	// is useless to a caller. Replace it with an actionable hint instead.
	switch status {
	case 524, http.StatusGatewayTimeout, http.StatusRequestTimeout:
		return &APIError{Status: status, Code: "timeout", Message: sqlTimeoutAdvice}
	}
	return &APIError{Status: status, Code: "http_error", Message: msg}
}

const sqlTimeoutAdvice = "the query took too long and the gateway timed out; narrow it with selective filters (conversation_id, thread_ts, sender, a tighter time range) or add LIMIT, and avoid full scans such as raw_json::text LIKE '%...%'"

// timeoutAdvice is what a gateway timeout means for the tool that hit it. Only
// a SQL statement is fixed by narrowing it; a connected upstream tool timed out
// because that server was slow or down, and a search by its scope.
func timeoutAdvice(tool string) string {
	if connection, _, ok := strings.Cut(tool, "__"); ok {
		return "the gateway timed out waiting for " + tool + ": it is a live call to the " + connection +
			" connection, which was slow or down, not a slow query. Retry once after ~30s; if it times out again, report the upstream as down instead of looping"
	}
	switch tool {
	case "sql", "query", "describe_table", "schema_overview":
		return sqlTimeoutAdvice
	case "search":
		return "the search took too long and the gateway timed out; scope it with --priority, --source or a recent --since, and use fewer, more distinctive words"
	}
	return "the gateway timed out waiting for " + tool + "; retry once, and if it repeats the server is overloaded or restarting (a deploy takes a few minutes)"
}

// Request sends an authenticated request to an API path other than the tools
// surface (the token API) and returns the raw response body. body, when not
// nil, is sent as JSON.
func (c *Client) Request(ctx context.Context, method, path string, body any) ([]byte, error) {
	_, raw, err := c.RequestStatus(ctx, method, path, body)
	return raw, err
}

// RequestStatus is Request that also returns the 2xx status, for an API
// whose 200 and 202 mean different things (claiming an approval token).
func (c *Client) RequestStatus(ctx context.Context, method, path string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	c.authorize(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, transportError(req, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp.StatusCode, nil, decodeAPIError(resp.StatusCode, raw)
	}
	return resp.StatusCode, raw, nil
}

// BootstrapGrant is what redeeming a cli_authorize code returns.
type BootstrapGrant struct {
	BaseURL    string `json:"base_url"`
	Token      string `json:"token"`
	TokenID    string `json:"token_id"`
	ClientName string `json:"client_name"`
	Scope      string `json:"scope"`
	ExpiresAt  string `json:"expires_at"`
}

// RedeemBootstrap exchanges a single-use cli_authorize code for a token. It
// sends no bearer: the code is the credential.
func RedeemBootstrap(ctx context.Context, httpClient *http.Client, baseURL, code string) (BootstrapGrant, error) {
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	encoded, _ := json.Marshal(map[string]string{"code": code})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+"/api/cli/bootstrap", bytes.NewReader(encoded))
	if err != nil {
		return BootstrapGrant{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return BootstrapGrant{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return BootstrapGrant{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return BootstrapGrant{}, decodeAPIError(resp.StatusCode, raw)
	}
	var grant BootstrapGrant
	if err := json.Unmarshal(raw, &grant); err != nil {
		return BootstrapGrant{}, fmt.Errorf("decode bootstrap grant: %w", err)
	}
	if grant.Token == "" {
		return BootstrapGrant{}, fmt.Errorf("bootstrap grant carried no token")
	}
	return grant, nil
}

// transportError names a refused proxy CONNECT. When an HTTPS proxy answers
// CONNECT with an error status, Go's whole message is the bare status text
// (`Post "https://.../api/tools/search": Forbidden`), which twelve sessions
// from 2026-11-14 read as PDW refusing them; PDW's own refusals arrive as
// responses and read `http 403: <message>`.
func transportError(req *http.Request, err error) error {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) || urlErr.Err == nil {
		return err
	}
	text := urlErr.Err.Error()
	for code := 400; code < 600; code++ {
		if status := http.StatusText(code); status != "" && status == text {
			return fmt.Errorf("your HTTPS proxy refused the connection to %s; this is not a PDW error (the proxy answered CONNECT with %s: check its allow list, or set NO_PROXY for this host): %w", req.URL.Hostname(), text, err)
		}
	}
	return err
}
