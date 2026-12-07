package mcpproxy

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
)

// An upstream's MCP Apps views pass through PDW under a per-connection
// namespace. An upstream names a view ui://<path>; PDW lists it as
// ui://connections/<connection>/<path>, so two connections (or a connection
// and PDW's own ui://pdw/ views) can never collide, and the connection is
// recovered from the URI alone when a host reads it back.
const connectionUIPrefix = mcpapps.Scheme + "connections/"

// maxUIResources bounds how many views one connection's discovery keeps.
const maxUIResources = 200

// NamespacedUIURI is the URI PDW lists for an upstream view.
func NamespacedUIURI(connection, upstream string) string {
	return connectionUIPrefix + connection + "/" + strings.TrimPrefix(upstream, mcpapps.Scheme)
}

// ParseNamespacedUIURI recovers the connection and the upstream URI.
func ParseNamespacedUIURI(uri string) (connection, upstream string, ok bool) {
	rest, found := strings.CutPrefix(uri, connectionUIPrefix)
	if !found {
		return "", "", false
	}
	connection, path, found := strings.Cut(rest, "/")
	if !found || !namePattern.MatchString(connection) || path == "" {
		return "", "", false
	}
	return connection, mcpapps.Scheme + path, true
}

func isUIURI(uri string) bool {
	return strings.HasPrefix(uri, mcpapps.Scheme) && len(uri) > len(mcpapps.Scheme)
}

// toolUI is the MCP Apps declaration of an upstream tool, if it has one.
func toolUI(def *mcp.Tool) (mcpapps.ToolUI, bool) {
	if def == nil {
		return mcpapps.ToolUI{}, false
	}
	return mcpapps.ToolUIFromMeta(def.Meta)
}

// AppUI reports the tool's MCP Apps declaration with its view URI already
// namespaced. The MCP server lists a tool that has one under its own name,
// because a host renders a view only for a tool it finds in tools/list.
func (t *proxyTool) AppUI() (mcpapps.ToolUI, bool) {
	ui, ok := toolUI(t.definition)
	if !ok {
		return ui, false
	}
	if isUIURI(ui.ResourceURI) {
		ui.ResourceURI = NamespacedUIURI(t.connection, ui.ResourceURI)
	} else {
		ui.ResourceURI = ""
	}
	return ui, true
}

// mcpMeta is the upstream _meta with every view URI namespaced; visibility
// and any other key pass through unchanged.
func (t *proxyTool) mcpMeta() mcp.Meta {
	return mcpapps.RewriteToolMeta(t.definition.Meta, func(uri string) string {
		if !isUIURI(uri) {
			return uri
		}
		return NamespacedUIURI(t.connection, uri)
	})
}

// uiURIs is every upstream view a connection declares: its resources/list
// snapshot plus any view a tool names that the listing left out.
func uiURIs(c *record) map[string]*mcp.Resource {
	out := map[string]*mcp.Resource{}
	for _, r := range c.Resources {
		if r != nil && isUIURI(r.URI) {
			out[r.URI] = r
		}
	}
	for _, def := range c.Tools {
		ui, ok := toolUI(def)
		if !ok || !isUIURI(ui.ResourceURI) {
			continue
		}
		if _, listed := out[ui.ResourceURI]; !listed {
			name := def.Name
			if def.Title != "" {
				name = def.Title
			}
			out[ui.ResourceURI] = &mcp.Resource{URI: ui.ResourceURI, Name: name, MIMEType: mcpapps.MIMEType}
		}
	}
	return out
}

// UIResources lists the upstream views the caller in ctx may read: only the
// connections its client is allowed, exactly as Tools filters tools.
func (s *Service) UIResources(ctx context.Context) ([]mcpapps.Resource, error) {
	_, views, err := s.Snapshot(ctx)
	return views, err
}

// uiResources is one connection's views as PDW lists them, each read back
// through ReadUIResource (which checks access again for the reading caller).
func (s *Service) uiResources(c *record) []mcpapps.Resource {
	views := uiURIs(c)
	uris := make([]string, 0, len(views))
	for uri := range views {
		uris = append(uris, uri)
	}
	sort.Strings(uris)
	result := make([]mcpapps.Resource, 0, len(uris))
	for _, uri := range uris {
		view := views[uri]
		if view == nil {
			continue
		}
		listed := *view
		listed.URI = NamespacedUIURI(c.Name, uri)
		listed.Meta = cloneMeta(listed.Meta)
		if listed.Description == "" {
			listed.Description = "[" + c.Name + "] MCP App view"
		} else {
			listed.Description = "[" + c.Name + "] " + listed.Description
		}
		result = append(result, mcpapps.Resource{
			Resource: &listed,
			Read: func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
				return s.ReadUIResource(ctx, req.Params.URI)
			},
		})
	}
	return result
}

func cloneMeta(meta mcp.Meta) mcp.Meta {
	if meta == nil {
		return nil
	}
	out := mcp.Meta{}
	for k, v := range meta {
		out[k] = v
	}
	return out
}

// ReadUIResource reads a namespaced view from its upstream with the
// connection's credential. A client the connection is not shared with gets
// "not found", the same answer as a URI that does not exist, so the read
// cannot be used to probe which connections exist. Only a view the
// connection declared is read: PDW is not a general resources/read proxy.
func (s *Service) ReadUIResource(ctx context.Context, uri string) (*mcp.ReadResourceResult, error) {
	connection, upstream, ok := ParseNamespacedUIURI(uri)
	if !ok {
		return nil, mcp.ResourceNotFoundError(uri)
	}
	ctx, cancel := context.WithTimeout(ctx, upstreamCallBudget)
	defer cancel()
	notFound := mcp.ResourceNotFoundError(uri)
	c, client, err := s.prepare(ctx, connection, func(c *record) error {
		if !allowed(ctx, c) {
			return notFound
		}
		if _, declared := uiURIs(c)[upstream]; !declared {
			return notFound
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, errConnectionNotFound) {
			return nil, notFound
		}
		return nil, err
	}
	params := &mcp.ReadResourceParams{URI: upstream}
	session, reused, release, err := s.pool.get(ctx, c, client)
	if err != nil {
		s.status(ctx, c, "connection_failed")
		return nil, err
	}
	result, err := session.ReadResource(ctx, params)
	release(err != nil)
	if err != nil && reused && errors.Is(err, mcp.ErrSessionMissing) && ctx.Err() == nil {
		session, _, release, err = s.pool.get(ctx, c, client)
		if err != nil {
			s.status(ctx, c, "connection_failed")
			return nil, err
		}
		result, err = session.ReadResource(ctx, params)
		release(err != nil)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: could not read MCP App view %s upstream", connection, upstream)
	}
	if result == nil || len(result.Contents) == 0 {
		return nil, fmt.Errorf("%s: upstream returned no content for %s", connection, upstream)
	}
	return rewriteUIContents(connection, upstream, uri, result)
}

// rewriteUIContents puts the namespaced URI back on what the upstream
// returned, keeps its mimeType and _meta.ui (CSP, permissions,
// prefersBorder) as they were, and prefixes the view's own tool calls.
func rewriteUIContents(connection, upstream, namespaced string, result *mcp.ReadResourceResult) (*mcp.ReadResourceResult, error) {
	out := &mcp.ReadResourceResult{Meta: result.Meta}
	total := 0
	for _, content := range result.Contents {
		if content == nil {
			continue
		}
		copied := *content
		switch {
		case copied.URI == upstream || copied.URI == "":
			copied.URI = namespaced
		case isUIURI(copied.URI):
			copied.URI = NamespacedUIURI(connection, copied.URI)
		}
		if mcpapps.IsAppMIMEType(copied.MIMEType) {
			prefix := connection + "__"
			if copied.Blob != nil {
				copied.Blob = []byte(mcpapps.InjectToolPrefix(string(copied.Blob), prefix))
			} else {
				copied.Text = mcpapps.InjectToolPrefix(copied.Text, prefix)
			}
		}
		total += mcpapps.ContentSize(&copied)
		if total > mcpapps.MaxResourceBytes {
			return nil, fmt.Errorf("%s: MCP App view %s is larger than %d bytes", connection, upstream, mcpapps.MaxResourceBytes)
		}
		out.Contents = append(out.Contents, &copied)
	}
	if len(out.Contents) == 0 {
		return nil, fmt.Errorf("%s: upstream returned no content for %s", connection, upstream)
	}
	return out, nil
}

// discoverUIResources lists the upstream's ui:// views when it advertises
// resources. A failure leaves the views the tools name, which are readable
// without a listing; it does not fail tool discovery.
func discoverUIResources(ctx context.Context, session *mcp.ClientSession) []*mcp.Resource {
	init := session.InitializeResult()
	if init == nil || init.Capabilities == nil || init.Capabilities.Resources == nil {
		return nil
	}
	var views []*mcp.Resource
	seen := map[string]bool{}
	for r, err := range session.Resources(ctx, nil) {
		if err != nil {
			return views
		}
		if r == nil || !isUIURI(r.URI) || seen[r.URI] {
			continue
		}
		seen[r.URI] = true
		views = append(views, r)
		if len(views) >= maxUIResources {
			break
		}
	}
	return views
}
