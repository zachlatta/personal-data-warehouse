// Package mcpapps holds PDW's side of the MCP Apps extension
// (io.modelcontextprotocol/ui, protocol 2026-01-26): a tool names an
// interactive HTML view in _meta.ui.resourceUri, the host reads that ui://
// resource with resources/read and mounts it in a sandboxed iframe, and the
// view talks to the host over a postMessage JSON-RPC bridge.
//
// Two producers use it. The MCP proxy passes an upstream server's views
// through under a per-connection namespace (mcpproxy), and the mutation
// service serves PDW's own review view for propose_mutation (mutations).
package mcpapps

import (
	"mime"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// ExtensionID is the capability key of the MCP Apps extension.
	ExtensionID = "io.modelcontextprotocol/ui"
	// ProtocolVersion is the MCP Apps protocol revision PDW speaks.
	ProtocolVersion = "2026-01-26"
	// MIMEType is the only content type a host mounts as an app view.
	MIMEType = "text/html;profile=mcp-app"
	// MaxResourceBytes is the largest view a host accepts.
	MaxResourceBytes = 5 << 20
	// Scheme is the URI scheme of every app view.
	Scheme = "ui://"

	// VisibilityModel lets the model see and call the tool.
	VisibilityModel = "model"
	// VisibilityApp lets an app view call the tool through the host.
	VisibilityApp = "app"

	// legacyResourceURIKey is the flat key early MCP-UI servers used before
	// the extension settled on _meta.ui.resourceUri.
	legacyResourceURIKey = "ui/resourceUri"
)

// ToolUI is a tool's _meta.ui: which view renders its calls and who may call it.
type ToolUI struct {
	ResourceURI string
	// Visibility is nil when the tool did not say, which the extension reads
	// as both the model and the app. An empty list is the tool saying neither.
	Visibility []string
}

// ToolUIFromMeta reads a tool's _meta, accepting the legacy flat key.
// ok is false when the tool declares neither a view nor a visibility.
func ToolUIFromMeta(meta map[string]any) (ToolUI, bool) {
	var ui ToolUI
	if nested, isMap := meta["ui"].(map[string]any); isMap {
		ui.ResourceURI, _ = nested["resourceUri"].(string)
		if raw, isList := nested["visibility"].([]any); isList {
			ui.Visibility = make([]string, 0, len(raw))
			for _, value := range raw {
				if s, isString := value.(string); isString {
					ui.Visibility = append(ui.Visibility, s)
				}
			}
		} else if list, isStrings := nested["visibility"].([]string); isStrings {
			ui.Visibility = append([]string{}, list...)
		}
	}
	if ui.ResourceURI == "" {
		ui.ResourceURI, _ = meta[legacyResourceURIKey].(string)
	}
	return ui, ui.ResourceURI != "" || ui.Visibility != nil
}

// ModelVisible reports whether the host shows the tool to the model.
func (u ToolUI) ModelVisible() bool {
	return u.Visibility == nil || slices.Contains(u.Visibility, VisibilityModel)
}

// AppVisible reports whether an app view may call the tool.
func (u ToolUI) AppVisible() bool {
	return u.Visibility == nil || slices.Contains(u.Visibility, VisibilityApp)
}

// ToolMeta builds the _meta a tool carries to name its view. visibility may be
// empty (both the model and the app).
func ToolMeta(resourceURI string, visibility ...string) mcp.Meta {
	ui := map[string]any{}
	if resourceURI != "" {
		ui["resourceUri"] = resourceURI
	}
	if len(visibility) > 0 {
		list := make([]any, 0, len(visibility))
		for _, v := range visibility {
			list = append(list, v)
		}
		ui["visibility"] = list
	}
	return mcp.Meta{"ui": ui}
}

// RewriteToolMeta returns a copy of meta with every resource URI the tool
// names passed through rewrite (both the nested and the legacy key), and
// everything else, visibility included, unchanged.
func RewriteToolMeta(meta map[string]any, rewrite func(string) string) mcp.Meta {
	if meta == nil {
		return nil
	}
	out := mcp.Meta{}
	for key, value := range meta {
		out[key] = value
	}
	if nested, ok := meta["ui"].(map[string]any); ok {
		copied := map[string]any{}
		for key, value := range nested {
			copied[key] = value
		}
		if uri, ok := copied["resourceUri"].(string); ok && uri != "" {
			copied["resourceUri"] = rewrite(uri)
		}
		out["ui"] = copied
	}
	if uri, ok := out[legacyResourceURIKey].(string); ok && uri != "" {
		out[legacyResourceURIKey] = rewrite(uri)
	}
	return out
}

// Resource is one app view a server lists, with how it is read.
type Resource struct {
	Resource *mcp.Resource
	Read     mcp.ResourceHandler
}

// Register adds resources to server. A server that registers any resource
// advertises the resources capability, which is how a host learns it may
// call resources/read.
func Register(server *mcp.Server, resources []Resource) {
	for _, r := range resources {
		if r.Resource == nil || r.Read == nil {
			continue
		}
		server.AddResource(r.Resource, r.Read)
	}
}

// ServerCapabilities is what PDW's MCP server advertises: the SDK default
// (logging) plus the MCP Apps extension. Tools and resources are added by the
// SDK as they are registered.
func ServerCapabilities() *mcp.ServerCapabilities {
	caps := &mcp.ServerCapabilities{Logging: &mcp.LoggingCapabilities{}}
	caps.AddExtension(ExtensionID, map[string]any{"mimeTypes": []any{MIMEType}})
	return caps
}

// ContentSize is the decoded size of one resource content item.
func ContentSize(content *mcp.ResourceContents) int {
	if content == nil {
		return 0
	}
	return len(content.Text) + len(content.Blob)
}

// IsAppMIMEType reports whether mimeType names an MCP App view, however it is
// spelled: "text/html; profile=mcp-app", "TEXT/HTML;Profile=MCP-App" and the
// canonical "text/html;profile=mcp-app" are the same media type.
func IsAppMIMEType(mimeType string) bool {
	mediaType, params, err := mime.ParseMediaType(mimeType)
	if err != nil {
		return false
	}
	return mediaType == "text/html" && strings.EqualFold(params["profile"], "mcp-app")
}

// CardOnly reports whether t is a connected server's tool whose declared
// visibility leaves out the model. The host lists such a tool on MCP, hides
// it from the model and calls it for the card. Every other way to a tool
// answers the model, so it neither lists the tool nor calls it.
func CardOnly(t any) bool {
	app, ok := t.(interface{ AppUI() (ToolUI, bool) })
	if !ok {
		return false
	}
	ui, declared := app.AppUI()
	return declared && !ui.ModelVisible()
}

// CardOnlyError refuses a call or lookup of a CardOnly tool. It is not an
// input mistake: no arguments make the call work.
type CardOnlyError struct{ Tool string }

func (e *CardOnlyError) Error() string {
	return e.Tool + " is for the connected server's card only: the card calls it, the model cannot"
}
