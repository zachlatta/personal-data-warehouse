// Package tool defines the shared abstraction backing both the MCP and HTTP
// surfaces of the personal data warehouse app. A Tool carries the metadata
// adapters need to describe and invoke it; concrete tools are built per
// domain (query, mutations) and bundled in a Registry handed to each adapter.
package tool

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Tool is the type-erased view both adapters consume.
//
// The MCP adapter calls RegisterMCP to preserve generic SDK schema
// reflection on the underlying input type. The HTTP adapter calls Invoke
// with raw JSON; it does not need compile-time knowledge of the input type.
type Tool interface {
	Name() string
	Title() string
	Description() string

	// Surfaces reports which transports should expose this tool. The zero
	// value means every transport; tools that should only appear on MCP
	// or only on the CLI/HTTP API set a non-zero value.
	Surfaces() Surface

	// Invoke decodes rawInput into the tool's input type, runs the handler,
	// and returns the output value. isError is true when the call should be
	// surfaced to the caller as an error (decode failure, handler error, or
	// the tool's own IsError predicate firing on a successful return).
	//
	// For adapters that distinguish hard errors from soft IsError flags
	// (HTTP returns 4xx/5xx only for hard errors), use err vs. isError to
	// decide: err != nil means hard error; err == nil && isError means soft.
	Invoke(ctx context.Context, rawInput json.RawMessage) (output any, isError bool, err error)

	// InputSchema returns the JSON Schema describing the tool's input. The
	// same schema the MCP SDK derives via reflection on the input type, so
	// HTTP tool listings and MCP tool listings stay aligned.
	InputSchema() (*jsonschema.Schema, error)

	// RegisterMCP registers the tool against an MCP server. Hooks lets the
	// caller observe each call without the tool package depending on a specific
	// logger.
	RegisterMCP(server *mcp.Server, hooks Hooks)
}

// Surface designates which transports a Tool should be exposed on.
// SurfaceAll (the zero value) means every transport, so adding the field
// without setting it preserves the historical "everywhere" default.
type Surface int

type mcpContextKey struct{}

// WithMCPContext marks ctx as originating from the MCP transport.
func WithMCPContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, mcpContextKey{}, true)
}

// IsMCPContext reports whether ctx came from an MCP tool invocation rather
// than the HTTP/CLI surface.
func IsMCPContext(ctx context.Context) bool {
	v, _ := ctx.Value(mcpContextKey{}).(bool)
	return v
}

const (
	// SurfaceAll exposes the tool on every transport.
	SurfaceAll Surface = iota
	// SurfaceMCPOnly hides the tool from the CLI/HTTP API.
	SurfaceMCPOnly
	// SurfaceCLIOnly hides the tool from the MCP server.
	SurfaceCLIOnly
)

// ShowsOnMCP reports whether a tool with this Surface should be visible to MCP clients.
func (s Surface) ShowsOnMCP() bool { return s != SurfaceCLIOnly }

// ShowsOnCLI reports whether a tool with this Surface should be visible to the CLI/HTTP API.
func (s Surface) ShowsOnCLI() bool { return s != SurfaceMCPOnly }

// Hooks are optional callbacks adapters can supply. All fields may be nil.
type Hooks struct {
	// OnCall fires at the start of every tool invocation with the tool name.
	OnCall func(ctx context.Context, name string)
	// OnResult fires after the handler returns with the raw output value (or
	// nil if err is non-nil). isError reflects either a handler error or the
	// tool's IsError predicate firing on a successful return.
	OnResult func(ctx context.Context, name string, output any, isError bool, err error)
}

// MultiContentMarshaler lets a tool's output produce a custom MCP
// CallToolResult instead of the default single-JSON-text-content shape.
// schema_overview implements this to emit one TextContent per result.
//
// HTTP and other JSON-based adapters ignore this interface and JSON-encode
// the value directly.
type MultiContentMarshaler interface {
	MCPCallToolResult(isError bool) *mcp.CallToolResult
}

// Registry holds a deduplicated, registration-ordered set of tools.
// Nil entries in the input slices are ignored so domain Tools() helpers
// can return nil for disabled tools without callers having to filter.
type Registry struct {
	tools    []Tool
	index    map[string]Tool
	toolless []ToollessConnection
}

// ToollessConnection is a connected upstream MCP server the caller may use that
// offers the model no tools, so no <connection>__<tool> name the model is
// shown mentions it.
type ToollessConnection struct {
	Name   string
	Status string
	Reason string
}

// Message says the connection exists, has no tools, and why, for every surface
// that lists or looks up tools.
func (c ToollessConnection) Message() string {
	return fmt.Sprintf("the %s connection exists but has no tools (%s): %s; check it on /connections in the PDW web app", c.Name, c.Status, c.Reason)
}

// NewRegistry bundles one or more tool slices into a Registry. Duplicate
// names panic (programmer error — caught at startup, not request time).
func NewRegistry(toolSets ...[]Tool) *Registry {
	r := &Registry{index: map[string]Tool{}}
	for _, set := range toolSets {
		for _, t := range set {
			if t == nil {
				continue
			}
			name := t.Name()
			if _, exists := r.index[name]; exists {
				panic(fmt.Sprintf("tool: duplicate tool name %q", name))
			}
			r.index[name] = t
			r.tools = append(r.tools, t)
		}
	}
	return r
}

func (r *Registry) All() []Tool { return r.tools }

func (r *Registry) ByName(name string) Tool { return r.index[name] }

// WithToolless records the connections that offer no tools and returns r.
func (r *Registry) WithToolless(connections []ToollessConnection) *Registry {
	r.toolless = connections
	return r
}

// Toolless is the connections that offer no tools.
func (r *Registry) Toolless() []ToollessConnection { return r.toolless }

// Filter returns a new Registry containing only tools for which keep returns
// true. Registration order is preserved and the returned registry's index is
// independent of the source, so adapters can filter once at startup and use
// the result as their canonical lookup map.
func (r *Registry) Filter(keep func(Tool) bool) *Registry {
	out := &Registry{index: map[string]Tool{}, toolless: r.toolless}
	for _, t := range r.tools {
		if !keep(t) {
			continue
		}
		out.index[t.Name()] = t
		out.tools = append(out.tools, t)
	}
	return out
}
