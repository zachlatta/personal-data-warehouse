package mcpproxy

import (
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// modelResult is a copy of an upstream's result as the model may read it.
// MCP Apps keeps _meta for the host and the card, so only its ui part stays,
// on the result, its content blocks and the resources embedded in them.
// Everything else is the upstream's, and the upstream's object is not changed.
func modelResult(result *mcp.CallToolResult) *mcp.CallToolResult {
	out := *result
	out.Meta = modelMeta(result.Meta)
	out.Content = modelContent(result.Content)
	return &out
}

func modelMeta(meta mcp.Meta) mcp.Meta {
	ui, ok := meta["ui"]
	if !ok {
		return nil
	}
	return mcp.Meta{"ui": ui}
}

func modelContent(blocks []mcp.Content) []mcp.Content {
	if blocks == nil {
		return nil
	}
	out := make([]mcp.Content, 0, len(blocks))
	for _, block := range blocks {
		out = append(out, modelBlock(block))
	}
	return out
}

func modelBlock(block mcp.Content) mcp.Content {
	switch b := block.(type) {
	case *mcp.TextContent:
		c := *b
		c.Meta = modelMeta(b.Meta)
		return &c
	case *mcp.ImageContent:
		c := *b
		c.Meta = modelMeta(b.Meta)
		return &c
	case *mcp.AudioContent:
		c := *b
		c.Meta = modelMeta(b.Meta)
		return &c
	case *mcp.ResourceLink:
		c := *b
		c.Meta = modelMeta(b.Meta)
		return &c
	case *mcp.EmbeddedResource:
		c := *b
		c.Meta = modelMeta(b.Meta)
		if b.Resource != nil {
			resource := *b.Resource
			resource.Meta = modelMeta(b.Resource.Meta)
			c.Resource = &resource
		}
		return &c
	case *mcp.ToolUseContent:
		c := *b
		c.Meta = modelMeta(b.Meta)
		return &c
	case *mcp.ToolResultContent:
		c := *b
		c.Meta = modelMeta(b.Meta)
		c.Content = modelContent(b.Content)
		return &c
	}
	// A type a later SDK adds is held back until its _meta is handled here.
	return &mcp.TextContent{Text: fmt.Sprintf("PDW left out content of the type %T", block)}
}
