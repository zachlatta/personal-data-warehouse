package tool

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/logsafe"
)

// CallResult is how one tool call went, as an adapter logs it.
type CallResult struct {
	Duration time.Duration
	// Size is how many bytes the caller was answered with.
	Size int
	// IsError reflects either a handler error or the tool's IsError predicate
	// firing on a successful return.
	IsError bool
	// Err is the handler's error, nil when it returned.
	Err error
	// Output is what the tool returned, set only when LogOutput is.
	Output any
	// LogOutput says the tool opted in to having its output and the text of its
	// errors logged (LogsOutput).
	LogOutput bool
}

// LogsOutput reports whether t opted in, with a LogOutput method, to having
// what it returns logged. A tool that says nothing did not.
func LogsOutput(t Tool) bool {
	policy, ok := t.(interface{ LogOutput() bool })
	return ok && policy.LogOutput()
}

// LogAttrs is the fields that say how the call went. What the tool returned,
// and the text of its error, which can repeat the caller's input, are there
// only for a tool that opted in.
func (r CallResult) LogAttrs() []any {
	attrs := []any{"duration", r.Duration, "size_bytes", r.Size, "is_error", r.IsError}
	switch {
	case r.Err != nil:
		attrs = append(attrs, "error_class", errorClass(r.Err))
		if r.LogOutput {
			attrs = append(attrs, "error", r.Err.Error())
		}
	case r.LogOutput:
		output, err := json.Marshal(r.Output)
		if err != nil {
			output = []byte("<encode error: " + err.Error() + ">")
		}
		attrs = append(attrs, "output", string(output))
	}
	return attrs
}

func errorClass(err error) string {
	var invalid *InvalidInputError
	var syntax *json.SyntaxError
	var wrongType *json.UnmarshalTypeError
	if errors.As(err, &invalid) || errors.As(err, &syntax) || errors.As(err, &wrongType) {
		return "invalid_input"
	}
	return logsafe.ErrorClass(err)
}

// ResultSize is how many bytes of text and data an MCP result carries.
func ResultSize(result *mcp.CallToolResult) int {
	if result == nil {
		return 0
	}
	size := 0
	for _, content := range result.Content {
		if text, ok := content.(*mcp.TextContent); ok {
			size += len(text.Text)
		} else if raw, err := json.Marshal(content); err == nil {
			size += len(raw)
		}
	}
	if result.StructuredContent != nil {
		if raw, err := json.Marshal(result.StructuredContent); err == nil {
			size += len(raw)
		}
	}
	return size
}
