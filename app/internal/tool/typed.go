package tool

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Handler runs a tool's business logic. A non-nil error is a transport-level
// or unexpected failure; domain errors that today set IsError=true on MCP
// (e.g. query_response error fields) should be returned as part of out and
// surfaced via Typed.IsError instead.
type Handler[I any, O any] func(ctx context.Context, input I) (O, error)

// IsErrorFn promotes a successful handler return to a domain-level error in
// the adapter's eyes (for example, MCP CallToolResult.IsError=true).
type IsErrorFn[O any] func(O) bool

// MCPArgumentNormalizer rewrites raw MCP arguments before schema validation.
// It is only needed for compatibility shims where real clients serialize a
// valid nested value into a string.
type MCPArgumentNormalizer func(json.RawMessage) (json.RawMessage, error)

// ArgumentHint inspects raw arguments on both surfaces before decoding and
// returns an error naming the corrected call when a caller guessed a field.
type ArgumentHint func(json.RawMessage) error

// Typed is the concrete implementation tools use. The generic parameters
// keep the MCP SDK able to reflect on I to build the JSON input schema.
type Typed[I any, O any] struct {
	NameStr        string
	TitleStr       string
	DescriptionStr string
	// SurfacesField defaults to SurfaceAll so existing tools keep their
	// "exposed everywhere" behavior without setting the field.
	SurfacesField Surface
	Handle        Handler[I, O]
	IsError       IsErrorFn[O]
	// NormalizeMCPArguments, when set, runs before MCP input validation. The
	// advertised schema still comes from I; this only tolerates transport/client
	// encoding quirks before applying that schema.
	NormalizeMCPArguments MCPArgumentNormalizer
	// ArgumentHint, when set, runs before decoding on the CLI/HTTP path and
	// before normalization and validation on the MCP path.
	ArgumentHint ArgumentHint
	// MetaField is the tool's MCP _meta, e.g. the MCP Apps view that renders
	// its calls (mcpapps.ToolMeta). The CLI/HTTP surface does not carry it.
	MetaField mcp.Meta
	// ReadOnlyHint lists the tool with the MCP annotation readOnlyHint: true. A
	// tool without it is listed with no annotations at all.
	ReadOnlyHint bool
	// LogOutputField opts the tool in to having its output and the text of its
	// errors logged, on both surfaces. Without it a call's log line carries only
	// which tool, who called, how long, how much and whether it failed. Never set
	// it on a tool that returns warehouse data, a credential or a signed link.
	LogOutputField bool
}

func (t *Typed[I, O]) Name() string        { return t.NameStr }
func (t *Typed[I, O]) Title() string       { return t.TitleStr }
func (t *Typed[I, O]) Description() string { return t.DescriptionStr }
func (t *Typed[I, O]) Surfaces() Surface   { return t.SurfacesField }
func (t *Typed[I, O]) LogOutput() bool     { return t.LogOutputField }

// OutputType is the type Handle returns, for checks over every tool's output.
func (t *Typed[I, O]) OutputType() reflect.Type { return reflect.TypeFor[O]() }

func (t *Typed[I, O]) annotations() *mcp.ToolAnnotations {
	if !t.ReadOnlyHint {
		return nil
	}
	return &mcp.ToolAnnotations{ReadOnlyHint: true}
}

func (t *Typed[I, O]) InputSchema() (*jsonschema.Schema, error) {
	var zero I
	return jsonschema.ForType(reflect.TypeOf(zero), &jsonschema.ForOptions{})
}

// InvalidInputError is a caller mistake in the request body, not a tool
// failure: the transport should answer 400, not 502.
type InvalidInputError struct{ Message string }

func (e *InvalidInputError) Error() string { return e.Message }

// unknownFieldRe pulls the offending key out of encoding/json's message, which
// reads: json: unknown field "priority".
var unknownFieldRe = regexp.MustCompile(`unknown field "([^"]*)"`)

// jsonFieldNames lists the JSON keys a tool input actually accepts, so a
// rejection can name the alternatives instead of just saying no.
func jsonFieldNames(t reflect.Type) []string {
	if t == nil || t.Kind() != reflect.Struct {
		return nil
	}
	names := make([]string, 0, t.NumField())
	for i := range t.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = field.Name
		}
		names = append(names, name)
	}
	return names
}

func (t *Typed[I, O]) Invoke(ctx context.Context, raw json.RawMessage) (any, bool, error) {
	if t.ArgumentHint != nil {
		if err := t.ArgumentHint(raw); err != nil {
			return nil, true, err
		}
	}
	var input I
	if len(raw) > 0 {
		// Reject unknown fields, exactly like the MCP path's schema
		// validation (every tool input schema carries
		// additionalProperties:false). Without this the HTTP surface answered
		// an unrecognized field with 200 and UNFILTERED results: an agent that
		// guessed `priority` instead of `priorities` got a confident,
		// authoritative-looking answer to a question it had not asked. A
		// silently ignored filter is the worst failure mode this system has,
		// because nothing downstream can detect it.
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil {
			if match := unknownFieldRe.FindStringSubmatch(err.Error()); match != nil {
				valid := jsonFieldNames(reflect.TypeOf(input))
				message := fmt.Sprintf("unknown field %q for tool %s", match[1], t.NameStr)
				if len(valid) > 0 {
					message += "; valid fields are " + strings.Join(valid, ", ")
				}
				return nil, true, &InvalidInputError{Message: message}
			}
			return nil, true, err
		}
	}
	out, err := t.Handle(ctx, input)
	if err != nil {
		return nil, true, err
	}
	isErr := t.IsError != nil && t.IsError(out)
	return out, isErr, nil
}

func (t *Typed[I, O]) RegisterMCP(server *mcp.Server, hooks Hooks) {
	if t.NormalizeMCPArguments != nil || t.ArgumentHint != nil {
		t.registerNormalizingMCP(server, hooks)
		return
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        t.NameStr,
		Title:       t.TitleStr,
		Description: t.DescriptionStr,
		Meta:        t.MetaField,
		Annotations: t.annotations(),
	}, func(ctx context.Context, _ *mcp.CallToolRequest, input I) (*mcp.CallToolResult, any, error) {
		return t.mcpCallToolResult(ctx, input, hooks), nil, nil
	})
}

func (t *Typed[I, O]) registerNormalizingMCP(server *mcp.Server, hooks Hooks) {
	inputSchema, err := t.InputSchema()
	if err != nil {
		panic(fmt.Sprintf("AddTool: tool %q: input schema: %v", t.NameStr, err))
	}
	resolved, err := inputSchema.Resolve(&jsonschema.ResolveOptions{ValidateDefaults: true})
	if err != nil {
		panic(fmt.Sprintf("AddTool: tool %q: input schema: %v", t.NameStr, err))
	}
	server.AddTool(&mcp.Tool{
		Name:        t.NameStr,
		Title:       t.TitleStr,
		Description: t.DescriptionStr,
		InputSchema: inputSchema,
		Meta:        t.MetaField,
		Annotations: t.annotations(),
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		input := req.Params.Arguments
		var err error
		if t.ArgumentHint != nil {
			err = t.ArgumentHint(input)
		}
		if err == nil && t.NormalizeMCPArguments != nil {
			input, err = t.NormalizeMCPArguments(input)
		}
		if err != nil {
			var errRes mcp.CallToolResult
			errRes.SetError(err)
			return &errRes, nil
		}
		input, err = validateMCPArguments(input, resolved)
		if err != nil {
			var errRes mcp.CallToolResult
			errRes.SetError(fmt.Errorf("validating \"arguments\": %v", err))
			return &errRes, nil
		}

		var typedInput I
		if input != nil {
			if err := json.Unmarshal(input, &typedInput); err != nil {
				var errRes mcp.CallToolResult
				errRes.SetError(err)
				return &errRes, nil
			}
		}
		return t.mcpCallToolResult(ctx, typedInput, hooks), nil
	})
}

func validateMCPArguments(input json.RawMessage, resolved *jsonschema.Resolved) (json.RawMessage, error) {
	if resolved == nil {
		return input, nil
	}
	value := make(map[string]any)
	if len(input) > 0 {
		if err := json.Unmarshal(input, &value); err != nil {
			return nil, fmt.Errorf("unmarshaling arguments: %w", err)
		}
	}
	if err := resolved.ApplyDefaults(&value); err != nil {
		return nil, fmt.Errorf("applying schema defaults:\n%w", err)
	}
	if err := resolved.Validate(&value); err != nil {
		return nil, err
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("marshalling with defaults: %v", err)
	}
	return data, nil
}

func (t *Typed[I, O]) mcpCallToolResult(ctx context.Context, input I, hooks Hooks) *mcp.CallToolResult {
	ctx = WithMCPContext(ctx)
	if hooks.OnCall != nil {
		hooks.OnCall(ctx, t.NameStr)
	}
	started := time.Now()
	out, err := t.Handle(ctx, input)
	call := CallResult{IsError: true, Err: err, LogOutput: t.LogOutputField}
	var result *mcp.CallToolResult
	if err != nil {
		result = mcpErrorResult(err)
	} else {
		call.IsError = t.IsError != nil && t.IsError(out)
		if call.LogOutput {
			call.Output = out
		}
		if mc, ok := any(out).(MultiContentMarshaler); ok {
			result = mc.MCPCallToolResult(call.IsError)
		} else {
			result = jsonToolResult(out, call.IsError)
		}
	}
	if hooks.OnResult != nil {
		call.Duration, call.Size = time.Since(started), ResultSize(result)
		hooks.OnResult(ctx, t.NameStr, call)
	}
	return result
}

func jsonToolResult(value any, isError bool) *mcp.CallToolResult {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: `{"error":"failed to encode tool response"}`}},
			IsError: true,
		}
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: string(data)}},
		IsError: isError,
	}
}

func mcpErrorResult(err error) *mcp.CallToolResult {
	body, mErr := json.MarshalIndent(map[string]string{"error": err.Error()}, "", "  ")
	if mErr != nil {
		body = []byte(`{"error":"failed to encode tool response"}`)
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: string(body)}},
		IsError: true,
	}
}
