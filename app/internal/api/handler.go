// Package api exposes a filtered tool.Registry over a CLI-friendly HTTP
// surface. Tools are reachable as POST /api/tools/{name}. Auth is the static
// PDW_SECRET_TOKEN bearer; the handler itself does not check auth -- wrap it
// in auth.RequireStaticBearer.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// NewHandler returns the API mux serving /api/tools and /api/tools/{name}.
// Pass nil for logger to use slog.Default().
func NewHandler(registry *tool.Registry, logger *slog.Logger) http.Handler {
	return NewDynamicHandler(func(context.Context) (*tool.Registry, error) { return registry, nil }, logger)
}

// NewDynamicHandler resolves a per-request tool snapshot after authentication.
func NewDynamicHandler(provider func(context.Context) (*tool.Registry, error), logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	h := &handler{provider: provider, logger: logger.With("component", "api")}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/tools", h.handleTools)
	mux.HandleFunc("/api/tools/", h.handleToolCall)
	return mux
}

type handler struct {
	provider func(context.Context) (*tool.Registry, error)
	logger   *slog.Logger
}

type listEntry struct {
	Name        string `json:"name"`
	Title       string `json:"title"`
	Description string `json:"description"`
	InputSchema any    `json:"input_schema"`
}

// toollessEntry is a connection that offers no tools, listed beside the tools
// because none of their names mentions it.
type toollessEntry struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Message string `json:"message"`
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

func (h *handler) handleTools(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeMethodNotAllowed(w, http.MethodGet)
		return
	}
	registry, err := h.provider(r.Context())
	if err != nil {
		writeError(w, 503, "tool_registry_unavailable", "tool registry unavailable")
		return
	}
	entries := make([]listEntry, 0, len(registry.All()))
	for _, t := range registry.All() {
		// Invoke refuses these too; the listing is what the model reads.
		if mcpapps.CardOnly(t) {
			continue
		}
		schema, err := schemaFor(t)
		if err != nil {
			h.logger.ErrorContext(r.Context(), "input schema derivation failed", "tool", t.Name(), "error", err)
			writeError(w, http.StatusInternalServerError, "schema_error", "failed to derive input schema for "+t.Name())
			return
		}
		entries = append(entries, listEntry{
			Name:        t.Name(),
			Title:       t.Title(),
			Description: t.Description(),
			InputSchema: schema,
		})
	}
	body := map[string]any{"data": entries}
	var toolless []toollessEntry
	for _, c := range registry.Toolless() {
		toolless = append(toolless, toollessEntry{Name: c.Name, Status: c.Status, Message: c.Message()})
	}
	if len(toolless) > 0 {
		body["connections_without_tools"] = toolless
	}
	writeJSON(w, http.StatusOK, body)
}

func (h *handler) handleToolCall(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeMethodNotAllowed(w, http.MethodPost)
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/tools/")
	if name == "" || strings.Contains(name, "/") {
		writeError(w, http.StatusNotFound, "tool_not_found", "no tool named "+name)
		return
	}
	registry, err := h.provider(r.Context())
	if err != nil {
		writeError(w, 503, "tool_registry_unavailable", "tool registry unavailable")
		return
	}
	t := registry.ByName(name)
	if t == nil {
		writeError(w, http.StatusNotFound, "tool_not_found", "no tool named "+name)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_input", "failed to read request body: "+err.Error())
		return
	}
	body = trimWhitespace(body)

	h.logger.InfoContext(r.Context(), "API tool called", "tool", name, "client", pdwauth.ClientNameFromContext(r.Context()))
	out, isErr, callErr := t.Invoke(r.Context(), body)
	if callErr != nil {
		h.logger.InfoContext(r.Context(), "API tool result", "tool", name, "client", pdwauth.ClientNameFromContext(r.Context()), "is_error", true, "error", callErr.Error())
		// Decode failures bubble up as callErr too; tell them apart by type.
		var invalidInput *tool.InvalidInputError
		if errors.As(callErr, &invalidInput) {
			writeError(w, http.StatusBadRequest, "invalid_input", invalidInput.Message)
			return
		}
		var cardOnly *mcpapps.CardOnlyError
		if errors.As(callErr, &cardOnly) {
			writeError(w, http.StatusBadRequest, "card_only_tool", cardOnly.Error())
			return
		}
		var syntaxErr *json.SyntaxError
		var typeErr *json.UnmarshalTypeError
		if errors.As(callErr, &syntaxErr) || errors.As(callErr, &typeErr) {
			writeError(w, http.StatusBadRequest, "invalid_input", "request body is not valid JSON for this tool: "+callErr.Error())
			return
		}
		// 500, not 502: Cloudflare replaces an origin 502's body with its own
		// "error code: 502", and the reason is the whole point of the reply.
		writeError(w, http.StatusInternalServerError, "tool_error", callErr.Error())
		return
	}
	h.logger.InfoContext(r.Context(), "API tool result", "tool", name, "client", pdwauth.ClientNameFromContext(r.Context()), "is_error", isErr, "output", loggedOutput(t, out))
	if policy, ok := t.(interface{ LogOutput() bool }); ok && !policy.LogOutput() {
		w.Header().Set("Cache-Control", "no-store")
	}
	// Soft IsError (per-statement errors etc.) returns 200 with data;
	// callers inspect partial-success fields in the body. Matches MCP.
	_ = isErr
	writeJSON(w, http.StatusOK, map[string]any{"data": out})
}

func marshalAPIOutput(out any) string {
	data, err := json.Marshal(out)
	if err != nil {
		return "<encode error: " + err.Error() + ">"
	}
	return string(data)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		http.Error(w, "encode error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": errorBody{Code: code, Message: message}})
}

func writeMethodNotAllowed(w http.ResponseWriter, allowed string) {
	w.Header().Set("Allow", allowed)
	writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "use "+allowed)
}

func trimWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && isJSONSpace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isJSONSpace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isJSONSpace(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r':
		return true
	}
	return false
}

// Proxied content can contain credentials or sensitive upstream data.
func loggedOutput(t tool.Tool, out any) string {
	if policy, ok := t.(interface{ LogOutput() bool }); ok && !policy.LogOutput() {
		return "<not logged>"
	}
	return marshalAPIOutput(out)
}

// Preserve JSON Schema extension keywords from remote MCP servers.
func schemaFor(t tool.Tool) (any, error) {
	if raw, ok := t.(interface{ RawInputSchema() any }); ok {
		return raw.RawInputSchema(), nil
	}
	return t.InputSchema()
}
