package server

import (
	"log/slog"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/accesstokens"
	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
)

// What an MCP client in a browser sends to a streamable HTTP server. GET and
// DELETE get a plain 405 or 400, which a client must be able to read.
const (
	reviewMCPMethods = "POST, GET, DELETE"
	reviewMCPHeaders = "Authorization, Content-Type, Accept, MCP-Protocol-Version, Mcp-Session-Id, Last-Event-ID, Mcp-Method, Mcp-Name"
)

// enableReviewSignIn turns the review sign-in (auth/review_signin.go) on when
// its page is configured and PDW has the review app to show and a public address
// to frame it from.
func enableReviewSignIn(cfg config.Config, authSvc *pdwauth.Service, grants *accesstokens.Service, mutationSvc *mutations.Service, logger *slog.Logger) {
	page, err := pdwauth.NewReviewPage(cfg.ReviewPageOrigin, cfg.ReviewPageRedirectURI)
	switch {
	case err != nil:
		logger.Error("review sign-in is off: PDW_REVIEW_PAGE_ORIGIN or PDW_REVIEW_PAGE_REDIRECT_URI is not usable", "error", err.Error())
	case page == nil:
	case mutationSvc == nil || cfg.BaseURL == "":
		logger.Error("review sign-in is off: it needs mutation review and PDW_API_URL (or legacy MCP_BASE_URL)")
	default:
		authSvc.SetReviewSignIn(page, grants)
		logger.Info("review sign-in enabled", "origin", page.Origin)
	}
}

// reviewMCPHandler is the whole MCP server a review login sees: the review
// app's view and its status tool. It is built from nothing else, so no tool,
// view or connection added elsewhere can appear in it.
func reviewMCPHandler(mutationSvc *mutations.Service) http.Handler {
	if mutationSvc == nil {
		return http.NotFoundHandler()
	}
	logger := slog.Default().With("component", "review_mcp")
	server := mcp.NewServer(&mcp.Implementation{Name: "personal-data-warehouse", Version: "0.1.0"}, &mcp.ServerOptions{
		Instructions: "PDW's mutation review view and the status tool it calls.",
		Capabilities: mcpapps.ServerCapabilities(),
	})
	hooks := mcpToolHooks(logger)
	for _, t := range mutations.ReviewSignInTools(mutationSvc) {
		t.RegisterMCP(server, hooks)
	}
	mcpapps.Register(server, []mcpapps.Resource{mutationSvc.ReviewAppResource()})
	return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{
		JSONResponse: true, Stateless: true, Logger: logger,
	})
}
