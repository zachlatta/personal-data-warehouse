package feed

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// Options is everything the module needs from the app.
type Options struct {
	DatabaseURL string
	Timeout     time.Duration
	// Auth wraps the Feed clients' routes (the phone, the web page); it is the app's static bearer.
	Auth   func(http.Handler) http.Handler
	Logger *slog.Logger
}

// Register mounts the clients' routes on mux and returns the agent tools for
// the shared registry. It is the module's only hook into the app: without a
// database it mounts nothing and returns nil.
func Register(mux *http.ServeMux, opts Options) []tool.Tool {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("component", "feed")
	if opts.DatabaseURL == "" {
		logger.Info("feed module needs the application database; disabled")
		return nil
	}
	store, err := NewStore(opts.DatabaseURL, opts.Timeout)
	if err != nil {
		logger.Error("feed store failed to initialize; feed disabled", "error", err.Error())
		return nil
	}
	store.ResolveX = ResolveXPost
	// One reader, so a push's article check fills the cache the phone reads.
	articles := NewArticleReader()
	store.ReadArticle = articles.Read
	(&handler{store: store, articles: articles, logger: logger}).register(mux, opts.Auth)
	logger.Info("feed module enabled", "api", APIPath)
	return Tools(store)
}
