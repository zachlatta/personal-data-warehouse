package server

import (
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/objectstore"
)

const objectsPathPrefix = "/objects/"

// maxLargeDownloads is how many over-the-cap objects stream at once.
const maxLargeDownloads = 1

// objectDownloadHandler serves raw object bytes at GET /objects/{storage_file_id}
// guarded by the exp/sig query parameters produced by get_object. The link is
// the only credential, so signature failures get one generic message and the
// sig value itself never reaches logs.
//
// An optional account query parameter selects a per-account Google Drive source
// store from driveStores (for google_drive_source files, which live in the
// user's own Drive across multiple accounts). The account is bound into the
// signature, so it cannot be swapped to read another account's files.
//
// Bytes are streamed, never held. An object over maxBytes is refused to a bare
// link; a request that also carries a valid static bearer may have it, one at
// a time across the process (the file archive reads originals this way).
func objectDownloadHandler(store objectstore.ObjectStore, driveStores map[string]objectstore.ObjectStore, signer *pdwauth.Service, maxBytes int64, logger *slog.Logger) http.Handler {
	largeSlots := make(chan struct{}, maxLargeDownloads)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		fileID := strings.TrimPrefix(r.URL.Path, objectsPathPrefix)
		if fileID == "" || strings.Contains(fileID, "/") {
			http.NotFound(w, r)
			return
		}
		query := r.URL.Query()
		account := query.Get("account")
		if err := signer.VerifyObjectDownload(fileID, account, query.Get("exp"), query.Get("sig")); err != nil {
			logger.WarnContext(r.Context(), "object download link rejected", "path", r.URL.Path, "error", err)
			http.Error(w, "invalid or expired link", http.StatusForbidden)
			return
		}
		selectedStore := store
		ref := objectstore.StoredObject{StorageFileID: fileID}
		if account != "" {
			driveStore, ok := driveStores[account]
			if !ok {
				logger.WarnContext(r.Context(), "object download for unknown drive source account", "account", account)
				http.Error(w, "storage for this link's account is not configured", http.StatusNotFound)
				return
			}
			selectedStore = driveStore
			ref.StorageBackend = driveSourceBackend
		}
		if selectedStore == nil {
			http.Error(w, "object storage is not configured", http.StatusNotFound)
			return
		}
		meta, err := selectedStore.GetMetadata(r.Context(), ref)
		if err == objectstore.ErrNotFound {
			// The link's signature already verified, so this is a real object
			// reference whose target is gone — say so instead of the generic
			// body that reads like a mistyped URL. Slack files are served live
			// from the Slack API, so not-found there means deleted in Slack.
			if objectstore.IsSlackFileID(fileID) {
				http.Error(w, "file no longer exists in Slack", http.StatusNotFound)
				return
			}
			http.Error(w, "object no longer exists in storage", http.StatusNotFound)
			return
		}
		if errors.Is(err, objectstore.ErrPolicyBlocked) {
			logger.WarnContext(r.Context(), "object metadata blocked by policy", "path", r.URL.Path, "error", err)
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
		if writeRateLimited(w, err) {
			return
		}
		if err != nil {
			logger.ErrorContext(r.Context(), "object metadata fetch failed", "path", r.URL.Path, "error", err)
			http.Error(w, "object store error", http.StatusBadGateway)
			return
		}
		serve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			serveObject(w, r, selectedStore, ref, meta, logger)
		})
		if maxBytes <= 0 || meta.SizeBytes <= maxBytes {
			serve(w, r)
			return
		}
		if r.Header.Get("Authorization") == "" {
			http.Error(w, "object too large to serve", http.StatusRequestEntityTooLarge)
			return
		}
		signer.RequireStaticBearer()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case largeSlots <- struct{}{}:
				defer func() { <-largeSlots }()
				serve(w, r)
			default:
				w.Header().Set("Retry-After", "60")
				http.Error(w, "another large object is being served", http.StatusServiceUnavailable)
			}
		})).ServeHTTP(w, r)
	})
}

// writeRateLimited answers a provider's rate limit as a 429, so a client that must
// back off can tell it from an ordinary failure.
func writeRateLimited(w http.ResponseWriter, err error) bool {
	limited, ok := errors.AsType[*objectstore.RateLimitedError](err)
	if !ok {
		return false
	}
	if limited.RetryAfter != "" {
		w.Header().Set("Retry-After", limited.RetryAfter)
	}
	http.Error(w, "storage provider rate limited", http.StatusTooManyRequests)
	return true
}

func serveObject(w http.ResponseWriter, r *http.Request, store objectstore.ObjectStore, ref objectstore.StoredObject, meta objectstore.ObjectMetadata, logger *slog.Logger) {
	contentType := meta.ContentType
	filename := meta.Filename
	size := meta.SizeBytes
	if exportMime, ok := objectstore.GoogleNativeExportMime(contentType); ok {
		filename = objectstore.GoogleNativeExportFilename(contentType, filename)
		contentType = exportMime
		size = 0 // Drive's size for a native file is not its export's
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	setHeaders := func(size int64) {
		w.Header().Set("Content-Type", contentType)
		// no-transform: these are stored originals, checked against their
		// SHA-256. Without it Cloudflare adds its analytics script to HTML.
		w.Header().Set("Cache-Control", "private, no-store, no-transform")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if filename != "" {
			w.Header().Set("Content-Disposition", mime.FormatMediaType("inline", map[string]string{"filename": filename}))
		}
		if size > 0 {
			w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		}
	}
	if r.Method == http.MethodHead {
		setHeaders(size)
		w.WriteHeader(http.StatusOK)
		return
	}
	stream, err := objectstore.OpenObject(r.Context(), store, ref)
	if errors.Is(err, objectstore.ErrPolicyBlocked) {
		logger.WarnContext(r.Context(), "object download blocked by policy", "path", r.URL.Path, "error", err)
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	if writeRateLimited(w, err) {
		return
	}
	if err != nil {
		logger.ErrorContext(r.Context(), "object download failed", "path", r.URL.Path, "error", err)
		message := "object store error"
		if errors.Is(err, objectstore.ErrNotFileContent) {
			message = "the provider returned a web page instead of the file"
		}
		http.Error(w, message, http.StatusBadGateway)
		return
	}
	defer stream.Body.Close()
	setHeaders(stream.SizeBytes)
	if _, err := io.Copy(w, stream.Body); err != nil {
		logger.WarnContext(r.Context(), "object download cut short", "path", r.URL.Path, "error", err)
		// The status is already sent. Aborting the connection is the only way
		// to keep a truncated body from looking complete.
		panic(http.ErrAbortHandler)
	}
}
