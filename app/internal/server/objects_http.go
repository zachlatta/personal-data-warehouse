package server

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/objectstore"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pageheaders"
)

const objectsPathPrefix = "/objects/"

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
// The file is served as a file, not as a page of the app: passive types may
// show in the browser, every other type downloads (pageheaders.SetStoredFile).
func objectDownloadHandler(store objectstore.ObjectStore, driveStores map[string]objectstore.ObjectStore, signer *pdwauth.Service, maxBytes int64, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Every reply here, an error included, is sandboxed.
		w.Header().Set("Content-Security-Policy", pageheaders.StoredFilePolicy)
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
		if err != nil {
			logger.ErrorContext(r.Context(), "object metadata fetch failed", "path", r.URL.Path, "error", err)
			http.Error(w, "object store error", http.StatusBadGateway)
			return
		}
		if maxBytes > 0 && meta.SizeBytes > maxBytes {
			http.Error(w, "object too large to serve", http.StatusRequestEntityTooLarge)
			return
		}
		contentType := meta.ContentType
		filename := meta.Filename
		if exportMime, ok := objectstore.GoogleNativeExportMime(contentType); ok {
			filename = objectstore.GoogleNativeExportFilename(contentType, filename)
			contentType = exportMime
		}
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		w.Header().Set("Content-Type", contentType)
		// no-transform: these are stored originals, checked against their
		// SHA-256. Without it Cloudflare adds its analytics script to HTML.
		w.Header().Set("Cache-Control", "private, no-store, no-transform")
		pageheaders.SetStoredFile(w, contentType, filename)
		if meta.SizeBytes > 0 {
			w.Header().Set("Content-Length", strconv.FormatInt(meta.SizeBytes, 10))
		}
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		data, err := selectedStore.GetObject(r.Context(), ref)
		if errors.Is(err, objectstore.ErrPolicyBlocked) {
			logger.WarnContext(r.Context(), "object download blocked by policy", "path", r.URL.Path, "error", err)
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
		if err != nil {
			logger.ErrorContext(r.Context(), "object download failed", "path", r.URL.Path, "error", err)
			http.Error(w, "object store error", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
	})
}
