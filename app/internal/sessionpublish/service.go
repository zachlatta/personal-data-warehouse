package sessionpublish

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

const maxBodyBytes = 1 << 20 // session credentials are small; cap defensively.

// Handler verifies the upload signature and persists the credential. It reuses
// the generic object-upload signing scheme (HMAC over endpoint + body sha + exp).
func Handler(site Site, store Store, signer *pdwauth.Service, now func() time.Time, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		declaredSHA := q.Get("content_sha256")
		if err := signer.VerifyObjectUpload(site.Endpoint, declaredSHA, q.Get("exp"), q.Get("sig")); err != nil {
			logger.WarnContext(r.Context(), site.Name+" session upload link rejected", "error", err)
			http.Error(w, "invalid or expired upload link", http.StatusForbidden)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
		if err != nil {
			http.Error(w, "could not read body", http.StatusBadRequest)
			return
		}
		if len(body) > maxBodyBytes {
			http.Error(w, "credential too large", http.StatusRequestEntityTooLarge)
			return
		}
		sum := sha256.Sum256(body)
		if hex.EncodeToString(sum[:]) != declaredSHA {
			http.Error(w, "content_sha256 does not match body", http.StatusBadRequest)
			return
		}
		account, sessionKey, credential, err := site.parse(body)
		if err != nil {
			http.Error(w, "invalid JSON body", http.StatusBadRequest)
			return
		}
		missing := account == ""
		for _, field := range site.Required {
			missing = missing || credential[field] == ""
		}
		if missing {
			http.Error(w, "account, "+strings.Join(site.Required, " and ")+" are required", http.StatusBadRequest)
			return
		}
		if site.Validate != nil {
			if err := site.Validate(credential); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		ack, err := store.Upsert(r.Context(), account, sessionKey, credential, now())
		if err != nil {
			logger.ErrorContext(r.Context(), site.Name+" session upsert failed", "error", err)
			http.Error(w, "could not store session", http.StatusBadGateway)
			return
		}
		logger.InfoContext(r.Context(), site.Name+" session published", "ack", ack)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ack)
	})
}

// parse reads the declared fields and ignores any other.
func (site Site) parse(body []byte) (account, sessionKey string, credential Credential, err error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return "", "", nil, err
	}
	text := func(field string) (value string) {
		if message, ok := raw[field]; ok && err == nil {
			err = json.Unmarshal(message, &value)
		}
		return value
	}
	credential = Credential{}
	for _, field := range site.Fields {
		credential[field] = text(field)
	}
	account, sessionKey = text("account"), text("session_key")
	if sessionKey == "" {
		sessionKey = "default"
	}
	return account, sessionKey, credential, err
}
