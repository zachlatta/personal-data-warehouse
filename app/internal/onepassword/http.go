package onepassword

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

const (
	// APIPath is the admin HTTP API mounted under /connections for managing
	// 1Password Service Account connections.
	APIPath = "/api/connections/onepassword"
)

type summary struct {
	Name          string    `json:"name"`
	Enabled       bool      `json:"enabled"`
	AllClients    bool      `json:"all_clients"`
	Clients       []string  `json:"clients"`
	AllowedVaults []string  `json:"allowed_vaults"`
	Status        string    `json:"status"`
	VaultCount    int       `json:"vault_count"`
	Vaults        []Vault   `json:"vaults"`
	Version       int64     `json:"version"`
	HasToken      bool      `json:"has_token"`
	LastError     string    `json:"last_error"`
	LastCheckedAt time.Time `json:"last_checked_at"`
}

func summarize(c record) summary {
	clients := c.Clients
	if clients == nil {
		clients = []string{}
	}
	allowedVaults := c.AllowedVaults
	if allowedVaults == nil {
		allowedVaults = []string{}
	}
	vaults := c.Vaults
	if vaults == nil {
		vaults = []Vault{}
	}
	return summary{
		Name:          c.Name,
		Enabled:       c.Enabled,
		AllClients:    c.AllClients,
		Clients:       clients,
		AllowedVaults: allowedVaults,
		Status:        c.Status,
		VaultCount:    len(vaults),
		Vaults:        vaults,
		Version:       c.Version,
		HasToken:      c.ServiceAccountToken != "",
		LastError:     c.LastError,
		LastCheckedAt: c.LastCheckedAt,
	}
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func failure(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func decode(w http.ResponseWriter, r *http.Request, value any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return errors.New("invalid request JSON")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("request must contain one JSON object")
	}
	return nil
}

func normalizeVaultList(vaults []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(vaults))
	for _, v := range vaults {
		v = strings.TrimSpace(v)
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

func validateServiceAccountToken(token string) error {
	token = strings.TrimSpace(token)
	if token == "" {
		return errors.New("service_account_token is required")
	}
	if strings.ContainsAny(token, " \t\r\n") {
		return errors.New("service_account_token must not contain whitespace")
	}
	return nil
}

// Register mounts the 1Password connection admin API on mux. Only the master
// secret (PDW_SECRET_TOKEN, ScopeRoot) may administer 1Password connections.
func (s *Service) Register(mux *http.ServeMux, protect func(http.Handler) http.Handler) {
	admin := func(h http.Handler) http.Handler {
		return protect(pdwauth.RequireRoot(h))
	}
	mux.Handle(APIPath, admin(http.HandlerFunc(s.connections)))
	mux.Handle(APIPath+"/", admin(http.HandlerFunc(s.connection)))
}

func (s *Service) connections(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		records, err := s.store.List(r.Context())
		if err != nil {
			failure(w, http.StatusServiceUnavailable, "1Password connection store unavailable")
			return
		}
		result := make([]summary, 0, len(records))
		for _, c := range records {
			result = append(result, summarize(c))
		}
		writeJSON(w, http.StatusOK, map[string]any{"connections": result})
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, POST")
		failure(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var input struct {
		Name                string   `json:"name"`
		ServiceAccountToken string   `json:"service_account_token"`
		AllowedVaults       []string `json:"allowed_vaults"`
		AllClients          bool     `json:"all_clients"`
		Clients             []string `json:"clients"`
	}
	if err := decode(w, r, &input); err != nil {
		failure(w, http.StatusBadRequest, err.Error())
		return
	}
	if !namePattern.MatchString(input.Name) || strings.Contains(input.Name, "__") {
		failure(w, http.StatusBadRequest, "name must start with a lowercase letter, end with a letter or digit, use only lowercase letters, digits or single underscores, and be at most 24 characters")
		return
	}
	if err := validateServiceAccountToken(input.ServiceAccountToken); err != nil {
		failure(w, http.StatusBadRequest, err.Error())
		return
	}
	for _, client := range input.Clients {
		if _, ok := pdwauth.ValidateClientName(client); !ok {
			failure(w, http.StatusBadRequest, "invalid client name")
			return
		}
	}
	token := strings.TrimSpace(input.ServiceAccountToken)
	allowedVaults := normalizeVaultList(input.AllowedVaults)
	var out summary
	err := s.store.Update(r.Context(), input.Name, func(c *record) error {
		if c.Version > 0 && !c.Deleted {
			return errors.New("a 1Password connection with this name already exists")
		}
		*c = record{
			Name:                input.Name,
			ServiceAccountToken: token,
			AllowedVaults:       allowedVaults,
			Enabled:             true,
			AllClients:          input.AllClients,
			Clients:             input.Clients,
			Status:              "not_connected",
			Version:             c.Version,
		}
		out = summarize(*c)
		out.Version++
		return nil
	})
	if err != nil {
		failure(w, http.StatusConflict, "could not create 1Password connection; check for a duplicate name and database availability")
		return
	}
	writeJSON(w, http.StatusCreated, out)
}

func (s *Service) connection(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, APIPath+"/"), "/")
	if len(parts) != 2 || !namePattern.MatchString(parts[0]) {
		failure(w, http.StatusNotFound, "1Password connection action not found")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		failure(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	id, action := parts[0], parts[1]
	switch action {
	case "test":
		out, err := s.TestConnection(r.Context(), id)
		if err != nil {
			if errors.Is(err, errConnectionMissing) {
				failure(w, http.StatusNotFound, "1Password connection not found")
				return
			}
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"error":      err.Error(),
				"connection": out,
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "connection": out})
		return
	case "token":
		var input struct {
			Version             int64  `json:"version"`
			ServiceAccountToken string `json:"service_account_token"`
		}
		if err := decode(w, r, &input); err != nil {
			failure(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := validateServiceAccountToken(input.ServiceAccountToken); err != nil {
			failure(w, http.StatusBadRequest, err.Error())
			return
		}
		token := strings.TrimSpace(input.ServiceAccountToken)
		err := s.store.Update(r.Context(), id, func(c *record) error {
			if err := exists(c); err != nil {
				return err
			}
			if c.Version != input.Version {
				return errors.New("connection changed; reload and retry")
			}
			c.ServiceAccountToken = token
			c.Status = "not_connected"
			c.LastError = ""
			return nil
		})
		if err != nil {
			failure(w, http.StatusConflict, "connection changed or is unavailable; reload and retry")
			return
		}
	case "access", "disable", "enable", "remove":
		var input struct {
			Version       int64    `json:"version"`
			AllClients    bool     `json:"all_clients"`
			Clients       []string `json:"clients"`
			AllowedVaults []string `json:"allowed_vaults"`
		}
		if err := decode(w, r, &input); err != nil {
			failure(w, http.StatusBadRequest, err.Error())
			return
		}
		for _, client := range input.Clients {
			if _, ok := pdwauth.ValidateClientName(client); !ok {
				failure(w, http.StatusBadRequest, "invalid client name")
				return
			}
		}
		err := s.store.Update(r.Context(), id, func(c *record) error {
			if err := exists(c); err != nil {
				return err
			}
			if c.Version != input.Version {
				return errors.New("connection changed; reload and retry")
			}
			switch action {
			case "access":
				c.AllClients = input.AllClients
				c.Clients = input.Clients
				c.AllowedVaults = normalizeVaultList(input.AllowedVaults)
			case "disable":
				c.Enabled = false
			case "enable":
				c.Enabled = true
			case "remove":
				*c = record{Name: id, Deleted: true, Version: c.Version}
			}
			return nil
		})
		if err != nil {
			failure(w, http.StatusConflict, "connection changed or is unavailable; reload and retry")
			return
		}
	default:
		failure(w, http.StatusNotFound, "1Password connection action not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}
