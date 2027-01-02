package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/browsersessions/chromium"
)

// The Claude Desktop app is a claude.ai wrapper that keeps no conversation
// transcripts on disk, so there is nothing to tail. What IS local - and only on
// the machine running the desktop app - is the authenticated claude.ai session:
// the app stores (and continuously refreshes) the `sessionKey` cookie, encrypted
// in a Chromium cookie store with an AES key held in the macOS Keychain.
//
// This file is the clientside auth pusher. It decrypts that cookie and ships the
// session credential to the app's credential endpoint, which persists it in
// Postgres; the serverside Dagster poller then uses it to fetch conversations
// (the sessionKey alone authenticates the API, so it works from prod's IP). The
// token rotates ~monthly, so running this on a schedule keeps the server's copy
// fresh.
//
// All local-machine logic lives here in the Go CLI rather than a Python module,
// which is why this is native Go: Keychain via `security`, the Chromium cookie
// store via the macOS-bundled `sqlite3`, and AES/PBKDF2 from the stdlib.

const claudeDesktopSource = "claude-desktop"
const claudeDesktopCredentialEndpoint = "/ingest/claude-desktop/credential"

const (
	defaultClaudeCookiesPath     = "Library/Application Support/Claude/Cookies"
	defaultClaudeKeychainService = "Claude Safe Storage"
	defaultClaudeKeychainAccount = "Claude Key"
)

type claudeCredential struct {
	Account    string `json:"account"`
	SessionKey string `json:"session_key"`
	OrgID      string `json:"org_id"`
	CapturedAt string `json:"captured_at"`
}

// runClaudeDesktopAuth extracts the claude.ai session credential from the local
// Claude Desktop app and pushes it to the warehouse app.
func runClaudeDesktopAuth(args []string, stdout, stderr io.Writer, getenv func(string) string, flagBaseURL, flagToken string) int {
	fs := flag.NewFlagSet("pdw ingest claude-desktop", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dryRun := fs.Bool("dry-run", false, "decrypt and print what would be pushed without contacting the app")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	account := resolveClaudeDesktopAccount(getenv)
	if account == "" {
		fmt.Fprintln(stderr, "pdw ingest claude-desktop: set CLAUDE_DESKTOP_ACCOUNT (or GMAIL_ACCOUNTS) so the credential can be keyed to an account")
		return 2
	}

	cookiesPath := strings.TrimSpace(getenv("CLAUDE_DESKTOP_COOKIES_PATH"))
	if cookiesPath == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			fmt.Fprintf(stderr, "pdw ingest claude-desktop: cannot resolve home dir: %v\n", err)
			return 1
		}
		cookiesPath = filepath.Join(home, defaultClaudeCookiesPath)
	}
	service := firstNonEmpty(strings.TrimSpace(getenv("CLAUDE_DESKTOP_KEYCHAIN_SERVICE")), defaultClaudeKeychainService)
	keyAccount := firstNonEmpty(strings.TrimSpace(getenv("CLAUDE_DESKTOP_KEYCHAIN_ACCOUNT")), defaultClaudeKeychainAccount)
	orgOverride := strings.TrimSpace(getenv("CLAUDE_DESKTOP_ORG_ID"))

	sessionKey, orgID, err := extractClaudeSession(cookiesPath, service, keyAccount, orgOverride)
	if err != nil {
		fmt.Fprintf(stderr, "pdw ingest claude-desktop: %v\n", err)
		return 1
	}

	if *dryRun {
		fmt.Fprintf(stdout, "Claude Desktop auth dry-run: account=%s org_id=%s session_key=%s... (%d chars)\n",
			account, orgID, truncate(sessionKey, 12), len(sessionKey))
		return 0
	}

	baseURL, token := resolveIngestWarehouse(getenv, flagBaseURL, flagToken)
	if baseURL == "" || token == "" {
		fmt.Fprintln(stderr, "pdw ingest claude-desktop: warehouse URL and token are required (run `pdw login` or set PDW_API_URL + PDW_SECRET_TOKEN)")
		return 1
	}

	cred := claudeCredential{
		Account:    account,
		SessionKey: sessionKey,
		OrgID:      orgID,
		CapturedAt: time.Now().UTC().Format(time.RFC3339),
	}
	if err := pushClaudeCredential(baseURL, token, cred); err != nil {
		fmt.Fprintf(stderr, "pdw ingest claude-desktop: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "Claude Desktop credential pushed: account=%s org_id=%s\n", account, orgID)
	return 0
}

// resolveClaudeDesktopAccount mirrors the Python load_settings account chain so
// the credential row is keyed identically to what the serverside poller reads.
func resolveClaudeDesktopAccount(getenv func(string) string) string {
	for _, key := range []string{"CLAUDE_DESKTOP_ACCOUNT", "AGENT_SESSIONS_ACCOUNT", "APPLE_MESSAGES_ACCOUNT", "VOICE_MEMOS_ACCOUNT"} {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
	}
	for _, entry := range strings.Split(getenv("GMAIL_ACCOUNTS"), ",") {
		if v := strings.TrimSpace(entry); v != "" {
			return v
		}
	}
	return ""
}

// claudeKeychainPassword is replaced in tests.
var claudeKeychainPassword = chromium.SecurityFindGenericPassword

// extractClaudeSession decrypts the Claude Desktop cookie jar and returns the
// sessionKey plus the resolved org id (override wins over the lastActiveOrg
// cookie).
func extractClaudeSession(cookiesPath, keychainService, keychainAccount, orgOverride string) (sessionKey, orgID string, err error) {
	password, err := claudeKeychainPassword(keychainService, keychainAccount)
	if err != nil {
		return "", "", fmt.Errorf("could not read Keychain item %q/%q; is the Claude Desktop app installed and logged in? (%w)", keychainService, keychainAccount, err)
	}
	if _, err := os.Stat(cookiesPath); err != nil {
		return "", "", fmt.Errorf("Claude Desktop cookie store not found at %s", cookiesPath)
	}
	cookies, err := chromium.ReadCookiesForHost(cookiesPath, chromium.DeriveKey(password), "claude.ai")
	if err != nil {
		return "", "", err
	}
	if len(cookies) == 0 {
		return "", "", fmt.Errorf("no claude.ai cookies found in %s; log into the Claude Desktop app first", cookiesPath)
	}
	sessionKey = strings.TrimSpace(cookies["sessionKey"])
	if sessionKey == "" {
		return "", "", fmt.Errorf("claude.ai sessionKey cookie is missing or empty; log into the Claude Desktop app")
	}
	orgID = firstNonEmpty(orgOverride, strings.TrimSpace(cookies["lastActiveOrg"]))
	if orgID == "" {
		return "", "", fmt.Errorf("could not determine the claude.ai organization id (lastActiveOrg cookie missing); set CLAUDE_DESKTOP_ORG_ID")
	}
	return sessionKey, orgID, nil
}

// pushClaudeCredential signs and POSTs the credential to the app's credential
// endpoint, using the same object-upload HMAC scheme as the other ingest calls
// (the signature binds endpoint + body sha + expiry).
func pushClaudeCredential(baseURL, token string, cred claudeCredential) error {
	body, err := json.Marshal(cred)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(body)
	sha := hex.EncodeToString(sum[:])
	exp := time.Now().Add(15 * time.Minute)
	signer := pdwauth.NewService([]byte(token), time.Now)
	sig := signer.SignObjectUpload(claudeDesktopCredentialEndpoint, sha, exp)

	url := fmt.Sprintf("%s%s?content_sha256=%s&exp=%d&sig=%s",
		strings.TrimRight(baseURL, "/"), claudeDesktopCredentialEndpoint, sha, exp.Unix(), sig)
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("credential push request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("credential push rejected (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
