package main

// pdw approval-token: ask Zach for a temporary mutation approval token,
// claim it, and decide mutation requests with it inside the bounds he
// granted (app/internal/mutations/approval_tokens.go,
// docs/agents/access-tokens.md).
//
// The two secrets never reach stdout or stderr. The claim secret
// (pdwac_<id>_<secret>) and the approval token (pdwat_<id>_<secret>) live in
// $XDG_CONFIG_HOME/pdw/approval-tokens/ (directory 0700, files 0600) as
// <id>.claim and <id>.token, and --output json drops them from what the
// server answered.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/cliclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/cliconfig"
)

const approvalTokenUsage = `usage: pdw approval-token <command> [flags]

A temporary approval token works one of two ways, inside the scope, caps and
TTL Zach granted, without the master secret:
  auto_approve  for your own scoped task: once claimed, every propose_mutation
                you make inside the grant lands approved at once; anything
                outside it, or over its caps, waits for Zach as usual.
  approve, reject, trim, cancel, supersede
                for delegated review of requests (usually other agents'):
                decide each one with the commands below.
Ask, wait for Zach, claim, then propose or decide. The claim secret and the
token are saved under $XDG_CONFIG_HOME/pdw/approval-tokens/ (mode 0600) and
are never printed.

Ask, withdraw and claim (the configured login):
  pdw approval-token request --actions auto_approve|approve,reject,trim,... --reason TEXT|@FILE|-
        [--scope request|operations|providers|all_standard]
        [--request ID | --operation OP ... | --provider P ...]
        [--allow OP:DIMENSION=VALUE ...] [--allow-high-risk-payload OP ...]
        [--account A ...] [--proposer-token ID ...] [--proposer-principal workflow:ID|bot:ID ...]
        [--exclude-self] [--max-approvals N] [--max-mutations N]
        [--max-mutations-per-request N] [--ttl 1h]
        [--replaces OLD_ID --replaces-reason TEXT|@FILE|-] [--wait 10m] [--output text|json]
        --scope is inferred from --request, --operation or --provider. An
        explicit opt-in operation (sending, sharing, deleting) is granted only
        when named with --operation and confirmed by Zach. A standard
        operation's escalated payloads (a calendar event that emails its
        attendees, a filter that trashes mail, a contact delete) need
        --allow-high-risk-payload OP for an OP named with --operation, and
        Zach's confirmation. --allow limits an --operation to a named target;
        repeat it for more values. Ask for the narrowest target you need:
          --allow android_messages.send_message:recipient=+15555550123
          --allow apple_messages.send_message:recipient=+15555550123
          --allow gmail.send_email:recipient=user@example.com
          --allow slack.send_message:conversation=C0123456789  (or user=U...)
          --allow google_drive.add_permission:file=ID  (and grantee=EMAIL)
          --allow calendar.create_event:attendee=EMAIL
          --allow resideo.set_thermostat:temperature=55-72  (and device=DEVICE_ID)
        A limited calendar.update_event emails nobody: it needs send_updates none.
        Every target of a mutation must be listed (each member of a group, and
        to, cc and bcc of every email variant), or it waits for Zach.
        auto_approve takes neither --request nor
        --exclude-self, and needs an agent token, not the master secret.
        --replaces withdraws a still-pending earlier request in the same
        transaction (or links a closed one) so Zach never reviews both.
  pdw approval-token withdraw ID --reason TEXT|@FILE|- [--replaced-by NEW_ID] [--output text|json]
        Takes back a pending request on the requester's behalf and removes its
        local .claim file.
  pdw approval-token claim ID [--wait 10m] [--output text|json]
        Exit 0 once claimed, 3 while Zach has not decided, 1 when refused.

Use the token (it authenticates as "<client>:pdwat_..."; never the master secret):
  pdw approval-token status
  pdw approval-token list [--status pending_review,...] [--eligible] [--limit N]
  pdw approval-token show REQUEST_ID [--offset N] [--limit N]
  pdw approval-token approve REQUEST_ID [--expected-revision N]
  pdw approval-token reject REQUEST_ID --reason TEXT|@FILE|- [--expected-revision N]
  pdw approval-token remove|restore REQUEST_ID MUTATION_ID [--expected-revision N]
  pdw approval-token cancel REQUEST_ID --reason TEXT|@FILE|- [--expected-revision N]
  pdw approval-token supersede REQUEST_ID --by REPLACEMENT_ID [--expected-revision N]
  pdw approval-token revoke
        Revokes the token on the server and deletes its local file.
  Each takes --output text|json and picks the token from PDW_APPROVAL_TOKEN,
  then --token-file PATH, then --token ID (a saved token's id or a unique
  prefix), then the only saved token.

Review (a reviewer or the master secret):
  pdw approval-token admin list [--status pending,active,...] [--limit N]
  pdw approval-token admin revoke ID [--reason TEXT]
`

const (
	approvalTokenEnv          = "PDW_APPROVAL_TOKEN"
	approvalTokenRequestsPath = "/api/approval-token-requests"
	approvalTokenSurfacePath  = "/api/approval-token"
	approvalTokensAdminPath   = "/api/mutations/approval-tokens"
	approvalTokenSecretPrefix = "pdwat_"
	approvalClaimSecretPrefix = "pdwac_"
	approvalTokenFileExt      = ".token"
	approvalClaimFileExt      = ".claim"
	approvalCallTimeout       = 30 * time.Second
	approvalExitPending       = 3
)

// The claim poll's bounded backoff; tests shorten it.
var (
	approvalClaimPollInitial = 2 * time.Second
	approvalClaimPollMax     = 5 * time.Second
)

// approvalTokenIDPattern is newApprovalTokenID's shape: 16 lowercase base32
// characters. A server-supplied id is checked against it before it names a
// file.
var approvalTokenIDPattern = regexp.MustCompile(`^[a-z2-7]{16}$`)

// targetAllowance collects --allow OP:DIMENSION=VALUE into the request's
// constraints. A value is taken whole, never split on commas. Which
// operations, dimensions and values exist is the server's to say.
type targetAllowance map[string]map[string][]string

func (a targetAllowance) String() string { return "" }

func (a targetAllowance) Set(raw string) error {
	target, value, hasValue := strings.Cut(raw, "=")
	op, dimension, hasDimension := strings.Cut(target, ":")
	op, dimension, value = strings.TrimSpace(op), strings.TrimSpace(dimension), strings.TrimSpace(value)
	if !hasValue || !hasDimension || op == "" || dimension == "" || value == "" {
		return errors.New("want OPERATION:DIMENSION=VALUE, for example android_messages.send_message:recipient=+15555550123")
	}
	if a[op] == nil {
		a[op] = map[string][]string{}
	}
	a[op][dimension] = append(a[op][dimension], value)
	return nil
}

// approvalCommand is one parsed invocation's shared state.
type approvalCommand struct {
	name   string
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
	getenv func(string) string
	cfg    resolvedConfig
	dir    string
}

func runApprovalToken(args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string, flagBase, flagClient, flagToken string) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, approvalTokenUsage)
		return 2
	}
	sub, rest := args[0], args[1:]
	cmd := &approvalCommand{name: sub, stdin: stdin, stdout: stdout, stderr: stderr, getenv: getenv}
	if sub == "admin" {
		if len(rest) == 0 {
			fmt.Fprint(stderr, approvalTokenUsage)
			return 2
		}
		cmd.name = "admin " + rest[0]
	}
	dir, err := approvalTokenDir(getenv)
	if err != nil {
		return cmd.fail(err)
	}
	cmd.dir = dir
	cmd.cfg = resolveConfigLoose(flagBase, flagClient, flagToken, getenv)
	switch sub {
	case "request":
		return cmd.request(rest)
	case "withdraw":
		return cmd.withdraw(rest)
	case "claim":
		return cmd.claim(rest)
	case "status":
		return cmd.status(rest)
	case "list":
		return cmd.list(rest)
	case "show":
		return cmd.show(rest)
	case "approve", "reject", "cancel", "supersede":
		return cmd.decide(sub, rest)
	case "remove", "restore":
		return cmd.trim(sub, rest)
	case "revoke":
		return cmd.revoke(rest)
	case "admin":
		switch rest[0] {
		case "list":
			return cmd.adminList(rest[1:])
		case "revoke":
			return cmd.adminRevoke(rest[1:])
		}
		fmt.Fprintf(stderr, "pdw approval-token admin: unknown subcommand %q; admin list or admin revoke\n", rest[0])
		return 2
	default:
		fmt.Fprintf(stderr, "pdw approval-token: unknown subcommand %q\n", sub)
		fmt.Fprint(stderr, approvalTokenUsage)
		return 2
	}
}

// --- configuration, files and the token -----------------------------------

// approvalTokenDir is approval-tokens/ beside the login's config.json, so it
// follows cliconfig's XDG/HOME resolution ($XDG_CONFIG_HOME/pdw/...).
func approvalTokenDir(getenv func(string) string) (string, error) {
	cfgPath, err := cliconfig.Path(getenv)
	if err != nil {
		return "", fmt.Errorf("cannot find the approval token directory: %w", err)
	}
	return filepath.Join(filepath.Dir(cfgPath), "approval-tokens"), nil
}

// It refuses a symlink at dir (before and after creating it), so a planted
// link cannot redirect the secrets into a directory someone else reads.
func ensurePrivateDir(dir string) error {
	if err := refuseSymlinkDir(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := refuseSymlinkDir(dir); err != nil {
		return err
	}
	return os.Chmod(dir, 0o700)
}

// refuseSymlinkDir is nil only for a real directory at dir (os.Lstat, so a
// symlink is never followed).
func refuseSymlinkDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s is a symlink; refusing to keep approval token secrets there", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	return nil
}

// writeSecretFile writes content to dir/name, mode 0600, atomically: a
// reader sees the old file or the whole new one.
func writeSecretFile(dir, name, content string) (string, error) {
	if err := ensurePrivateDir(dir); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, "."+name+".tmp-*")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		cleanup()
		return "", err
	}
	if _, err := tmp.WriteString(content + "\n"); err != nil {
		_ = tmp.Close()
		cleanup()
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return "", err
	}
	path := filepath.Join(dir, name)
	if err := os.Rename(tmpName, path); err != nil {
		cleanup()
		return "", err
	}
	return path, nil
}

// savedIDs lists the ids that have an <id><ext> file, sorted.
func savedIDs(dir, ext string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var ids []string
	for _, entry := range entries {
		if id, ok := strings.CutSuffix(entry.Name(), ext); ok && entry.Type().IsRegular() && approvalTokenIDPattern.MatchString(id) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// matchSavedID resolves an id or a unique prefix of one against the saved
// <id><ext> files.
func matchSavedID(dir, ext, want, kind string) (string, error) {
	want = strings.ToLower(strings.TrimSpace(want))
	ids := savedIDs(dir, ext)
	if slices.Contains(ids, want) {
		return want, nil
	}
	var matches []string
	for _, id := range ids {
		if want != "" && strings.HasPrefix(id, want) {
			matches = append(matches, id)
		}
	}
	switch len(matches) {
	case 1:
		return matches[0], nil
	case 0:
		return "", fmt.Errorf("no saved %s matches %q in %s (saved: %s)", kind, want, dir, listOrNone(ids))
	}
	return "", fmt.Errorf("%q matches more than one saved %s (%s); give more of the id", want, kind, strings.Join(matches, ", "))
}

func listOrNone(ids []string) string {
	if len(ids) == 0 {
		return "none"
	}
	return strings.Join(ids, ", ")
}

// readSecret reads a saved secret and checks its prefix without ever
// echoing what the file holds.
func readSecret(path, prefix, kind string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	secret := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(secret, prefix) {
		return "", fmt.Errorf("%s does not hold %s (%s...)", path, kind, prefix)
	}
	return secret, nil
}

// approvalSecretID is the <id> of <prefix><id>_<secret>.
func approvalSecretID(raw, prefix string) string {
	rest, _ := strings.CutPrefix(raw, prefix)
	id, _, _ := strings.Cut(rest, "_")
	return id
}

// resolveApprovalToken picks the approval token: PDW_APPROVAL_TOKEN, then
// --token-file, then --token (a saved id or unique prefix), then the only
// saved token.
func (c *approvalCommand) resolveApprovalToken(tokenFile, tokenID string) (string, error) {
	if raw := strings.TrimSpace(c.getenv(approvalTokenEnv)); raw != "" {
		if !strings.HasPrefix(raw, approvalTokenSecretPrefix) {
			return "", fmt.Errorf("%s does not hold an approval token (%s...)", approvalTokenEnv, approvalTokenSecretPrefix)
		}
		return raw, nil
	}
	if path := strings.TrimSpace(tokenFile); path != "" {
		return readSecret(path, approvalTokenSecretPrefix, "an approval token")
	}
	if strings.TrimSpace(tokenID) != "" {
		id, err := matchSavedID(c.dir, approvalTokenFileExt, tokenID, "approval token")
		if err != nil {
			return "", err
		}
		return readSecret(filepath.Join(c.dir, id+approvalTokenFileExt), approvalTokenSecretPrefix, "an approval token")
	}
	ids := savedIDs(c.dir, approvalTokenFileExt)
	switch len(ids) {
	case 1:
		return readSecret(filepath.Join(c.dir, ids[0]+approvalTokenFileExt), approvalTokenSecretPrefix, "an approval token")
	case 0:
		return "", fmt.Errorf("no approval token: set %s, pass --token-file PATH, or claim one (pdw approval-token request, then claim); none is saved in %s", approvalTokenEnv, c.dir)
	}
	return "", fmt.Errorf("%d approval tokens are saved (%s); pick one with --token ID", len(ids), strings.Join(ids, ", "))
}

// resolveConfigLoose is resolveConfig without its refusal: the token surface
// needs only a URL, the request and admin calls the login's token too.
func resolveConfigLoose(flagBase, flagClient, flagToken string, getenv func(string) string) resolvedConfig {
	rc, _ := resolveConfig(flagBase, flagClient, flagToken, getenv)
	return rc
}

// staticClient is the login's client, for request, claim and admin.
func (c *approvalCommand) staticClient() (*cliclient.Client, error) {
	var missing []string
	if strings.TrimSpace(c.cfg.baseURL) == "" {
		missing = append(missing, "warehouse URL (--base-url, PDW_API_URL, or `pdw login`)")
	}
	if strings.TrimSpace(c.cfg.token) == "" {
		missing = append(missing, "bearer token (--token before the command, PDW_SECRET_TOKEN, or `pdw login`)")
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("not configured: %s", strings.Join(missing, "; "))
	}
	client, err := cliclient.New(c.cfg.baseURL, c.cfg.clientName, c.cfg.token)
	if err != nil {
		return nil, err
	}
	client.SetTraceID(resolveTraceID(c.getenv))
	return client, nil
}

// tokenClient authenticates as "<client>:pdwat_..." and nothing else.
func (c *approvalCommand) tokenClient(tokenFile, tokenID string) (*cliclient.Client, string, error) {
	if strings.TrimSpace(c.cfg.baseURL) == "" {
		return nil, "", errors.New("not configured: warehouse URL (--base-url, PDW_API_URL, or `pdw login`)")
	}
	raw, err := c.resolveApprovalToken(tokenFile, tokenID)
	if err != nil {
		return nil, "", err
	}
	client, err := cliclient.New(c.cfg.baseURL, c.cfg.clientName, raw)
	if err != nil {
		return nil, "", err
	}
	client.SetTraceID(resolveTraceID(c.getenv))
	return client, approvalSecretID(raw, approvalTokenSecretPrefix), nil
}

// --- flags, input and output -----------------------------------------------

type approvalFlags struct {
	fs        *flag.FlagSet
	output    *string
	tokenFile *string
	tokenID   *string
}

func (c *approvalCommand) flags(tokenSurface bool) approvalFlags {
	fs := flag.NewFlagSet("approval-token "+c.name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := approvalFlags{fs: fs, output: fs.String("output", "text", "text or json")}
	if tokenSurface {
		f.tokenFile = fs.String("token-file", "", "read the approval token from this file")
		f.tokenID = fs.String("token", "", "a saved approval token's id or unique prefix")
	}
	return f
}

// parse reads flags wherever they appear and checks the positional count.
func (c *approvalCommand) parse(f approvalFlags, args []string, positionals int) ([]string, bool) {
	ordered, err := flagsFirst(f.fs, args, "approval-token")
	if err == nil {
		err = f.fs.Parse(ordered)
	}
	if err != nil {
		fmt.Fprintf(c.stderr, "pdw approval-token %s: %v\n", c.name, err)
		return nil, false
	}
	if *f.output != "text" && *f.output != "json" {
		fmt.Fprintf(c.stderr, "pdw approval-token %s: --output must be text or json\n", c.name)
		return nil, false
	}
	if f.fs.NArg() != positionals {
		fmt.Fprintf(c.stderr, "pdw approval-token %s: want %d argument(s), got %d; see pdw approval-token --help\n", c.name, positionals, f.fs.NArg())
		return nil, false
	}
	return f.fs.Args(), true
}

func (f approvalFlags) tokenArgs() (string, string) {
	return derefFlag(f.tokenFile), derefFlag(f.tokenID)
}

func derefFlag(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// maxReasonFileBytes bounds --reason @FILE: a reason is a sentence or two,
// so a bigger file is almost certainly the wrong one.
const maxReasonFileBytes = 4 << 10

// readReasonFile reads --reason @FILE: at most maxReasonFileBytes of text,
// never a binary (a NUL byte).
func readReasonFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read --reason file: %w", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxReasonFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read --reason file: %w", err)
	}
	if len(raw) > maxReasonFileBytes {
		return nil, fmt.Errorf("--reason file %s is larger than %d bytes; a reason is a sentence or two", path, maxReasonFileBytes)
	}
	if bytes.IndexByte(raw, 0) >= 0 {
		return nil, fmt.Errorf("--reason file %s holds binary data (a NUL byte); give a text file", path)
	}
	return raw, nil
}

// readReasonArg reads --reason: literal text, @FILE, or - for stdin.
func readReasonArg(value string, stdin io.Reader) (string, error) {
	var text string
	switch {
	case value == "-":
		raw, err := io.ReadAll(io.LimitReader(stdin, 64<<10))
		if err != nil {
			return "", fmt.Errorf("read --reason from stdin: %w", err)
		}
		text = string(raw)
	case strings.HasPrefix(value, "@"):
		raw, err := readReasonFile(value[1:])
		if err != nil {
			return "", err
		}
		text = string(raw)
	default:
		text = value
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return "", errors.New("--reason is required (text, @FILE or - for stdin)")
	}
	return text, nil
}

// parseWaitDuration takes a Go duration or whole days (7d).
func parseWaitDuration(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	if days, ok := strings.CutSuffix(raw, "d"); ok {
		n, err := strconv.Atoi(days)
		if err != nil || n < 0 {
			return 0, fmt.Errorf("--wait %q: want a duration like 30s, 10m or 1d", raw)
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("--wait %q: want a duration like 30s, 10m or 1d", raw)
	}
	return d, nil
}

func (c *approvalCommand) fail(err error) int {
	fmt.Fprintf(c.stderr, "pdw approval-token %s: %v\n", c.name, err)
	return 2
}

// apiFail prints a server refusal: its "error" text, which for a refused
// action is every reason joined.
func (c *approvalCommand) apiFail(err error, tokenSurface bool) int {
	var apiErr *cliclient.APIError
	if errors.As(err, &apiErr) {
		message := apiErr.Message
		var body struct {
			Error string `json:"error"`
		}
		if json.Unmarshal([]byte(message), &body) == nil && body.Error != "" {
			message = body.Error
		}
		fmt.Fprintf(c.stderr, "pdw approval-token %s: http %d: %s\n", c.name, apiErr.Status, message)
		if tokenSurface && apiErr.Status == http.StatusUnauthorized {
			fmt.Fprintln(c.stderr, "pdw approval-token: the approval token was refused (unknown, expired, revoked or not yet claimed); ask for another with pdw approval-token request")
		}
		return 1
	}
	fmt.Fprintf(c.stderr, "pdw approval-token %s: %v\n", c.name, err)
	return 1
}

// printJSON prints a decoded value, indented.
func (c *approvalCommand) printJSON(value any) int {
	encoded, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		fmt.Fprintf(c.stderr, "pdw approval-token %s: encode: %v\n", c.name, err)
		return 1
	}
	fmt.Fprintln(c.stdout, string(encoded))
	return 0
}

func (c *approvalCommand) printRawJSON(raw []byte) int {
	pretty, err := prettyJSON(raw)
	if err != nil {
		fmt.Fprintf(c.stderr, "pdw approval-token %s: decode response: %v\n", c.name, err)
		return 1
	}
	fmt.Fprintln(c.stdout, pretty)
	return 0
}

func (c *approvalCommand) decode(raw []byte, into any) bool {
	if err := json.Unmarshal(raw, into); err != nil {
		fmt.Fprintf(c.stderr, "pdw approval-token %s: decode response: %v\n", c.name, err)
		return false
	}
	return true
}

// --- wire shapes -----------------------------------------------------------

type approvalSpecView struct {
	Scope                  string   `json:"scope"`
	RequestID              string   `json:"request_id"`
	Operations             []string `json:"operations"`
	Providers              []string `json:"providers"`
	Accounts               []string `json:"accounts"`
	ProposerTokenIDs       []string `json:"proposer_token_ids"`
	ProposerPrincipals     []string `json:"proposer_principals"`
	ExcludeSelf            bool     `json:"exclude_self"`
	HighRiskOperations     []string `json:"high_risk_operations"`
	MaxApprovals           int64    `json:"max_approvals"`
	MaxMutations           int64    `json:"max_mutations"`
	MaxMutationsPerRequest int64    `json:"max_mutations_per_request"`
}

type approvalTargetLine struct {
	Kind string `json:"kind"`
	Text string `json:"text"`
}

type approvalGrantView struct {
	// TargetLines says who or what each high-risk or limited operation
	// reaches, unlimited ones ("any") first.
	TargetLines       []approvalTargetLine `json:"target_lines"`
	Spec              approvalSpecView     `json:"spec"`
	Actions           []string             `json:"actions"`
	TTLSeconds        int64                `json:"ttl_seconds"`
	ConfirmedHighRisk bool                 `json:"confirmed_high_risk"`
	HighRisk          []string             `json:"high_risk"`
	AutoApprove       bool                 `json:"auto_approve"`
}

type approvalTokenView struct {
	ID                  string            `json:"id"`
	Status              string            `json:"status"`
	EffectiveStatus     string            `json:"effective_status"`
	Exhausted           bool              `json:"exhausted"`
	RequestedByClient   string            `json:"requested_by_client"`
	Reason              string            `json:"reason"`
	Requested           approvalGrantView `json:"requested"`
	RequestExpiresAt    *string           `json:"request_expires_at"`
	Granted             approvalGrantView `json:"granted"`
	DecidedAt           *string           `json:"decided_at"`
	DecidedBy           string            `json:"decided_by"`
	DecisionNote        string            `json:"decision_note"`
	ExpiresAt           *string           `json:"expires_at"`
	TokenPrefix         string            `json:"token_prefix"`
	RevokedAt           *string           `json:"revoked_at"`
	RevokeReason        string            `json:"revoke_reason"`
	WithdrawnAt         *string           `json:"withdrawn_at"`
	WithdrawnBy         string            `json:"withdrawn_by"`
	WithdrawReason      string            `json:"withdraw_reason"`
	ReplacesTokenID     string            `json:"replaces_token_id"`
	SupersededByTokenID string            `json:"superseded_by_token_id"`
	ApprovalsUsed       int64             `json:"approvals_used"`
	MutationsUsed       int64             `json:"mutations_used"`
}

type approvalRequestView struct {
	ID                   string   `json:"id"`
	Status               string   `json:"status"`
	Title                string   `json:"title"`
	Reason               string   `json:"reason"`
	Revision             int64    `json:"revision"`
	RequestedBy          string   `json:"requested_by"`
	SupersededBy         string   `json:"superseded_by"`
	MutationCount        int64    `json:"mutation_count"`
	PendingMutationCount int64    `json:"pending_mutation_count"`
	ReviewURL            string   `json:"review_url"`
	Eligible             bool     `json:"eligible"`
	IneligibleReasons    []string `json:"ineligible_reasons"`
	Mutations            []struct {
		ID        string `json:"id"`
		Status    string `json:"status"`
		Operation string `json:"operation"`
		Account   string `json:"account"`
		Title     string `json:"title"`
	} `json:"mutations"`
	MutationsPage *struct {
		Offset     int  `json:"offset"`
		Total      int  `json:"total"`
		NextOffset *int `json:"next_offset"`
	} `json:"mutations_page"`
}

func timeOr(at *string, fallback string) string {
	if at == nil || *at == "" {
		return fallback
	}
	return *at
}

func capText(used, limit int64) string {
	if limit <= 0 {
		return fmt.Sprintf("%d (no cap)", used)
	}
	return fmt.Sprintf("%d/%d", used, limit)
}

func scopeText(spec approvalSpecView) string {
	switch spec.Scope {
	case "request":
		return "request " + spec.RequestID
	case "operations":
		return "operations " + strings.Join(spec.Operations, ", ")
	case "providers":
		return "providers " + strings.Join(spec.Providers, ", ")
	}
	return spec.Scope
}

// printApprovalToken is the human summary of a token: never a secret, since
// the server sends none.
func printApprovalToken(w io.Writer, t approvalTokenView) {
	grant, label := t.Granted, "granted"
	if t.DecidedAt == nil || grant.Spec.Scope == "" {
		grant, label = t.Requested, "requested"
	}
	status := t.EffectiveStatus
	if t.Exhausted {
		status += ", exhausted"
	}
	name := t.ID
	if t.TokenPrefix != "" {
		name += " (" + t.TokenPrefix + ")"
	}
	fmt.Fprintf(w, "Approval token %s: %s\n", name, status)
	if t.ExpiresAt != nil {
		fmt.Fprintf(w, "  expires      %s\n", *t.ExpiresAt)
	} else if t.RequestExpiresAt != nil && t.EffectiveStatus == "pending" {
		fmt.Fprintf(w, "  decide by    %s\n", *t.RequestExpiresAt)
	}
	fmt.Fprintf(w, "  %-12s %s\n", label, scopeText(grant.Spec))
	for _, line := range grant.TargetLines {
		fmt.Fprintf(w, "  targets      %s\n", line.Text)
	}
	if len(grant.Spec.Accounts) > 0 {
		fmt.Fprintf(w, "  accounts     %s\n", strings.Join(grant.Spec.Accounts, ", "))
	}
	if len(grant.Spec.ProposerTokenIDs) > 0 || len(grant.Spec.ProposerPrincipals) > 0 || grant.Spec.ExcludeSelf {
		var parts []string
		parts = append(parts, grant.Spec.ProposerTokenIDs...)
		parts = append(parts, grant.Spec.ProposerPrincipals...)
		if grant.Spec.ExcludeSelf {
			parts = append(parts, "not its own requester")
		}
		fmt.Fprintf(w, "  proposers    %s\n", strings.Join(parts, ", "))
	}
	fmt.Fprintf(w, "  actions      %s\n", strings.Join(grant.Actions, ", "))
	if grant.AutoApprove {
		fmt.Fprintf(w, "  auto approve your own proposals inside this grant land approved\n")
	}
	fmt.Fprintf(w, "  approvals    %s\n", capText(t.ApprovalsUsed, grant.Spec.MaxApprovals))
	fmt.Fprintf(w, "  mutations    %s\n", capText(t.MutationsUsed, grant.Spec.MaxMutations))
	if grant.Spec.MaxMutationsPerRequest > 0 {
		fmt.Fprintf(w, "  per request  at most %d mutations\n", grant.Spec.MaxMutationsPerRequest)
	}
	if len(grant.HighRisk) > 0 {
		fmt.Fprintf(w, "  high risk    %s\n", strings.Join(grant.HighRisk, ", "))
	}
	if len(grant.Spec.HighRiskOperations) > 0 {
		fmt.Fprintf(w, "  payloads     escalated payloads of %s\n", strings.Join(grant.Spec.HighRiskOperations, ", "))
	}
	if t.EffectiveStatus == "revoked" && t.RevokeReason != "" {
		fmt.Fprintf(w, "  revoked      %s\n", t.RevokeReason)
	}
	if t.EffectiveStatus == "withdrawn" && t.WithdrawReason != "" {
		fmt.Fprintf(w, "  withdrawn    %s\n", t.WithdrawReason)
	}
	if t.ReplacesTokenID != "" {
		fmt.Fprintf(w, "  replaces     %s\n", t.ReplacesTokenID)
	}
	if t.SupersededByTokenID != "" {
		fmt.Fprintf(w, "  replaced by  %s\n", t.SupersededByTokenID)
	}
	if t.DecisionNote != "" {
		fmt.Fprintf(w, "  note         %s\n", t.DecisionNote)
	}
}

// --- request and claim -----------------------------------------------------

func (c *approvalCommand) request(args []string) int {
	f := c.flags(false)
	scope := f.fs.String("scope", "", "request, operations, providers or all_standard")
	requestID := f.fs.String("request", "", "the one mutation request the token may decide (scope request)")
	var operations, providers, accounts, proposerTokens, proposerPrincipals, actions, highRisk stringList
	f.fs.Var(&operations, "operation", "an operation the token may decide (repeatable, comma-separated)")
	f.fs.Var(&highRisk, "allow-high-risk-payload", "an --operation whose escalated payloads (emailing attendees, sharing, trashing, deleting contacts) to ask for too (repeatable, comma-separated)")
	allow := targetAllowance{}
	f.fs.Var(allow, "allow", "limit an --operation to a target: OPERATION:DIMENSION=VALUE (repeatable)")
	f.fs.Var(&providers, "provider", "a provider the token may decide (repeatable, comma-separated)")
	f.fs.Var(&accounts, "account", "limit to these accounts (repeatable, comma-separated)")
	f.fs.Var(&proposerTokens, "proposer-token", "limit to requests from these access token ids (repeatable)")
	f.fs.Var(&proposerPrincipals, "proposer-principal", "limit to requests from these workflow principals (repeatable)")
	f.fs.Var(&actions, "actions", "auto_approve, or approve, reject, trim, cancel, supersede (repeatable, comma-separated)")
	excludeSelf := f.fs.Bool("exclude-self", false, "never decide a request the asking token proposed")
	maxApprovals := f.fs.Int64("max-approvals", 0, "requests it may approve")
	maxMutations := f.fs.Int64("max-mutations", 0, "mutations it may approve in total")
	maxPerRequest := f.fs.Int64("max-mutations-per-request", 0, "largest request it may approve")
	ttl := f.fs.String("ttl", "1h", "how long the token lives once approved (1m to 30d)")
	reasonArg := f.fs.String("reason", "", "why: text, @FILE, or - for stdin")
	replacesArg := f.fs.String("replaces", "", "id (or saved prefix) of an earlier approval token request this replaces")
	replacesReasonArg := f.fs.String("replaces-reason", "", "why the earlier request is being replaced (required with --replaces): text, @FILE, or -")
	waitArg := f.fs.String("wait", "", "then wait this long for Zach and claim it")
	if _, ok := c.parse(f, args, 0); !ok {
		return 2
	}
	if len(actions) == 0 {
		return c.fail(errors.New("--actions is required (auto_approve, or approve, reject, trim, cancel, supersede)"))
	}
	reason, err := readReasonArg(*reasonArg, c.stdin)
	if err != nil {
		return c.fail(err)
	}
	var replacesID, replacesReason string
	if strings.TrimSpace(*replacesArg) != "" {
		replacesID, err = c.resolveRequestID(*replacesArg)
		if err != nil {
			return c.fail(err)
		}
		if strings.TrimSpace(*replacesReasonArg) == "" {
			return c.fail(errors.New("--replaces-reason is required with --replaces (text, @FILE or - for stdin)"))
		}
		replacesReason, err = readReasonArg(*replacesReasonArg, c.stdin)
		if err != nil {
			return c.fail(err)
		}
	} else if strings.TrimSpace(*replacesReasonArg) != "" {
		return c.fail(errors.New("--replaces-reason requires --replaces"))
	}
	wait, err := parseWaitDuration(*waitArg)
	if err != nil {
		return c.fail(err)
	}
	if *scope == "" {
		switch {
		case *requestID != "":
			*scope = "request"
		case len(operations) > 0:
			*scope = "operations"
		case len(providers) > 0:
			*scope = "providers"
		default:
			return c.fail(errors.New("pass --scope request|operations|providers|all_standard, or --request, --operation or --provider to infer it"))
		}
	}
	body := map[string]any{"scope": *scope, "actions": []string(actions), "ttl": *ttl, "reason": reason}
	if replacesID != "" {
		body["replaces_token_id"] = replacesID
		body["replaces_reason"] = replacesReason
	}
	if *requestID != "" {
		body["request_id"] = *requestID
	}
	for key, values := range map[string]stringList{
		"operations": operations, "providers": providers, "accounts": accounts,
		"proposer_token_ids": proposerTokens, "proposer_principals": proposerPrincipals,
		"high_risk_operations": highRisk,
	} {
		if len(values) > 0 {
			body[key] = []string(values)
		}
	}
	if len(allow) > 0 {
		body["constraints"] = allow
	}
	if *excludeSelf {
		body["exclude_self"] = true
	}
	for key, value := range map[string]int64{
		"max_approvals": *maxApprovals, "max_mutations": *maxMutations, "max_mutations_per_request": *maxPerRequest,
	} {
		if value != 0 {
			body[key] = value
		}
	}
	client, err := c.staticClient()
	if err != nil {
		return c.fail(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), approvalCallTimeout)
	defer cancel()
	raw, err := client.Request(ctx, http.MethodPost, approvalTokenRequestsPath, body)
	if err != nil {
		return c.apiFail(err, false)
	}
	var created struct {
		ID                  string            `json:"id"`
		ClaimSecret         string            `json:"claim_secret"`
		ReviewURL           string            `json:"review_url"`
		RequestExpiresAt    *string           `json:"request_expires_at"`
		ReplacedTokenID     string            `json:"replaced_token_id"`
		ReplacedTokenStatus string            `json:"replaced_token_status"`
		Token               approvalTokenView `json:"token"`
	}
	if !c.decode(raw, &created) {
		return 1
	}
	if !approvalTokenIDPattern.MatchString(created.ID) || approvalSecretID(created.ClaimSecret, approvalClaimSecretPrefix) != created.ID {
		fmt.Fprintf(c.stderr, "pdw approval-token request: the server answered an unexpected id or claim secret shape\n")
		return 1
	}
	claimPath, err := writeSecretFile(c.dir, created.ID+approvalClaimFileExt, created.ClaimSecret)
	if err != nil {
		fmt.Fprintf(c.stderr, "pdw approval-token request: save the claim secret for %s: %v (the request stands; it cannot be claimed without the secret)\n", created.ID, err)
		return 1
	}
	removedReplacedClaim := ""
	if created.ReplacedTokenID != "" && approvalTokenIDPattern.MatchString(created.ReplacedTokenID) {
		oldClaimPath := filepath.Join(c.dir, created.ReplacedTokenID+approvalClaimFileExt)
		if rmErr := os.Remove(oldClaimPath); rmErr == nil {
			removedReplacedClaim = oldClaimPath
		}
	}
	if high := created.Token.Requested.HighRisk; len(high) > 0 {
		fmt.Fprintf(c.stderr, "pdw approval-token request: warning: %s %s explicit opt-in (sending, sharing or deleting); Zach must name and confirm each, and may grant less\n", strings.Join(high, ", "), pluralIs(len(high)))
	}
	for _, line := range created.Token.Requested.TargetLines {
		if line.Kind == "any" {
			fmt.Fprintf(c.stderr, "pdw approval-token request: warning: this asks to: %s. If you know who or what you need, withdraw it and ask again with --allow OP:DIMENSION=VALUE\n", line.Text)
		}
	}
	if payloads := created.Token.Requested.Spec.HighRiskOperations; len(payloads) > 0 {
		fmt.Fprintf(c.stderr, "pdw approval-token request: note: you asked for the escalated payloads of %s too; they are covered only if Zach confirms them, and otherwise wait for his review\n", strings.Join(payloads, ", "))
	}
	if created.Token.Requested.AutoApprove {
		fmt.Fprintf(c.stderr, "pdw approval-token request: note: auto_approve: once Zach approves and you claim it, each propose_mutation you make inside this grant lands approved (approved_by approval-token:%s); one outside it, or over its caps, waits for Zach. Nothing to run per request.\n", created.ID)
	}
	if *f.output == "json" {
		out := map[string]any{}
		if !c.decode(raw, &out) {
			return 1
		}
		delete(out, "claim_secret")
		out["claim_file"] = claimPath
		if removedReplacedClaim != "" {
			out["removed_replaced_claim_file"] = removedReplacedClaim
		}
		if code := c.printJSON(out); code != 0 || wait == 0 {
			return code
		}
	} else {
		fmt.Fprintf(c.stdout, "Asked Zach for approval token %s (pending; he has until %s to decide).\n", created.ID, timeOr(created.RequestExpiresAt, "the request window ends"))
		if created.ReplacedTokenID != "" {
			fmt.Fprintf(c.stdout, "Replaced approval token request %s (now %s).\n", created.ReplacedTokenID, created.ReplacedTokenStatus)
			if removedReplacedClaim != "" {
				fmt.Fprintf(c.stdout, "Removed %s.\n", removedReplacedClaim)
			}
		}
		fmt.Fprintf(c.stdout, "Review: %s\n", created.ReviewURL)
		fmt.Fprintf(c.stdout, "Claim secret saved to %s (mode 0600).\n", claimPath)
		if wait == 0 {
			fmt.Fprintf(c.stdout, "Claim it once approved: pdw approval-token claim %s --wait 10m\n", created.ID)
		}
	}
	if wait == 0 {
		return 0
	}
	c.name = "claim"
	return c.claimID(created.ID, wait, *f.output)
}

func pluralIs(n int) string {
	if n == 1 {
		return "is"
	}
	return "are"
}

// resolveRequestID accepts a full 16-char token id directly (even when its
// local .claim file is absent) or resolves a unique prefix against saved
// .claim files.
func (c *approvalCommand) resolveRequestID(raw string) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if approvalTokenIDPattern.MatchString(trimmed) {
		return trimmed, nil
	}
	return matchSavedID(c.dir, approvalClaimFileExt, trimmed, "claim secret")
}

func (c *approvalCommand) withdraw(args []string) int {
	f := c.flags(false)
	reasonArg := f.fs.String("reason", "", "why the request no longer stands: text, @FILE, or - for stdin")
	replacedByArg := f.fs.String("replaced-by", "", "optional id of the approval token request that replaces this one")
	positionals, ok := c.parse(f, args, 1)
	if !ok {
		return 2
	}
	id, err := c.resolveRequestID(positionals[0])
	if err != nil {
		return c.fail(err)
	}
	reason, err := readReasonArg(*reasonArg, c.stdin)
	if err != nil {
		return c.fail(err)
	}
	body := map[string]any{"reason": reason}
	if strings.TrimSpace(*replacedByArg) != "" {
		replacedBy, err := c.resolveRequestID(*replacedByArg)
		if err != nil {
			return c.fail(err)
		}
		body["replaced_by_token_id"] = replacedBy
	}
	client, err := c.staticClient()
	if err != nil {
		return c.fail(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), approvalCallTimeout)
	defer cancel()
	path := approvalTokenRequestsPath + "/" + url.PathEscape(id) + "/withdraw"
	raw, err := client.Request(ctx, http.MethodPost, path, body)
	if err != nil {
		return c.apiFail(err, false)
	}
	var resp struct {
		Token approvalTokenView `json:"approval_token"`
	}
	if !c.decode(raw, &resp) {
		return 1
	}
	removed := ""
	if approvalTokenIDPattern.MatchString(resp.Token.ID) {
		claimPath := filepath.Join(c.dir, resp.Token.ID+approvalClaimFileExt)
		switch rmErr := os.Remove(claimPath); {
		case rmErr == nil:
			removed = claimPath
		case !errors.Is(rmErr, fs.ErrNotExist):
			fmt.Fprintf(c.stderr, "pdw approval-token withdraw: remove %s: %v\n", claimPath, rmErr)
		}
	}
	if *f.output == "json" {
		out := map[string]any{}
		if !c.decode(raw, &out) {
			return 1
		}
		out["removed_claim_file"] = removed
		return c.printJSON(out)
	}
	fmt.Fprintf(c.stdout, "Withdrew approval token request %s.\n", resp.Token.ID)
	if removed != "" {
		fmt.Fprintf(c.stdout, "Removed %s.\n", removed)
	}
	return 0
}

func (c *approvalCommand) claim(args []string) int {
	f := c.flags(false)
	waitArg := f.fs.String("wait", "", "keep asking this long while Zach has not decided")
	positionals, ok := c.parse(f, args, 1)
	if !ok {
		return 2
	}
	wait, err := parseWaitDuration(*waitArg)
	if err != nil {
		return c.fail(err)
	}
	id, err := matchSavedID(c.dir, approvalClaimFileExt, positionals[0], "claim secret")
	if err != nil {
		return c.fail(err)
	}
	return c.claimID(id, wait, *f.output)
}

// claimID exchanges the saved claim secret for the token, polling on 202
// with a bounded backoff until wait runs out.
func (c *approvalCommand) claimID(id string, wait time.Duration, output string) int {
	claimPath := filepath.Join(c.dir, id+approvalClaimFileExt)
	secret, err := readSecret(claimPath, approvalClaimSecretPrefix, "a claim secret")
	if err != nil {
		return c.fail(err)
	}
	client, err := c.staticClient()
	if err != nil {
		return c.fail(err)
	}
	deadline := time.Now().Add(wait)
	delay := approvalClaimPollInitial
	path := approvalTokenRequestsPath + "/" + url.PathEscape(id) + "/claim"
	for {
		ctx, cancel := context.WithTimeout(context.Background(), approvalCallTimeout)
		status, raw, err := client.RequestStatus(ctx, http.MethodPost, path, map[string]string{"claim_secret": secret})
		cancel()
		var apiErr *cliclient.APIError
		switch {
		case err == nil && status == http.StatusOK:
			return c.saveClaimed(id, claimPath, raw, output)
		case err == nil && status == http.StatusAccepted:
			// Zach has not decided yet.
		case errors.As(err, &apiErr) && apiErr.Status < 500:
			if approvalClaimIsTerminal(apiErr) {
				if rmErr := os.Remove(claimPath); rmErr == nil {
					fmt.Fprintf(c.stderr, "pdw approval-token claim: removed %s; this request can no longer be claimed\n", claimPath)
				}
			}
			return c.apiFail(err, false)
		case err != nil && wait == 0:
			return c.apiFail(err, false)
		case err != nil:
			fmt.Fprintf(c.stderr, "pdw approval-token claim: %v; asking again\n", err)
		default:
			fmt.Fprintf(c.stderr, "pdw approval-token claim: unexpected http %d\n", status)
			return 1
		}
		if !time.Now().Add(delay).Before(deadline) {
			if output == "json" {
				c.printJSON(map[string]any{"id": id, "status": "pending", "claim_file": claimPath})
			} else {
				fmt.Fprintf(c.stdout, "Approval token %s is still waiting for Zach. Ask again: pdw approval-token claim %s --wait 10m\n", id, id)
			}
			return approvalExitPending
		}
		time.Sleep(delay)
		delay = min(delay*3/2, approvalClaimPollMax)
	}
}

// approvalClaimIsTerminal: a 409 (revoked, already claimed, expired) or a
// denial will never become claimable. A 403 for the wrong caller or secret
// keeps the file: a different login may still claim it.
func approvalClaimIsTerminal(err *cliclient.APIError) bool {
	return err.Status == http.StatusConflict ||
		(err.Status == http.StatusForbidden && strings.Contains(err.Message, "denied"))
}

func (c *approvalCommand) saveClaimed(id, claimPath string, raw []byte, output string) int {
	var claimed struct {
		Token       string            `json:"token"`
		TokenPrefix string            `json:"token_prefix"`
		ID          string            `json:"id"`
		ExpiresAt   *string           `json:"expires_at"`
		Grant       approvalTokenView `json:"grant"`
	}
	if !c.decode(raw, &claimed) {
		return 1
	}
	if claimed.ID != id || approvalSecretID(claimed.Token, approvalTokenSecretPrefix) != id {
		fmt.Fprintf(c.stderr, "pdw approval-token claim: the server answered a token for another id\n")
		return 1
	}
	tokenPath, err := writeSecretFile(c.dir, id+approvalTokenFileExt, claimed.Token)
	if err != nil {
		fmt.Fprintf(c.stderr, "pdw approval-token claim: save the token for %s: %v (it was claimed and is not shown again; revoke it with pdw approval-token admin revoke %s)\n", id, err, id)
		return 1
	}
	if err := os.Remove(claimPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
		fmt.Fprintf(c.stderr, "pdw approval-token claim: remove %s: %v\n", claimPath, err)
	}
	if output == "json" {
		out := map[string]any{}
		if !c.decode(raw, &out) {
			return 1
		}
		delete(out, "token")
		out["token_file"] = tokenPath
		return c.printJSON(out)
	}
	fmt.Fprintf(c.stdout, "Claimed approval token %s; saved to %s (mode 0600).\n", id, tokenPath)
	printApprovalToken(c.stdout, claimed.Grant)
	fmt.Fprintf(c.stdout, "Next: pdw approval-token list --eligible\n")
	return 0
}

// --- the token's own surface -----------------------------------------------

func (c *approvalCommand) status(args []string) int {
	f := c.flags(true)
	if _, ok := c.parse(f, args, 0); !ok {
		return 2
	}
	raw, code := c.tokenCall(f, http.MethodGet, approvalTokenSurfacePath, nil)
	if raw == nil {
		return code
	}
	if *f.output == "json" {
		return c.printRawJSON(raw)
	}
	var resp struct {
		Token approvalTokenView `json:"approval_token"`
	}
	if !c.decode(raw, &resp) {
		return 1
	}
	printApprovalToken(c.stdout, resp.Token)
	return 0
}

// tokenCall sends one call on the token surface; a nil body means it failed
// and the int is the exit code.
func (c *approvalCommand) tokenCall(f approvalFlags, method, path string, body any) ([]byte, int) {
	tokenFile, tokenID := f.tokenArgs()
	client, _, err := c.tokenClient(tokenFile, tokenID)
	if err != nil {
		return nil, c.fail(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), approvalCallTimeout)
	defer cancel()
	raw, err := client.Request(ctx, method, path, body)
	if err != nil {
		return nil, c.apiFail(err, true)
	}
	return raw, 0
}

func (c *approvalCommand) list(args []string) int {
	f := c.flags(true)
	statuses := f.fs.String("status", "", "request statuses, comma-separated (default pending_review)")
	eligible := f.fs.Bool("eligible", false, "only requests this token may decide")
	limit := f.fs.Int("limit", 0, "most requests to list")
	if _, ok := c.parse(f, args, 0); !ok {
		return 2
	}
	query := url.Values{}
	if *statuses != "" {
		query.Set("status", *statuses)
	}
	if *eligible {
		query.Set("eligible", "true")
	}
	if *limit > 0 {
		query.Set("limit", strconv.Itoa(*limit))
	}
	path := approvalTokenSurfacePath + "/requests"
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	raw, code := c.tokenCall(f, http.MethodGet, path, nil)
	if raw == nil {
		return code
	}
	if *f.output == "json" {
		return c.printRawJSON(raw)
	}
	var resp struct {
		Requests []approvalRequestView `json:"requests"`
	}
	if !c.decode(raw, &resp) {
		return 1
	}
	if len(resp.Requests) == 0 {
		fmt.Fprintln(c.stdout, "No matching requests.")
		return 0
	}
	tw := tabwriter.NewWriter(c.stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "REQUEST\tSTATUS\tREV\tMUTATIONS\tELIGIBLE\tTITLE")
	for _, r := range resp.Requests {
		verdict := "yes"
		if !r.Eligible {
			verdict = "no"
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%s\t%s\n", r.ID, r.Status, r.Revision, r.MutationCount, verdict, r.Title)
	}
	_ = tw.Flush()
	for _, r := range resp.Requests {
		if !r.Eligible && len(r.IneligibleReasons) > 0 {
			fmt.Fprintf(c.stdout, "%s ineligible: %s\n", r.ID, strings.Join(r.IneligibleReasons, "; "))
		}
	}
	return 0
}

func (c *approvalCommand) show(args []string) int {
	f := c.flags(true)
	offset := f.fs.Int("offset", 0, "first mutation to show")
	limit := f.fs.Int("limit", 0, "most mutations to show")
	positionals, ok := c.parse(f, args, 1)
	if !ok {
		return 2
	}
	query := url.Values{}
	if *offset > 0 {
		query.Set("offset", strconv.Itoa(*offset))
	}
	if *limit > 0 {
		query.Set("limit", strconv.Itoa(*limit))
	}
	path := approvalTokenSurfacePath + "/requests/" + url.PathEscape(positionals[0])
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	raw, code := c.tokenCall(f, http.MethodGet, path, nil)
	if raw == nil {
		return code
	}
	if *f.output == "json" {
		return c.printRawJSON(raw)
	}
	var resp struct {
		Request approvalRequestView `json:"request"`
	}
	if !c.decode(raw, &resp) {
		return 1
	}
	printApprovalRequest(c.stdout, resp.Request)
	return 0
}

func printApprovalRequest(w io.Writer, r approvalRequestView) {
	fmt.Fprintf(w, "Request %s: %s (revision %d)\n", r.ID, r.Status, r.Revision)
	fmt.Fprintf(w, "  title        %s\n", r.Title)
	if r.Reason != "" {
		fmt.Fprintf(w, "  reason       %s\n", r.Reason)
	}
	fmt.Fprintf(w, "  requested by %s\n", r.RequestedBy)
	fmt.Fprintf(w, "  mutations    %d (%d pending)\n", r.MutationCount, r.PendingMutationCount)
	if r.SupersededBy != "" {
		fmt.Fprintf(w, "  superseded   by %s\n", r.SupersededBy)
	}
	if r.Eligible {
		fmt.Fprintln(w, "  eligible     yes: this token may decide it")
	} else {
		fmt.Fprintf(w, "  eligible     no: %s\n", strings.Join(r.IneligibleReasons, "; "))
	}
	if r.ReviewURL != "" {
		fmt.Fprintf(w, "  review       %s\n", r.ReviewURL)
	}
	for _, m := range r.Mutations {
		account := ""
		if m.Account != "" {
			account = " [" + m.Account + "]"
		}
		fmt.Fprintf(w, "  - %s %s %s%s: %s\n", m.ID, m.Status, m.Operation, account, m.Title)
	}
	if page := r.MutationsPage; page != nil && page.NextOffset != nil {
		fmt.Fprintf(w, "  ... %d mutations in all; next page: pdw approval-token show %s --offset %d\n", page.Total, r.ID, *page.NextOffset)
	}
}

// decide is approve, reject, cancel and supersede.
func (c *approvalCommand) decide(action string, args []string) int {
	f := c.flags(true)
	revision := f.fs.Int64("expected-revision", -1, "refuse unless the request is still at this revision")
	var reasonArg, by *string
	if action == "reject" || action == "cancel" {
		reasonArg = f.fs.String("reason", "", "why: text, @FILE, or - for stdin")
	}
	if action == "supersede" {
		by = f.fs.String("by", "", "the request that replaces it")
	}
	positionals, ok := c.parse(f, args, 1)
	if !ok {
		return 2
	}
	body := map[string]any{}
	if *revision >= 0 {
		body["expected_revision"] = *revision
	}
	if reasonArg != nil {
		reason, err := readReasonArg(*reasonArg, c.stdin)
		if err != nil {
			return c.fail(err)
		}
		body["reason"] = reason
	}
	if by != nil {
		if strings.TrimSpace(*by) == "" {
			return c.fail(errors.New("--by REPLACEMENT_ID is required"))
		}
		body["superseded_by"] = strings.TrimSpace(*by)
	}
	requestID := positionals[0]
	path := approvalTokenSurfacePath + "/requests/" + url.PathEscape(requestID) + "/" + action
	raw, code := c.tokenCall(f, http.MethodPost, path, body)
	if raw == nil {
		return code
	}
	if *f.output == "json" {
		return c.printRawJSON(raw)
	}
	var resp struct {
		Request approvalRequestView `json:"request"`
		Token   approvalTokenView   `json:"approval_token"`
	}
	if !c.decode(raw, &resp) {
		return 1
	}
	verb := map[string]string{"approve": "Approved", "reject": "Rejected", "cancel": "Cancelled", "supersede": "Superseded"}[action]
	fmt.Fprintf(c.stdout, "%s request %s: now %s (revision %d).\n", verb, requestID, resp.Request.Status, resp.Request.Revision)
	c.printUsage(resp.Token)
	return 0
}

func (c *approvalCommand) printUsage(t approvalTokenView) {
	exhausted := ""
	if t.Exhausted {
		exhausted = "; exhausted"
	}
	fmt.Fprintf(c.stdout, "Token %s: approvals %s, mutations %s%s.\n", t.ID,
		capText(t.ApprovalsUsed, t.Granted.Spec.MaxApprovals), capText(t.MutationsUsed, t.Granted.Spec.MaxMutations), exhausted)
}

// trim is remove and restore of one mutation.
func (c *approvalCommand) trim(action string, args []string) int {
	f := c.flags(true)
	revision := f.fs.Int64("expected-revision", -1, "refuse unless the request is still at this revision")
	positionals, ok := c.parse(f, args, 2)
	if !ok {
		return 2
	}
	body := map[string]any{}
	if *revision >= 0 {
		body["expected_revision"] = *revision
	}
	requestID, mutationID := positionals[0], positionals[1]
	path := approvalTokenSurfacePath + "/requests/" + url.PathEscape(requestID) + "/mutations/" + url.PathEscape(mutationID) + "/" + action
	raw, code := c.tokenCall(f, http.MethodPost, path, body)
	if raw == nil {
		return code
	}
	if *f.output == "json" {
		return c.printRawJSON(raw)
	}
	var resp struct {
		Mutation struct {
			Status   string `json:"status"`
			Revision int64  `json:"revision"`
		} `json:"mutation"`
		Token approvalTokenView `json:"approval_token"`
	}
	if !c.decode(raw, &resp) {
		return 1
	}
	verb := map[string]string{"remove": "Removed", "restore": "Restored"}[action]
	fmt.Fprintf(c.stdout, "%s mutation %s of request %s: now %s.\n", verb, mutationID, requestID, resp.Mutation.Status)
	c.printUsage(resp.Token)
	return 0
}

func (c *approvalCommand) revoke(args []string) int {
	f := c.flags(true)
	if _, ok := c.parse(f, args, 0); !ok {
		return 2
	}
	raw, code := c.tokenCall(f, http.MethodPost, approvalTokenSurfacePath+"/revoke", nil)
	if raw == nil {
		return code
	}
	var resp struct {
		Token approvalTokenView `json:"approval_token"`
	}
	if !c.decode(raw, &resp) {
		return 1
	}
	removed := ""
	if approvalTokenIDPattern.MatchString(resp.Token.ID) {
		path := filepath.Join(c.dir, resp.Token.ID+approvalTokenFileExt)
		switch err := os.Remove(path); {
		case err == nil:
			removed = path
		case !errors.Is(err, fs.ErrNotExist):
			fmt.Fprintf(c.stderr, "pdw approval-token revoke: remove %s: %v\n", path, err)
		}
	}
	if *f.output == "json" {
		out := map[string]any{}
		if !c.decode(raw, &out) {
			return 1
		}
		out["removed_token_file"] = removed
		return c.printJSON(out)
	}
	fmt.Fprintf(c.stdout, "Revoked approval token %s.\n", resp.Token.ID)
	if removed != "" {
		fmt.Fprintf(c.stdout, "Removed %s.\n", removed)
	}
	return 0
}

// --- review ----------------------------------------------------------------

func (c *approvalCommand) adminList(args []string) int {
	f := c.flags(false)
	statuses := f.fs.String("status", "", "pending, approved, active, denied, withdrawn or revoked, comma-separated")
	limit := f.fs.Int("limit", 0, "most tokens to list")
	if _, ok := c.parse(f, args, 0); !ok {
		return 2
	}
	query := url.Values{}
	if *statuses != "" {
		query.Set("status", *statuses)
	}
	if *limit > 0 {
		query.Set("limit", strconv.Itoa(*limit))
	}
	path := approvalTokensAdminPath
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	client, err := c.staticClient()
	if err != nil {
		return c.fail(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), approvalCallTimeout)
	defer cancel()
	raw, err := client.Request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return c.apiFail(err, false)
	}
	if *f.output == "json" {
		return c.printRawJSON(raw)
	}
	var resp struct {
		Tokens []approvalTokenView `json:"approval_tokens"`
	}
	if !c.decode(raw, &resp) {
		return 1
	}
	tw := tabwriter.NewWriter(c.stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tSTATUS\tCLIENT\tSCOPE\tACTIONS\tAPPROVALS\tEXPIRES\tREASON")
	for _, t := range resp.Tokens {
		grant := t.Granted
		if t.DecidedAt == nil || grant.Spec.Scope == "" {
			grant = t.Requested
		}
		reason := t.Reason
		if runes := []rune(reason); len(runes) > 60 {
			reason = string(runes[:57]) + "..."
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", t.ID, t.EffectiveStatus, t.RequestedByClient, scopeText(grant.Spec),
			strings.Join(grant.Actions, ","), capText(t.ApprovalsUsed, grant.Spec.MaxApprovals), timeOr(t.ExpiresAt, "-"), reason)
	}
	_ = tw.Flush()
	return 0
}

func (c *approvalCommand) adminRevoke(args []string) int {
	f := c.flags(false)
	reason := f.fs.String("reason", "", "why, recorded on the token")
	positionals, ok := c.parse(f, args, 1)
	if !ok {
		return 2
	}
	client, err := c.staticClient()
	if err != nil {
		return c.fail(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), approvalCallTimeout)
	defer cancel()
	id := strings.TrimSpace(positionals[0])
	raw, err := client.Request(ctx, http.MethodPost, approvalTokensAdminPath+"/"+url.PathEscape(id)+"/revoke", map[string]string{"reason": strings.TrimSpace(*reason)})
	if err != nil {
		return c.apiFail(err, false)
	}
	if *f.output == "json" {
		return c.printRawJSON(raw)
	}
	var resp struct {
		Token approvalTokenView `json:"approval_token"`
	}
	if !c.decode(raw, &resp) {
		return 1
	}
	fmt.Fprintf(c.stdout, "Revoked approval token %s.\n", resp.Token.ID)
	return 0
}
