package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/cliclient"
)

const tokenUsage = `usage: pdw token <list|create|revoke|principals>

Issued access tokens sit beside the master secret (PDW_SECRET_TOKEN); see
docs/agents/access-tokens.md. Managing them needs the master secret: an
issued token cannot list, mint or revoke tokens.

  pdw token list [--output text|json]
  pdw token create --name CLIENT [--label TEXT] [--idle 30d] [--ttl DURATION | --expires DATE] [--scope full|agent|reviewer|issuer|feed_shelf] [--assert workflow:ID|bot:ID ...]
        Print a new token once. It dies after --idle without use (default 30d)
        and, with --ttl or --expires (2027-04-15 or RFC 3339), at a hard
        expiry. An agent-scope token (one workflow's identity, which a
        mutation policy grant names) must have a hard expiry, at most 183d. Use it with "pdw login --token" or
        paste it into the iOS app or a web page. An issuer token (Intelligence's
        run broker) may only mint, list and revoke its own short-lived agent
        children at /api/tokens/children; it needs a hard expiry (at most 183d),
        and each --assert names a workflow principal it may give a child. A
        feed_shelf token (the Kindle) reaches only the three calls "pdw feed
        shelf" makes; give it --idle 365d so a Kindle asleep for weeks keeps it.
  pdw token principals ID [workflow:ID|bot:ID ...]
        Replace the principals an issuer may assert (none clears them). Its
        live children lose a removed principal on their next request.
  pdw token revoke ID
        Also turns off an MCP connector: each connector login is listed with
        kind "oauth", and revoking it stops its access and refresh tokens.
        Revoking an issuer revokes every child it minted.
`

const tokensAPIPath = "/api/auth/tokens"

func runToken(client *cliclient.Client, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, tokenUsage)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("token list", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		output := fs.String("output", "text", "text or json")
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() > 0 {
			fmt.Fprint(stderr, tokenUsage)
			return 2
		}
		raw, err := client.Request(ctx, http.MethodGet, tokensAPIPath, nil)
		if err != nil {
			return tokenError(stderr, err)
		}
		if *output == "json" {
			_, _ = stdout.Write(raw)
			return 0
		}
		return printTokens(raw, stdout, stderr)
	case "create":
		fs := flag.NewFlagSet("token create", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		name := fs.String("name", "", "client name the token is for")
		label := fs.String("label", "", "free-text note")
		idle := fs.String("idle", "", "idle timeout, e.g. 30d")
		ttl := fs.String("ttl", "", "hard expiry, e.g. 90d")
		expires := fs.String("expires", "", "hard expiry as a date (2027-04-15, midnight UTC) or RFC 3339 time")
		scope := fs.String("scope", "", "full (default), agent, reviewer (the phone app: may approve mutations), issuer or feed_shelf (the Kindle)")
		var asserts stringList
		fs.Var(&asserts, "assert", "a workflow principal an issuer may assert (repeatable)")
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() > 0 || strings.TrimSpace(*name) == "" {
			fmt.Fprint(stderr, tokenUsage)
			return 2
		}
		body := map[string]any{
			"client_name": *name, "label": *label, "idle_timeout": *idle, "ttl": *ttl, "scope": *scope,
		}
		if len(asserts) > 0 {
			body["allowed_principals"] = []string(asserts)
		}
		if value := strings.TrimSpace(*expires); value != "" {
			if *ttl != "" {
				fmt.Fprintln(stderr, "pdw token create: pass --ttl or --expires, not both")
				return 2
			}
			at, err := parseExpiry(value)
			if err != nil {
				fmt.Fprintln(stderr, "pdw token create: --expires:", err)
				return 2
			}
			body["expires_at"] = at.UTC().Format(time.RFC3339)
		}
		raw, err := client.Request(ctx, http.MethodPost, tokensAPIPath, body)
		if err != nil {
			return tokenError(stderr, err)
		}
		var created struct {
			Token string    `json:"token"`
			Info  tokenView `json:"info"`
		}
		if err := json.Unmarshal(raw, &created); err != nil {
			fmt.Fprintln(stderr, "pdw token create: decode response:", err)
			return 1
		}
		fmt.Fprintf(stdout, "Issued %s for %s (scope %s, idle limit %s%s).\n", created.Info.ID, created.Info.ClientName, created.Info.Scope, created.Info.IdleTimeout, expirySuffix(created.Info.ExpiresAt))
		if len(created.Info.AllowedPrincipals) > 0 {
			fmt.Fprintf(stdout, "It may assert %s.\n", strings.Join(created.Info.AllowedPrincipals, ", "))
		}
		fmt.Fprintln(stdout, "This is the only time the token is shown:")
		fmt.Fprintln(stdout, created.Token)
		return 0
	case "revoke":
		if len(args) != 2 || strings.TrimSpace(args[1]) == "" {
			fmt.Fprint(stderr, tokenUsage)
			return 2
		}
		if _, err := client.Request(ctx, http.MethodDelete, tokensAPIPath+"/"+url.PathEscape(strings.TrimSpace(args[1])), nil); err != nil {
			return tokenError(stderr, err)
		}
		fmt.Fprintf(stdout, "Revoked %s.\n", args[1])
		return 0
	case "principals":
		if len(args) < 2 || strings.TrimSpace(args[1]) == "" {
			fmt.Fprint(stderr, tokenUsage)
			return 2
		}
		principals := append([]string{}, args[2:]...)
		raw, err := client.Request(ctx, http.MethodPatch, tokensAPIPath+"/"+url.PathEscape(strings.TrimSpace(args[1])), map[string]any{"allowed_principals": principals})
		if err != nil {
			return tokenError(stderr, err)
		}
		var updated struct {
			Info tokenView `json:"info"`
		}
		if err := json.Unmarshal(raw, &updated); err != nil {
			fmt.Fprintln(stderr, "pdw token principals: decode response:", err)
			return 1
		}
		if len(updated.Info.AllowedPrincipals) == 0 {
			fmt.Fprintf(stdout, "Issuer %s may assert no principal.\n", updated.Info.ID)
			return 0
		}
		fmt.Fprintf(stdout, "Issuer %s may assert %s.\n", updated.Info.ID, strings.Join(updated.Info.AllowedPrincipals, ", "))
		return 0
	default:
		fmt.Fprintf(stderr, "pdw token: unknown subcommand %q\n", args[0])
		fmt.Fprint(stderr, tokenUsage)
		return 2
	}
}

type tokenView struct {
	ID            string     `json:"id"`
	Kind          string     `json:"kind"`
	Scope         string     `json:"scope"`
	Status        string     `json:"status"`
	ClientName    string     `json:"client_name"`
	Label         string     `json:"label"`
	CreatedBy     string     `json:"created_by"`
	CreatedAt     time.Time  `json:"created_at"`
	LastUsedAt    time.Time  `json:"last_used_at"`
	IdleTimeout   string     `json:"idle_timeout"`
	IdleExpiresAt *time.Time `json:"idle_expires_at"`
	ExpiresAt     *time.Time `json:"expires_at"`

	AllowedPrincipals []string `json:"allowed_principals"`
}

func expirySuffix(at *time.Time) string {
	if at == nil {
		return ""
	}
	return ", expires " + at.UTC().Format(time.RFC3339)
}

func printTokens(raw []byte, stdout, stderr io.Writer) int {
	var listed struct {
		Tokens []tokenView `json:"tokens"`
	}
	if err := json.Unmarshal(raw, &listed); err != nil {
		fmt.Fprintln(stderr, "pdw token list: decode response:", err)
		return 1
	}
	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tKIND\tSCOPE\tSTATUS\tCLIENT\tLAST USED\tDIES\tCREATED BY\tLABEL")
	for _, t := range listed.Tokens {
		dies := "-"
		switch {
		case t.ExpiresAt != nil && (t.IdleExpiresAt == nil || !t.ExpiresAt.After(*t.IdleExpiresAt)):
			dies = t.ExpiresAt.UTC().Format(time.RFC3339)
		case t.IdleExpiresAt != nil:
			dies = t.IdleExpiresAt.UTC().Format(time.RFC3339) + " (idle)"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", t.ID, t.Kind, t.Scope, t.Status, t.ClientName,
			t.LastUsedAt.UTC().Format(time.RFC3339), dies, t.CreatedBy, t.Label)
	}
	_ = tw.Flush()
	return 0
}

func tokenError(stderr io.Writer, err error) int {
	var apiErr *cliclient.APIError
	if errors.As(err, &apiErr) {
		fmt.Fprintf(stderr, "pdw token: http %d: %s\n", apiErr.Status, apiErr.Message)
		return 1
	}
	fmt.Fprintln(stderr, "pdw token:", err)
	return 1
}

// parseExpiry reads --expires: a calendar date (midnight UTC) or an RFC 3339
// time.
func parseExpiry(value string) (time.Time, error) {
	if at, err := time.Parse("2006-01-02", value); err == nil {
		return at, nil
	}
	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("want a date like 2027-04-15 or an RFC 3339 time, got %q", value)
	}
	return at, nil
}
