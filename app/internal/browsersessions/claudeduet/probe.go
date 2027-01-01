package claudeduet

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	// The only host a probe may send a login to. Deliberately not configurable:
	// tests replace the transport instead.
	claudeBaseURL = "https://claude.ai"
	// Cloudflare challenges Go's default User-Agent on claude.ai and lets a
	// named client through (measured 2026-12-31), so name this one honestly.
	userAgent = "pdw-cli-ingest/1.0"
	// probeInterval is the pace of the server-side poller.
	probeInterval = time.Second
	probeTimeout  = 30 * time.Second
	maxProbeBytes = 4 << 20
)

var (
	errRejected = errors.New("claude.ai rejected the login (signed out or expired)")
	errNoDuet   = errors.New("signed in, but this account has no Duet channels or chats")
	identifier  = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)
)

// stopError ends the whole search: the answer was about this client, not about
// the login, so trying the next profile would only repeat it.
type stopError struct{ msg string }

func (e *stopError) Error() string { return e.msg }

// statusError is any other answer that proves nothing about the login.
type statusError struct{ code int }

func (e *statusError) Error() string { return fmt.Sprintf("claude.ai returned HTTP %d", e.code) }

func refused(err error) bool {
	var status *statusError
	return errors.As(err, &status) && (status.code == http.StatusUnauthorized || status.code == http.StatusForbidden)
}

// prober asks claude.ai which logins have Duet. GET only, redirects refused.
type prober struct {
	http  *http.Client
	sleep func(time.Duration)
	begun bool
}

func newProber(transport http.RoundTripper, sleep func(time.Duration)) *prober {
	return &prober{http: &http.Client{
		Transport:     transport,
		Timeout:       probeTimeout,
		CheckRedirect: refuseRedirect,
	}, sleep: sleep}
}

func refuseRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// check returns nil when key is signed in to an account the poller could
// import: one with a Duet channel, or with a standalone Duet chat.
func (p *prober) check(key string) error {
	var orgs []struct {
		UUID string `json:"uuid"`
	}
	if err := p.get(key, "/api/organizations", "", &orgs); err != nil {
		if refused(err) {
			return errRejected
		}
		return err
	}
	result := errNoDuet
	for _, org := range orgs {
		if !identifier.MatchString(org.UUID) {
			continue
		}
		found, err := p.orgHasDuet(key, org.UUID)
		var stop *stopError
		var status *statusError
		switch {
		case found:
			return nil
		case errors.As(err, &stop):
			return err
		case refused(err), errors.As(err, &status) && status.code == http.StatusNotFound:
			// An organization without Duet; another one may have it.
		case err != nil:
			result = err
		}
	}
	return result
}

func (p *prober) orgHasDuet(key, org string) (bool, error) {
	var channels struct {
		Data *[]struct{} `json:"data"`
	}
	if err := p.get(key, "/v1/code/channels?scope=all&limit=1&include_archived=true", org, &channels); err != nil {
		return false, err
	}
	if channels.Data == nil {
		return false, errors.New("claude.ai sent an unexpected channel list")
	}
	if len(*channels.Data) > 0 {
		return true, nil
	}
	var sessions struct {
		Data *[]struct {
			Tags    []string `json:"tags"`
			Channel string   `json:"created_for_hearth_channel_id"`
		} `json:"data"`
	}
	if err := p.get(key, "/v1/code/sessions?limit=5&tags=aibo-app-start", org, &sessions); err != nil {
		return false, err
	}
	if sessions.Data == nil {
		return false, errors.New("claude.ai sent an unexpected session list")
	}
	for _, s := range *sessions.Data {
		if s.Channel == "" && slices.Contains(s.Tags, "aibo-app-start") {
			return true, nil
		}
	}
	return false, nil
}

// get decodes one JSON answer. Its errors carry a status at most, never a
// header or a body.
func (p *prober) get(key, path, org string, into any) error {
	if p.begun {
		p.sleep(probeInterval)
	}
	p.begun = true
	req, err := http.NewRequest(http.MethodGet, claudeBaseURL+path, nil)
	if err != nil {
		return errors.New("could not build the claude.ai request")
	}
	req.Header.Set("Cookie", sessionCookie+"="+key)
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("anthropic-client-platform", "web_claude_ai")
	if org != "" {
		req.Header.Set("anthropic-version", "2023-06-01")
		req.Header.Set("anthropic-beta", "ccr-byoc-2025-07-29")
		req.Header.Set("anthropic-client-feature", "ccr")
		// Without this header Duet accounts answer with an empty channel list.
		req.Header.Set("anthropic-client-app", "com.anthropic.aibo.web")
		req.Header.Set("x-organization-uuid", org)
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return errors.New("could not reach claude.ai")
	}
	defer resp.Body.Close()
	if strings.EqualFold(strings.TrimSpace(resp.Header.Get("cf-mitigated")), "challenge") {
		return &stopError{"Cloudflare challenged this client, so no login could be checked"}
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return &stopError{"claude.ai throttled the check; try again later"}
	}
	if resp.StatusCode != http.StatusOK {
		return &statusError{resp.StatusCode}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxProbeBytes)).Decode(into); err != nil {
		return errors.New("claude.ai did not answer with the expected JSON")
	}
	return nil
}
