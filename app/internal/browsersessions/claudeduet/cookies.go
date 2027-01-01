// Package claudeduet publishes the claude.ai login that has Duet to the
// warehouse (`pdw ingest claude-duet`), for the server-side Duet poller.
//
// A Mac can hold several claude.ai logins, and the server keeps exactly one for
// Duet. So each browser profile's login is checked against claude.ai and only
// one that can see Duet is ever uploaded; when that cannot be established
// nothing is, which leaves the server's current login in place. Nothing here
// prints, logs or returns a login in an error.
package claudeduet

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/browsersessions/chromium"
)

const (
	cookieDomain  = "claude.ai"
	sessionCookie = "sessionKey"
)

// login is one browser profile's claude.ai session.
type login struct {
	browser string // display name
	profile string // the profile's directory, e.g. "Default" or "Profile 1"
	key     string
}

// discover returns the first login that has Duet, in browser then profile
// order. browsers limits the search; profile, when set, is a directory name.
// A browser's keychain item is read only when the search reaches it.
func discover(host chromium.Host, probe *prober, browsers []chromium.Profile, profile string) (login, error) {
	var notes []string
	checked := map[string]bool{}
	for _, browser := range browsers {
		var dbs []string
		for _, db := range host.CookieDBs(browser) {
			if profile == "" || strings.EqualFold(profile, profileName(host, browser, db)) {
				dbs = append(dbs, db)
			}
		}
		if len(dbs) == 0 {
			continue
		}
		aesKey, err := host.SafeStorageKey(browser)
		if err != nil {
			notes = append(notes, fmt.Sprintf("%s: %v", browser.DisplayName, err))
			continue
		}
		for _, db := range dbs {
			name := profileName(host, browser, db)
			note := func(text string) {
				notes = append(notes, fmt.Sprintf("%s, profile %s: %s", browser.DisplayName, name, text))
			}
			cookies, err := chromium.ReadCookies(db, aesKey, cookieDomain)
			if err != nil {
				note("its cookie store could not be read")
				continue
			}
			for _, cookie := range cookies {
				// ReadCookies matches by suffix; the login goes to claude.ai
				// only if claude.ai set it.
				if cookie.Name != sessionCookie || strings.TrimPrefix(cookie.HostKey, ".") != cookieDomain || checked[cookie.Value] {
					continue
				}
				if expires := cookie.Expires(); !expires.IsZero() && expires.Before(time.Now()) {
					// Not "checked": a stale store can hold an old copy of a
					// login that is still current in another.
					note("the login has expired")
					continue
				}
				checked[cookie.Value] = true
				if !validKey(cookie.Value) {
					note("the login could not be decrypted")
					continue
				}
				err := probe.check(cookie.Value)
				if err == nil {
					return login{browser: browser.DisplayName, profile: name, key: cookie.Value}, nil
				}
				var stop *stopError
				if errors.As(err, &stop) {
					return login{}, err
				}
				note(err.Error())
			}
		}
	}
	if len(notes) == 0 {
		notes = []string{"no Chrome-family browser profile searched has a claude.ai login"}
	}
	return login{}, fmt.Errorf("no Duet login found. Sign in to claude.ai with the Duet account in a local browser, then retry. %s", strings.Join(notes, "; "))
}

// profileName is the directory that holds a Cookies database, past the
// "Network" level newer Chromium adds; "." for a browser without profiles.
func profileName(host chromium.Host, browser chromium.Profile, db string) string {
	dir := filepath.Dir(db)
	if filepath.Base(dir) == "Network" {
		dir = filepath.Dir(dir)
	}
	name, err := filepath.Rel(filepath.Join(host.ApplicationSupport, browser.SupportSubdir), dir)
	if err != nil {
		return filepath.Base(dir)
	}
	return name
}

// validKey accepts one cookie value: printable ASCII that cannot start another
// cookie, header or quoted string.
func validKey(value string) bool {
	if value == "" {
		return false
	}
	for _, c := range value {
		if c < 0x21 || c > 0x7e || strings.ContainsRune("\",;\\", c) {
			return false
		}
	}
	return true
}
