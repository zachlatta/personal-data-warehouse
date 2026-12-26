package webapp

import (
	"encoding/json"
	"html"
	"net/http"
	"os"
	"regexp"
	"strings"
)

// The card page shows one mutation request inside another app's page
// (static/review_card.js). It is one constant document: PDW does not look at
// the id, so a visitor learns nothing from it, not even whether a request
// exists. Everything else goes through the review API with the web app's
// sign-in.

// CardPath is the card page's route pattern.
const CardPath = ReviewPath + "/requests/{id}/card"

// CardFrameAncestorsEnv names who may frame the card page: exact origins
// separated by spaces, for example "https://chat.example.com:8443". They are
// also the only pages the card talks to. With it unset, or with anything in it
// that is not an exact origin, nobody may.
const CardFrameAncestorsEnv = "PDW_CARD_FRAME_ANCESTORS"

// An origin as a browser writes it: lower case, no path, no wildcard. Plain
// http is for this machine only.
var exactOrigin = regexp.MustCompile(`^(https://[a-z0-9]([a-z0-9.-]*[a-z0-9])?|http://(localhost|127\.0\.0\.1))(:[1-9][0-9]{0,4})?$`)

func cardFrameAncestors() []string {
	origins := strings.Fields(os.Getenv(CardFrameAncestorsEnv))
	for _, origin := range origins {
		if !exactOrigin.MatchString(origin) {
			return []string{}
		}
	}
	return origins
}

const cardHTML = `<!doctype html>
<html lang="en" class="card-page" data-parents="__PARENTS__">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex">
<title>Review in PDW</title>
__ASSETS__</head>
<body>
<div id="card"></div>
<script type="module" src="__SCRIPT__"></script>
</body>
</html>
`

func newCard(built *bundle) (http.Handler, error) {
	tags, err := built.tags([]string{"app.css", "mutations.css", "review_form.css", "review_card.css"}, "review_card.js")
	if err != nil {
		return nil, err
	}
	page := strings.NewReplacer("__ASSETS__", tags, "__SCRIPT__", AssetPrefix+built.entry["review_card.js"]).Replace(cardHTML)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		origins := cardFrameAncestors()
		ancestors := "'none'"
		if len(origins) > 0 {
			ancestors = strings.Join(origins, " ")
		}
		parents, _ := json.Marshal(origins)
		// The one framing rule: X-Frame-Options cannot name an origin.
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' https: data:; media-src 'self'; connect-src 'self'; form-action 'none'; base-uri 'none'; frame-ancestors "+ancestors)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		_, _ = w.Write([]byte(strings.Replace(page, "__PARENTS__", html.EscapeString(string(parents)), 1)))
	}), nil
}
