package server

import (
	"net/http"
	"testing"
	"time"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/feed"
)

// The Feed has no off switch: the setting that was one changes nothing. Where
// the Feed is not mounted its route is a 404, which a phone reads as no Feed.
func TestTheAppServesTheFeedWhateverTheRetiredSettingSays(t *testing.T) {
	for _, value := range []string{"", "0", "off"} {
		t.Setenv("PDW_FEED_ENABLED", value)
		mux := NewMux(config.Config{
			BaseURL: pageTestOrigin, SecretToken: muxAPITestSecret,
			PostgresDatabaseURL: "postgres://nobody@127.0.0.1:1/unused",
		}, pdwauth.NewService([]byte(muxAPITestSecret), time.Now), fakeRunner{})
		// Without a login the route answers before it needs the database.
		if resp := pageRequest(mux, http.MethodGet, pageTestHosts[0], feed.APIPath, ""); resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("PDW_FEED_ENABLED=%q: %s answered %d, want 401", value, feed.APIPath, resp.StatusCode)
		}
	}
}
