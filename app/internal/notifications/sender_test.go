package notifications

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
)

func TestVAPIDConfiguration(t *testing.T) {
	key, _ := ecdh.P256().GenerateKey(rand.Reader)
	pub, priv := base64.RawURLEncoding.EncodeToString(key.PublicKey().Bytes()), base64.RawURLEncoding.EncodeToString(key.Bytes())
	for _, c := range []struct {
		pub, priv string
		valid     bool
	}{{"", "", true}, {pub, priv, true}, {pub, "", false}, {"", priv, false}, {pub, "bad", false}, {"bad", priv, false}} {
		if (ValidateVAPID(c.pub, c.priv) == nil) != c.valid {
			t.Errorf("wrong key validation: valid=%v", c.valid)
		}
	}
	other, _ := ecdh.P256().GenerateKey(rand.Reader)
	if ValidateVAPID(pub, base64.RawURLEncoding.EncodeToString(other.Bytes())) == nil {
		t.Fatal("mismatched key pair accepted")
	}
}

func TestExpoWireAndReceipt(t *testing.T) {
	var message push.Message
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-access" {
			t.Error("missing provider authorization")
		}
		if r.URL.Path == "/receipt" {
			_, _ = w.Write([]byte(`{"data":{"ticket-1":{"status":"ok"}}}`))
			return
		}
		var batch []push.Message
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil || len(batch) != 1 {
			t.Error("invalid batch")
			return
		}
		message = batch[0]
		_, _ = w.Write([]byte(`{"data":[{"status":"ok","id":"ticket-1"}]}`))
	}))
	defer srv.Close()
	transport := Transport{Expo: &push.ExpoClient{Endpoint: srv.URL, AccessToken: "test-access", HTTP: srv.Client()}, ReceiptURL: srv.URL + "/receipt"}
	d := Delivery{ID: "delivery-1", NotificationID: "event-1", Transport: "expo", Endpoint: json.RawMessage(`{"token":"ExponentPushToken[test]"}`), Alert: Alert{Title: "Sender", Body: "Hello", Icon: "https://pdw.example/icon.png", Route: "/timeline/test/one", OpenProof: "capability", ThreadID: "timeline:slack"}}
	result := transport.Send(context.Background(), d)
	if result.Status != "accepted" || result.TicketID != "ticket-1" {
		t.Fatal(result)
	}
	if !message.MutableContent || message.RichContent.Image != d.Alert.Icon || message.Data["open_proof"] != "capability" || message.CollapseID != "event-1" || message.ThreadID != "timeline:slack" {
		t.Fatalf("wrong wire payload: %+v", message)
	}
	d.TicketID = result.TicketID
	if result = transport.Receipt(context.Background(), d); result.Status != "provider_accepted" {
		t.Fatal(result)
	}
	d.Alert.Body = strings.Repeat("x", 5000)
	if result = transport.Send(context.Background(), d); result.Status != "failed" {
		t.Fatal("oversized alert sent")
	}
}

func TestProviderErrorsAndEndpointBoundary(t *testing.T) {
	for _, c := range []struct {
		code, status string
		disable      bool
	}{{"DeviceNotRegistered", "failed", true}, {"MessageRateExceeded", "retry", false}, {"InvalidCredentials", "failed", false}, {"MessageTooBig", "failed", false}, {"anything", "failed", false}} {
		ticket := push.Ticket{Status: "error"}
		ticket.Details.Error = c.code
		got := ticketResult(ticket, false)
		if got.Status != c.status || got.Disable != c.disable {
			t.Fatal(got)
		}
	}
	for _, endpoint := range []string{"http://fcm.googleapis.com/a", "https://localhost/a", "https://fcm.googleapis.com.evil.test/a", "https://fcm.googleapis.com:443/a", "https://user@fcm.googleapis.com/a", "https://evil.test@localhost/a"} {
		if validEndpoint(endpoint) {
			t.Fatal("unsafe endpoint", endpoint)
		}
	}
	for _, endpoint := range []string{"https://fcm.googleapis.com/a", "https://updates.push.services.mozilla.com/wpush/v2/test", "https://web.push.apple.com/test"} {
		if !validEndpoint(endpoint) {
			t.Fatal("valid endpoint refused", endpoint)
		}
	}
}

func TestDecodeRejectsTrailingAndUnknownJSON(t *testing.T) {
	for _, body := range []string{`{"enabled":true}{}`, `{"enabled":true,"unknown":1}`, strings.Repeat("x", 17000)} {
		var input struct {
			Enabled bool `json:"enabled"`
		}
		if decode(httptest.NewRecorder(), httptest.NewRequest("POST", "/", strings.NewReader(body)), &input) {
			t.Fatal("invalid JSON accepted")
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestEncryptedWebPushAndSubscriptionValidation(t *testing.T) {
	key, _ := ecdh.P256().GenerateKey(rand.Reader)
	browserKey, _ := ecdh.P256().GenerateKey(rand.Reader)
	enc := base64.RawURLEncoding.EncodeToString
	sub := subscription{Endpoint: "https://fcm.googleapis.com/test"}
	sub.Keys.Auth = enc(make([]byte, 16))
	sub.Keys.P256dh = enc(browserKey.PublicKey().Bytes())
	if !validSubscription(sub) {
		t.Fatal("valid subscription refused")
	}
	bad := sub
	bad.Keys.Auth = "bad"
	if validSubscription(bad) {
		t.Fatal("invalid auth accepted")
	}
	bad = sub
	bad.Keys.P256dh = enc(make([]byte, 65))
	if validSubscription(bad) {
		t.Fatal("invalid curve point accepted")
	}
	endpoint, _ := json.Marshal(sub)
	d := Delivery{Transport: "web", NotificationID: "test-id", Endpoint: endpoint, Alert: Alert{Title: "Private message", Body: "Not plaintext on the wire"}}
	for _, c := range []struct {
		code    int
		status  string
		disable bool
	}{{201, "accepted", false}, {410, "failed", true}, {429, "retry", false}, {500, "retry", false}, {400, "failed", false}} {
		transport := Transport{VAPIDPublicKey: enc(key.PublicKey().Bytes()), VAPIDPrivateKey: enc(key.Bytes()), Subscriber: "https://pdw.example"}
		transport.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(r.Body)
			if strings.Contains(string(raw), d.Alert.Body) || len(raw) == 0 {
				t.Error("unencrypted web push")
			}
			if r.Header.Get("Content-Encoding") != "aes128gcm" || r.Header.Get("TTL") != "3600" || !strings.HasPrefix(r.Header.Get("Authorization"), "vapid ") {
				t.Error("missing authenticated encryption headers")
			}
			return &http.Response{StatusCode: c.code, Body: io.NopCloser(strings.NewReader(""))}, nil
		})}
		got := transport.Send(context.Background(), d)
		if got.Status != c.status || got.Disable != c.disable {
			t.Fatal(got)
		}
		large := d
		large.Alert.Body = strings.Repeat("x", 5000)
		if got := transport.Send(context.Background(), large); got.Status != "failed" {
			t.Fatal("oversized web payload retried")
		}
	}
}

func TestHTTPAuthenticationBoundary(t *testing.T) {
	s := Service{Secret: []byte("test-secret")}
	mux := http.NewServeMux()
	s.Register(mux, func(http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "unauthorized", http.StatusUnauthorized) })
	})
	for _, path := range []string{APIPath, APIPath + "/settings", APIPath + "/web/register", APIPath + "/web/disable"} {
		method := "POST"
		if path == APIPath {
			method = "GET"
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader("{}")))
		if w.Code != 401 {
			t.Fatalf("unprotected %s: %d", path, w.Code)
		}
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", APIPath+"/opened", strings.NewReader(`{"delivery_id":"test","open_proof":"wrong"}`)))
	if w.Code != 403 {
		t.Fatal("open capability not checked independently")
	}
}

// Expo turns a message with a title into an FCM notification message, which
// Android draws itself in the background without running any app code. So every
// alert is data-only, but only to an Android build that says it can draw one:
// iOS, an older Android build, and a delivery queued before the platform was
// recorded all get the ordinary alert, on the high-importance channel.
func TestAlertWireShapeFollowsTheDevice(t *testing.T) {
	chat := Alert{Title: "Sam", Subtitle: "Messages · Sam", Body: "On my way", Icon: "https://pdw.example/icon.png", Route: "/timeline/m/1", ThreadID: "timeline:apple_messages:me:c1", OpenProof: "proof",
		Android: &AndroidStyle{Source: "Messages", ConversationID: "timeline:apple_messages:me:c1", SenderName: "Sam", SenderKey: "apple_messages:Sam", EventID: "1", AvatarURL: "https://photos.example/sam.jpg"}}
	plain := chat
	plain.Android = nil
	capable := `{"token":"ExponentPushToken[px]","platform":"android","capabilities":"android_native_alerts"}`
	const (
		ordinary = iota
		chatStyle
		nativeAlert
	)
	cases := []struct {
		name, endpoint string
		alert          Alert
		shape          int
	}{
		{"capable android chat", capable, chat, chatStyle},
		{"capable android, not a chat", capable, plain, nativeAlert},
		{"android build without the renderer, chat", `{"token":"ExponentPushToken[px]","platform":"android","capabilities":""}`, chat, ordinary},
		{"android build without the renderer, not a chat", `{"token":"ExponentPushToken[px]","platform":"android","capabilities":""}`, plain, ordinary},
		{"chat-only build that cannot draw other alerts", `{"token":"ExponentPushToken[px]","platform":"android","capabilities":"android_messaging_style"}`, plain, ordinary},
		{"ios", `{"token":"ExponentPushToken[ip]","platform":"ios","capabilities":"android_native_alerts"}`, chat, ordinary},
		{"delivery queued before platform was recorded", `{"token":"ExponentPushToken[px]"}`, chat, ordinary},
	}
	for _, tc := range cases {
		var e struct{ Token, Platform, Capabilities string }
		_ = json.Unmarshal([]byte(tc.endpoint), &e)
		m := expoMessage(e.Token, e.Platform, e.Capabilities, Delivery{ID: "d1", NotificationID: "n1", Alert: tc.alert})
		if m.Priority != "high" || m.Data["open_proof"] != "proof" || m.Data["delivery_id"] != "d1" || m.Data["route"] != "/timeline/m/1" || m.Data["kind"] != "timeline_notification" {
			t.Errorf("%s: lost the tap contract: %+v", tc.name, m)
		}
		_, hasStyle := m.Data["android_style"]
		_, hasAlert := m.Data[push.AndroidAlertKey]
		if tc.shape == ordinary {
			if hasStyle || hasAlert || m.Title != "Sam" || m.Body != "On my way" || m.ChannelID != push.AndroidChannelID || m.RichContent == nil {
				t.Errorf("%s: wrong ordinary alert: %+v", tc.name, m)
			}
			continue
		}
		if m.Title != "" || m.Body != "" || m.Subtitle != "" || m.Sound != "" || m.RichContent != nil || m.CategoryID != "" || m.ChannelID != "" || m.CollapseID != "" {
			t.Errorf("%s: not data-only: %+v", tc.name, m)
		}
		if tc.shape == chatStyle {
			style, _ := m.Data["android_style"].(map[string]any)
			if hasAlert || style["title"] != "Sam" || style["body"] != "On my way" || style["sender_name"] != "Sam" || style["conversation_id"] != chat.ThreadID || style["avatar_url"] != "https://photos.example/sam.jpg" || style["source"] != "Messages" {
				t.Errorf("%s: style %+v", tc.name, m.Data)
			}
			continue
		}
		alert, _ := m.Data[push.AndroidAlertKey].(map[string]any)
		if hasStyle || alert["title"] != "Sam" || alert["subtitle"] != "Messages · Sam" || alert["body"] != "On my way" || alert["image_url"] != "https://pdw.example/icon.png" || alert["collapse_id"] != "n1" || alert["silent"] != false {
			t.Errorf("%s: alert %+v", tc.name, m.Data)
		}
	}
}

// An outbox alert for a mutation outcome keeps its action category, its kind
// and request id (what the phone's Undo and Approve buttons read), and a
// quiet one makes no sound.
func TestAMutationOutcomeAlertKeepsItsActionsAndQuietness(t *testing.T) {
	d := Delivery{ID: "d1", NotificationID: "n1", Alert: Alert{Title: "Heat set to 55°", Body: "Tap Undo", Route: "/mutations/req-1", Category: "mutation_applied", Kind: "mutation_applied", RequestID: "req-1", Quiet: true}}
	m := expoMessage("ExponentPushToken[x]", "ios", "", d)
	if m.CategoryID != "mutation_applied" || m.Data["kind"] != "mutation_applied" || m.Data["request_id"] != "req-1" || m.Sound != "" || m.InterruptionLevel != "passive" {
		t.Fatalf("message %+v", m)
	}
	plain := expoMessage("ExponentPushToken[x]", "ios", "", Delivery{ID: "d2", Alert: Alert{Title: "x"}})
	if plain.CategoryID != "link" || plain.Data["kind"] != "timeline_notification" || plain.Sound != "default" {
		t.Fatalf("an ordinary timeline alert changed: %+v", plain)
	}
}

// A mutation alert from the outbox is one alert per request, like the direct
// review and withdrawal alerts (push.MutationCollapseID): a request sent back
// for review and then withdrawn leaves no stale Approve button. A sent-back
// review alert waits on Zach, so it is time-sensitive like the first one.
func TestAMutationAlertCollapsesWithTheRequestsOtherAlerts(t *testing.T) {
	sentBack := expoMessage("ExponentPushToken[x]", "ios", "", Delivery{ID: "d1", NotificationID: "n1", Alert: Alert{Title: "Back for your review", Category: push.CategoryMutationReview, Kind: "mutation_request", RequestID: "req-1"}})
	if sentBack.CollapseID != push.MutationCollapseID("req-1") || sentBack.InterruptionLevel != push.InterruptionTimeSensitive {
		t.Fatalf("sent back: %+v", sentBack)
	}
	timeline := expoMessage("ExponentPushToken[x]", "ios", "", Delivery{ID: "d2", NotificationID: "n2", Alert: Alert{Title: "x"}})
	if timeline.CollapseID != "n2" || timeline.InterruptionLevel != "" {
		t.Fatalf("a timeline alert changed: %+v", timeline)
	}
}

// A non-chat timeline alert with AndroidAlertStyle (e.g. Gmail) drops the
// static app icon from image_url so Android does not blow it up into
// BigPictureStyle, and instead carries the contact face, channel, category,
// subject, accent color, grouping and real event timestamp.
func TestNativeAndroidNonChatAlertCarriesRichStyleWithoutStaticLogoBanner(t *testing.T) {
	d := Delivery{
		ID:             "d1",
		NotificationID: "n1",
		Alert: Alert{
			Title:        "Sam Example",
			Subtitle:     "Gmail · Quarterly update",
			Body:         "Here are the numbers.",
			Icon:         "https://pdw.example/app/notification-icons/gmail.png",
			Route:        "/timeline/gmail_message/1",
			OccurredAtMs: 1700000000123,
			AndroidAlert: &AndroidAlertStyle{
				Source:         "Gmail",
				SourceKey:      "gmail",
				ChannelID:      push.AndroidMailChannelID,
				Color:          "#D93025",
				Category:       "email",
				GroupKey:       "pdw:gmail",
				GroupTitle:     "Gmail",
				Subject:        "Quarterly update",
				AvatarURL:      "https://pdw.example/api/notifications/avatar?k=slack&exp=1&sig=s",
				AvatarName:     "Sam Example",
				AvatarCacheKey: "abc123",
			},
		},
	}
	m := expoMessage("ExponentPushToken[px]", "android", push.CapabilityAndroidNativeAlerts, d)
	alert, ok := m.Data[push.AndroidAlertKey].(map[string]any)
	if !ok {
		t.Fatalf("missing android_alert: %+v", m.Data)
	}
	if _, hasImg := alert["image_url"]; hasImg {
		t.Fatalf("static app icon leaked into image_url: %+v", alert)
	}
	if alert["channel_id"] != "mail" || alert["color"] != "#D93025" || alert["category"] != "email" ||
		alert["subject"] != "Quarterly update" || alert["avatar_name"] != "Sam Example" ||
		alert["avatar_cache_key"] != "abc123" || alert["group_key"] != "pdw:gmail" {
		t.Fatalf("wrong android_alert fields: %+v", alert)
	}
	if alert["occurred_at_ms"] != int64(1700000000123) {
		t.Fatalf("wrong occurred_at_ms: %#v", alert["occurred_at_ms"])
	}
}

// A web push for a mutation alert opens the web review, not the phone's
// /mutations/<id> route, which the web app does not serve.
func TestAMutationAlertOpensTheWebReviewInABrowser(t *testing.T) {
	alert := webAlert(Alert{Title: "x", Route: "/mutations/req-1", Kind: "mutation_applied", RequestID: "req-1"})
	if alert.Route != "/mutation-review/requests/req-1" {
		t.Fatalf("route %q", alert.Route)
	}
	if plain := webAlert(Alert{Route: "/timeline/gmail/1"}); plain.Route != "/timeline/gmail/1" {
		t.Fatalf("a timeline alert's route changed: %q", plain.Route)
	}
}
