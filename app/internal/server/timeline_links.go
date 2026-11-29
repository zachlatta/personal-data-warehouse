package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/deeplink"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// timelineDeepLink is the "open this in its source" affordance for one
// timeline row. URL is the link that works everywhere a browser does (a web
// permalink where the source has one, otherwise the app's own scheme); AppURL
// is an optional native-app scheme a phone should try first, because on iOS
// the web permalink for some sources opens Safari rather than the app.
// The wire shape is the shared one: the mutation review sends the same JSON
// for its Slack rows, and the iOS app opens both with one helper.
type timelineDeepLink = deeplink.Link

// timelineLinkEnv is what a deep link needs beyond the row itself: the Slack
// workspace domains (a permalink is <domain>.slack.com/archives/...) and this
// app's own base URL for the mutation review pages.
type timelineLinkEnv struct {
	slackDomains map[string]string
	baseURL      string
}

var (
	// A WhatsApp 1:1 chat id is the other party's phone number as a JID;
	// groups end in @g.us and broadcast lists have no openable URL.
	whatsappPhoneJIDPattern = regexp.MustCompile(`^(\d{5,20})@s\.whatsapp\.net$`)
	// Apple Messages 1:1 chat identifiers are a handle (phone or email); a
	// group chat's identifier is an opaque chatNNN token Messages cannot open
	// from a URL.
	appleMessagesHandlePattern = regexp.MustCompile(`^(\+?[0-9][0-9 ().-]{4,}|[^@\s]+@[^@\s]+)$`)
	// A chat.db guid, "<service>;<-|+>;<identifier>", which is also
	// BlueBubbles' chat guid. It travels as an intent extra, not in a URL,
	// so only the shape and control characters are checked.
	appleMessagesChatGUIDPattern = regexp.MustCompile(`^[A-Za-z]{2,16};[-+];[^\x00-\x1f\x7f;]{1,200}$`)
	androidMessagesPhonePattern  = regexp.MustCompile(`^\+?[0-9][0-9 ().-]{4,}$`)
	androidMessagesEmailPattern  = regexp.MustCompile(`^[a-zA-Z0-9._+-]+@[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+$`)
)

func linkString(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	value, _ := m[key].(string)
	return value
}

func decodeLinkJSON(raw any) map[string]any {
	var text string
	switch v := raw.(type) {
	case string:
		text = v
	case json.RawMessage:
		text = string(v)
	case []byte:
		text = string(v)
	case map[string]any:
		return v
	}
	if text == "" {
		return nil
	}
	out := map[string]any{}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		return nil
	}
	return out
}

// timelineDeepLinkFor computes the source deep link for a timeline row from
// the row's own adapter, source_pk and metadata — nothing here needs a second
// query, so the list endpoint can attach it to every row for free. A source
// with no openable URL (health, photos, voice memos, a WhatsApp group) returns nil
// and the UI simply shows no button; a guessed link that opens the wrong
// thing is worse than none.
func timelineDeepLinkFor(row map[string]any, env timelineLinkEnv) *timelineDeepLink {
	pk := decodeLinkJSON(row["source_pk"])
	meta := decodeLinkJSON(row["metadata"])
	sourceTable, _ := row["source_table"].(string)
	sourceTable = warehouse.CurrentSourceTable(sourceTable)

	switch {
	case sourceTable == "slack_messages" || sourceTable == "slack_files":
		return slackDeepLink(pk, meta, env)
	case sourceTable == "gmail_messages":
		return superhumanDeepLink(linkString(pk, "account"), linkString(meta, "thread_id"))
	case sourceTable == "calendar_events":
		return calendarDeepLink(pk)
	case sourceTable == "google_drive_files":
		fileID := linkString(pk, "file_id")
		if fileID == "" {
			return nil
		}
		return &timelineDeepLink{
			URL:   "https://drive.google.com/open?id=" + url.QueryEscape(fileID) + "&authuser=" + url.QueryEscape(linkString(pk, "account")),
			Label: "Google Drive",
		}
	case sourceTable == "browser_history_visits":
		// The visit's own page; only web URLs are worth a button (a
		// chrome:// or file:// URL opens nothing on another device).
		page := linkString(meta, "url")
		if parsed, err := url.Parse(page); err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return nil
		}
		return &timelineDeepLink{URL: page, Label: "Open page"}
	case sourceTable == "x_posts":
		// The post on x.com, built from its id rather than trusted from the
		// stored URL, so a hit never links anywhere but x.com.
		postID := linkString(pk, "post_id")
		if postID == "" || strings.Trim(postID, "0123456789") != "" {
			return nil
		}
		return &timelineDeepLink{URL: "https://x.com/i/status/" + postID, Label: "Open on X"}
	case sourceTable == "x_notifications":
		if postID := linkString(meta, "target_post_id"); postID != "" && strings.Trim(postID, "0123456789") == "" {
			return &timelineDeepLink{URL: "https://x.com/i/status/" + postID, Label: "Open on X"}
		}
		if uid := linkString(meta, "primary_actor_user_id"); uid != "" && strings.Trim(uid, "0123456789") == "" {
			return &timelineDeepLink{URL: "https://x.com/i/user/" + uid, Label: "Open on X"}
		}
		return nil
	case sourceTable == "x_follower_events":
		uid := linkString(meta, "follower_user_id")
		if uid == "" || strings.Trim(uid, "0123456789") != "" {
			return nil
		}
		return &timelineDeepLink{URL: "https://x.com/i/user/" + uid, Label: "Open on X"}
	case sourceTable == "x_post_engagements":
		if postID := linkString(meta, "engagement_post_id"); postID != "" && strings.Trim(postID, "0123456789") == "" {
			return &timelineDeepLink{URL: "https://x.com/i/status/" + postID, Label: "Open on X"}
		}
		if postID := linkString(meta, "post_id"); postID != "" && strings.Trim(postID, "0123456789") == "" {
			return &timelineDeepLink{URL: "https://x.com/i/status/" + postID, Label: "Open on X"}
		}
		return nil
	case sourceTable == "contact_cards" || sourceTable == "apple_contact_cards":
		return contactDeepLink(pk)
	case sourceTable == "ai_conversation_events":
		return agentSessionDeepLink(pk)
	case sourceTable == "whatsapp_messages":
		m := whatsappPhoneJIDPattern.FindStringSubmatch(linkString(pk, "chat_id"))
		if m == nil {
			return nil
		}
		return &timelineDeepLink{
			URL:    "https://wa.me/" + m[1],
			AppURL: "whatsapp://send?phone=" + m[1],
			Label:  "WhatsApp",
		}
	case sourceTable == "apple_messages":
		return appleMessagesDeepLink(linkString(meta, "chat_id"))
	case sourceTable == "android_messages":
		return androidMessagesDeepLink(meta)
	case sourceTable == "apple_note_revisions":
		noteID := linkString(pk, "note_id")
		if noteID == "" {
			return nil
		}
		return &timelineDeepLink{
			URL:    "applenotes://showNote?identifier=" + url.QueryEscape(noteID),
			AppURL: "mobilenotes://showNote?identifier=" + url.QueryEscape(noteID),
			Label:  "Notes",
		}
	case sourceTable == "upstream_mutation_requests":
		if env.baseURL == "" {
			return nil
		}
		id := linkString(pk, "id")
		if id == "" {
			return nil
		}
		return &timelineDeepLink{URL: env.baseURL + mutations.ReviewPath + "/requests/" + url.PathEscape(id), Label: "Mutation review"}
	case sourceTable == "upstream_mutations":
		if env.baseURL == "" {
			return nil
		}
		target := env.baseURL + mutations.ReviewPath + "/requests"
		if requestID := linkString(meta, "request_id"); requestID != "" {
			target += "/" + url.PathEscape(requestID)
		}
		return &timelineDeepLink{URL: target, Label: "Mutation review"}
	}
	return nil
}

// appleMessagesDeepLink opens an iMessage chat in BlueBubbles, where iMessage
// lives on Zach's Pixel: the Android app hands BlueBubbles the chat.db guid,
// which opens 1:1 and group chats alike. A 1:1 chat's identifier is also the
// other party's handle, so imessage://<handle> (which BlueBubbles resolves) is
// the URL fallback; sms: is not, because on Android it opens Google Messages,
// which has no iMessage chats. A group's identifier is an opaque chatNNN token
// no URL can open, so it has only the Android target.
func appleMessagesDeepLink(chatID string) *timelineDeepLink {
	if !appleMessagesChatGUIDPattern.MatchString(chatID) {
		return nil
	}
	link := &timelineDeepLink{
		Label:   "BlueBubbles",
		Android: &deeplink.AndroidChat{App: deeplink.AndroidAppBlueBubbles, ChatGUID: chatID},
	}
	parts := strings.SplitN(chatID, ";", 3)
	if parts[1] == "-" && appleMessagesHandlePattern.MatchString(parts[2]) {
		handle := strings.ReplaceAll(parts[2], " ", "")
		link.URL = "imessage://" + handle
		link.AppURL = link.URL
	}
	return link
}

// androidMessagesDeepLink opens a text conversation in Google Messages. sms:
// resolves a recipient in the default Android messaging app, including RCS
// conversations. Never use message_key: content://mms/N identifies a message,
// not an openable conversation. A group has no sms: URL worth giving a browser
// or an iPhone, so it gets only the Android target: an MMS group's key is its
// members, which Google Messages resolves to the conversation; an RCS group's
// key is opaque, so its target opens the conversation list.
func androidMessagesDeepLink(meta map[string]any) *timelineDeepLink {
	chatKey := linkString(meta, "chat_key")
	if group, _ := meta["group"].(bool); group {
		var members []string
		for _, member := range strings.Split(chatKey, ",") {
			address, ok := androidMessagesAddress(member)
			if !ok {
				members = nil
				break
			}
			members = append(members, address)
		}
		return &timelineDeepLink{
			Label:   "Messages",
			Android: &deeplink.AndroidChat{App: deeplink.AndroidAppGoogleMessages, Recipients: strings.Join(members, ",")},
		}
	}
	handle, ok := androidMessagesAddress(chatKey)
	if !ok {
		return nil
	}
	return &timelineDeepLink{
		URL:     "sms:" + handle,
		AppURL:  "sms:" + handle,
		Label:   "Messages",
		Android: &deeplink.AndroidChat{App: deeplink.AndroidAppGoogleMessages, Recipients: handle},
	}
}

// androidMessagesAddress normalizes one phone number or email address as sms:
// takes it, or reports that it is not one (an opaque key, or a value that
// would smuggle a query or a second recipient into the URL).
func androidMessagesAddress(value string) (string, bool) {
	if androidMessagesPhonePattern.MatchString(value) {
		value = strings.NewReplacer(" ", "", "(", "", ")", "", ".", "", "-", "").Replace(value)
		if digits := len(strings.TrimPrefix(value, "+")); digits < 5 || digits > 20 {
			return "", false
		}
		return value, true
	}
	return value, androidMessagesEmailPattern.MatchString(value)
}

// superhumanDeepLink opens a Gmail message's conversation in Superhuman,
// which is where Zach reads mail. Superhuman addresses a conversation as
// /<account>/thread/<Gmail thread id>; a message id only equals the thread id
// on a thread's first message, so a row without a thread id gets no link.
func superhumanDeepLink(account, threadID string) *timelineDeepLink {
	if threadID == "" {
		return nil
	}
	target := "https://mail.superhuman.com/"
	if account != "" {
		target += url.PathEscape(account) + "/"
	}
	return &timelineDeepLink{URL: target + "thread/" + url.PathEscape(threadID), Label: "Superhuman"}
}

func slackDeepLink(pk, meta map[string]any, env timelineLinkEnv) *timelineDeepLink {
	teamID := linkString(pk, "team_id")
	return deeplink.Slack(
		teamID,
		linkString(pk, "conversation_id"),
		linkString(pk, "message_ts"),
		linkString(meta, "thread_ts"),
		env.slackDomains[teamID],
	)
}

// calendarDeepLink builds Google Calendar's event URL. The eid parameter is
// base64("<event id> <calendar email>") with the padding stripped — the same
// value Google puts in htmlLink, minus a round-trip to the source row.
func calendarDeepLink(pk map[string]any) *timelineDeepLink {
	eventID := linkString(pk, "event_id")
	if eventID == "" {
		return nil
	}
	calendar := linkString(pk, "calendar_id")
	if calendar == "" || calendar == "primary" {
		calendar = linkString(pk, "account")
	}
	eid := strings.TrimRight(base64.StdEncoding.EncodeToString([]byte(eventID+" "+calendar)), "=")
	return &timelineDeepLink{
		URL:   "https://calendar.google.com/calendar/event?eid=" + eid,
		Label: "Google Calendar",
	}
}

func contactDeepLink(pk map[string]any) *timelineDeepLink {
	cardID := linkString(pk, "card_id")
	if cardID == "" {
		return nil
	}
	switch linkString(pk, "source_kind") {
	case "google_contacts":
		// People API resource names are people/c<id>; the Contacts UI wants
		// the bare c<id>.
		person := strings.TrimPrefix(cardID, "people/")
		return &timelineDeepLink{
			URL:   "https://contacts.google.com/person/" + url.PathEscape(person) + "?authuser=" + url.QueryEscape(linkString(pk, "account")),
			Label: "Google Contacts",
		}
	case "apple_contacts":
		// Contacts.app resolves addressbook://<uid>; the stored card id is
		// "<uid>:ABPerson".
		uid := strings.TrimSuffix(cardID, ":ABPerson")
		return &timelineDeepLink{URL: "addressbook://" + url.PathEscape(uid), Label: "Contacts"}
	}
	return nil
}

func agentSessionDeepLink(pk map[string]any) *timelineDeepLink {
	sessionID := linkString(pk, "session_id")
	if sessionID == "" {
		return nil
	}
	switch linkString(pk, "source") {
	case "chatgpt":
		return &timelineDeepLink{URL: "https://chatgpt.com/c/" + url.PathEscape(sessionID), Label: "ChatGPT"}
	case "claude_desktop":
		return &timelineDeepLink{URL: "https://claude.ai/chat/" + url.PathEscape(sessionID), Label: "Claude"}
	}
	// CLI transcripts (claude_code, codex, openclaw, pi, muse_code, argon) live on disk on the
	// machine that ran them, and a Muse chat has no URL the warehouse knows;
	// either way there is nothing a URL can open.
	return nil
}

// --- Slack workspace domains ------------------------------------------------

const timelineSlackDomainsTTL = time.Hour

var timelineSlackDomainsSQL = `SELECT team_id, domain FROM ` + warehouse.SQLRelation("slack_teams")

// slackDomains returns team_id -> workspace domain, cached: base_slack.teams
// has one row per workspace and never changes, but a permalink without the
// domain lands on app.slack.com's team-id router, which the iOS app does not
// intercept.
func (s *timelineService) slackDomains(ctx context.Context) map[string]string {
	s.linksMu.Lock()
	defer s.linksMu.Unlock()
	if s.slackDomainCache != nil && time.Since(s.slackDomainFetched) < timelineSlackDomainsTTL {
		return s.slackDomainCache
	}
	domains := map[string]string{}
	result, err := s.source.QueryArgs(ctx, timelineSlackDomainsSQL, nil, 100)
	if err != nil {
		s.logger.WarnContext(ctx, "slack team domains unavailable; permalinks fall back to app.slack.com", "error", err)
		// Keep whatever we had rather than clearing it on a transient error.
		if s.slackDomainCache != nil {
			return s.slackDomainCache
		}
		return domains
	}
	for _, row := range result.Rows {
		teamID, _ := row["team_id"].(string)
		domain, _ := row["domain"].(string)
		if teamID != "" && domain != "" {
			domains[teamID] = domain
		}
	}
	s.slackDomainCache = domains
	s.slackDomainFetched = time.Now()
	return domains
}

func (s *timelineService) linkEnv(ctx context.Context) timelineLinkEnv {
	return timelineLinkEnv{slackDomains: s.slackDomains(ctx), baseURL: s.baseURL}
}

// attachDeepLink decorates one list/detail/context item with its "open in
// source" link, when the source has one.
func attachDeepLink(item map[string]any, row map[string]any, env timelineLinkEnv) {
	if link := timelineDeepLinkFor(row, env); link != nil {
		item["open"] = link
	}
}
