package x

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Post is one tweet, normalized for base_x.posts. Raw is the GraphQL result
// verbatim (the faithful copy); every other field is read from it.
type Post struct {
	PostID               string
	AuthorUserID         string
	AuthorScreenName     string
	AuthorName           string
	CreatedAt            time.Time
	Text                 string
	Lang                 string
	ConversationID       string
	InReplyToPostID      string
	InReplyToUserID      string
	InReplyToScreenName  string
	QuotedPostID         string
	RetweetedPostID      string
	IsRetweet            bool
	IsQuote              bool
	MentionedUserIDs     []string
	MentionedScreenNames []string
	ReplyCount           int64
	RetweetCount         int64
	LikeCount            int64
	QuoteCount           int64
	BookmarkCount        int64
	ViewCount            int64
	Raw                  map[string]any
}

// URL is the post's canonical address.
func (p Post) URL() string {
	if p.AuthorScreenName == "" {
		return "https://x.com/i/status/" + p.PostID
	}
	return "https://x.com/" + p.AuthorScreenName + "/status/" + p.PostID
}

// Mentions reports whether the post @-mentions the account (by id or handle).
func (p Post) Mentions(userID, screenName string) bool {
	for _, id := range p.MentionedUserIDs {
		if userID != "" && id == userID {
			return true
		}
	}
	for _, name := range p.MentionedScreenNames {
		if screenName != "" && strings.EqualFold(name, screenName) {
			return true
		}
	}
	return false
}

// User is one X account, normalized from a GraphQL user_results.result object.
// Handles both X's 2026 top-level split (core, profile_bio, location, avatar,
// relationship_counts, tweet_counts, verification, privacy,
// relationship_perspectives) and the older legacy block.
type User struct {
	UserID          string
	ScreenName      string
	Name            string
	Bio             string
	Location        string
	ProfileImageURL string
	IsBlueVerified  bool
	IsVerified      bool
	IsProtected     bool
	FollowersCount  int64
	FollowingCount  int64
	TweetsCount     int64
	AccountCreated  time.Time
	IsFollowingBack bool
	Raw             map[string]any
}

// NotificationActor is one user who triggered a notification.
type NotificationActor struct {
	UserID     string `json:"user_id"`
	ScreenName string `json:"screen_name"`
	Name       string `json:"name"`
}

// Notification is one TimelineNotification entry from NotificationsTimeline.
type Notification struct {
	NotificationID   string
	InteractionType  string
	NotificationIcon string
	Message          string
	Actors           []NotificationActor
	ActorCount       int64
	TargetPostIDs    []string
	OccurredAt       time.Time
	SortIndex        int64
	IsTweetEntry     bool
	Raw              map[string]any
}

// PostEngagement is one person's engagement (repost, quote, reply, or like)
// on one of Zach's posts, normalized for base_x.post_engagements.
type PostEngagement struct {
	PostID            string
	ActorUserID       string
	ActorScreenName   string
	ActorName         string
	EngagementType    string // "repost", "quote", "reply", "like"
	EngagementPostID  string // quote or reply tweet ID, empty for repost/like
	IsInitialSnapshot bool   // true for first-walk historical Retweeters (kept out of timeline)
	OccurredAt        time.Time
	FirstSeenAt       time.Time
	LastSeenAt        time.Time
	SourceMethod      string // "retweeters", "quote_search", "tweet_detail", "notification"
	Raw               map[string]any
}

// Entry is one timeline entry: the posts it shows as itself (Primary: an
// item's tweet, or each tweet of a conversation module), every post that
// rides along (Context: what a primary post quotes or reposts, or tweets
// referenced by a notification), any users (Followers list), and any
// notifications (NotificationsTimeline).
type Entry struct {
	EntryID       string
	SortIndex     int64
	Primary       []Post
	Context       []Post
	Users         []User
	Notifications []Notification
}

// IsEndCursor reports whether a GraphQL bottom cursor means the list has ended.
// X's Followers timeline returns a "0|<id>" cursor on the final page.
func IsEndCursor(cursor string) bool {
	return cursor == "" || strings.HasPrefix(cursor, "0|")
}

// Page is one timeline response.
type Page struct {
	Entries []Entry
	// Items counts every non-cursor entry, readable or not: a page of only
	// deleted or withheld posts is still a page, not the end of the list.
	Items        int
	BottomCursor string
}

// PostCount is how many primary posts the page holds.
func (p Page) PostCount() int {
	n := 0
	for _, e := range p.Entries {
		n += len(e.Primary)
	}
	return n
}

// ParsePage reads a timeline response's `data`. The instructions sit at a
// different depth per query (data.user.result.timeline.timeline for a
// profile, data.bookmark_timeline_v2.timeline for bookmarks,
// data.viewer_v2.user_results.result.notification_timeline.timeline for
// mentions), so they are found by name rather than by path.
func ParsePage(data map[string]any) Page {
	var page Page
	for _, instruction := range findInstructions(data) {
		inst, _ := instruction.(map[string]any)
		switch str(inst["type"]) {
		case "TimelineAddEntries":
			for _, raw := range list(inst["entries"]) {
				page.add(asMap(raw))
			}
		case "TimelinePinEntry":
			page.add(asMap(inst["entry"]))
		case "TimelineReplaceEntry":
			// Later pages of some timelines deliver their cursors this way.
			page.add(asMap(inst["entry"]))
		}
	}
	return page
}

func (p *Page) add(entry map[string]any) {
	if entry == nil {
		return
	}
	content := asMap(entry["content"])
	if cursorType := str(content["cursorType"]); cursorType != "" ||
		str(content["entryType"]) == "TimelineTimelineCursor" {
		if cursorType == "Bottom" {
			p.BottomCursor = str(content["value"])
		}
		return
	}
	p.Items++
	e := Entry{EntryID: str(entry["entryId"]), SortIndex: int64Of(entry["sortIndex"])}
	var results []map[string]any
	if item := asMap(content["itemContent"]); item != nil {
		itemType := str(item["itemType"])
		switch {
		case itemType == "TimelineUser" || item["user_results"] != nil:
			if u, ok := NormalizeUser(asMap(asMap(item["user_results"])["result"])); ok {
				e.Users = append(e.Users, u)
			}
		case itemType == "TimelineNotification" || item["notification_icon"] != nil || item["rich_message"] != nil || item["template"] != nil:
			if notif, tweets, ok := ParseNotificationItem(e.EntryID, e.SortIndex, item); ok {
				e.Notifications = append(e.Notifications, notif)
				e.Context = append(e.Context, tweets...)
			}
		default:
			results = append(results, tweetResult(item))
		}
	}
	for _, raw := range list(content["items"]) {
		item := asMap(asMap(asMap(raw)["item"])["itemContent"])
		if item == nil {
			continue
		}
		itemType := str(item["itemType"])
		if itemType == "TimelineUser" || item["user_results"] != nil {
			if u, ok := NormalizeUser(asMap(asMap(item["user_results"])["result"])); ok {
				e.Users = append(e.Users, u)
			}
			continue
		}
		results = append(results, tweetResult(item))
	}
	for _, result := range results {
		post, ok := NormalizeTweet(result)
		if !ok {
			continue
		}
		e.Primary = append(e.Primary, post)
		e.Context = append(e.Context, contextPosts(result)...)
	}
	if len(e.Primary) > 0 || len(e.Users) > 0 || len(e.Notifications) > 0 {
		p.Entries = append(p.Entries, e)
	}
}

func tweetResult(itemContent map[string]any) map[string]any {
	if itemContent == nil {
		return nil
	}
	return asMap(asMap(itemContent["tweet_results"])["result"])
}

// unwrap returns the Tweet inside a visibility wrapper, or nil for a
// tombstone / unavailable post.
func unwrap(result map[string]any) map[string]any {
	switch str(result["__typename"]) {
	case "TweetWithVisibilityResults":
		return asMap(result["tweet"])
	case "Tweet", "":
		if asMap(result["legacy"]) == nil {
			return nil
		}
		return result
	default:
		return nil
	}
}

func contextPosts(result map[string]any) []Post {
	tweet := unwrap(result)
	if tweet == nil {
		return nil
	}
	legacy := asMap(tweet["legacy"])
	var out []Post
	for _, nested := range []map[string]any{
		asMap(asMap(legacy["retweeted_status_result"])["result"]),
		asMap(asMap(tweet["quoted_status_result"])["result"]),
	} {
		if post, ok := NormalizeTweet(nested); ok {
			out = append(out, post)
			out = append(out, contextPosts(nested)...)
		}
	}
	return out
}

// xTimeLayout is the API's created_at, e.g. "Wed May 03 18:52:37 +0000 2017".
const xTimeLayout = "Mon Jan 02 15:04:05 -0700 2006"

// NormalizeTweet reads one GraphQL tweet result; ok is false for anything
// that is not a readable post (a tombstone, a withheld post, an ad).
func NormalizeTweet(result map[string]any) (Post, bool) {
	tweet := unwrap(result)
	if tweet == nil {
		return Post{}, false
	}
	legacy := asMap(tweet["legacy"])
	id := firstNonEmpty(str(tweet["rest_id"]), str(legacy["id_str"]))
	if id == "" {
		return Post{}, false
	}
	user := asMap(asMap(asMap(tweet["core"])["user_results"])["result"])
	userCore := asMap(user["core"])
	userLegacy := asMap(user["legacy"])
	post := Post{
		PostID:              id,
		AuthorUserID:        firstNonEmpty(str(user["rest_id"]), str(legacy["user_id_str"])),
		AuthorScreenName:    firstNonEmpty(str(userCore["screen_name"]), str(userLegacy["screen_name"])),
		AuthorName:          firstNonEmpty(str(userCore["name"]), str(userLegacy["name"])),
		Lang:                str(legacy["lang"]),
		ConversationID:      firstNonEmpty(str(legacy["conversation_id_str"]), id),
		InReplyToPostID:     str(legacy["in_reply_to_status_id_str"]),
		InReplyToUserID:     str(legacy["in_reply_to_user_id_str"]),
		InReplyToScreenName: str(legacy["in_reply_to_screen_name"]),
		QuotedPostID:        str(legacy["quoted_status_id_str"]),
		IsQuote:             legacy["is_quote_status"] == true,
		ReplyCount:          int64Of(legacy["reply_count"]),
		RetweetCount:        int64Of(legacy["retweet_count"]),
		LikeCount:           int64Of(legacy["favorite_count"]),
		QuoteCount:          int64Of(legacy["quote_count"]),
		BookmarkCount:       int64Of(legacy["bookmark_count"]),
		ViewCount:           int64Of(asMap(tweet["views"])["count"]),
		Raw:                 tweet,
	}
	if created, err := time.Parse(xTimeLayout, str(legacy["created_at"])); err == nil {
		post.CreatedAt = created.UTC()
	}
	post.Text = fullText(tweet)
	if retweeted, ok := NormalizeTweet(asMap(asMap(legacy["retweeted_status_result"])["result"])); ok {
		post.IsRetweet = true
		post.RetweetedPostID = retweeted.PostID
		post.Text = fmt.Sprintf("RT @%s: %s", retweeted.AuthorScreenName, retweeted.Text)
	}
	for _, raw := range list(asMap(legacy["entities"])["user_mentions"]) {
		mention := asMap(raw)
		if id := str(mention["id_str"]); id != "" {
			post.MentionedUserIDs = append(post.MentionedUserIDs, id)
		}
		if name := str(mention["screen_name"]); name != "" {
			post.MentionedScreenNames = append(post.MentionedScreenNames, name)
		}
	}
	return post, true
}

// fullText is a long post's note text when it has one, else full_text.
func fullText(tweet map[string]any) string {
	note := asMap(asMap(asMap(tweet["note_tweet"])["note_tweet_results"])["result"])
	if text := str(note["text"]); text != "" {
		return text
	}
	return str(asMap(tweet["legacy"])["full_text"])
}

// UserID reads a UserByScreenName response's rest_id.
func UserID(data map[string]any) string {
	return str(asMap(asMap(data["user"])["result"])["rest_id"])
}

// UserFollowersCount reads the account's reported follower count from a
// UserByScreenName response (0 when absent).
func UserFollowersCount(data map[string]any) int {
	result := asMap(asMap(data["user"])["result"])
	if result == nil {
		return 0
	}
	return int(firstInt64(
		asMap(result["relationship_counts"])["followers"],
		asMap(result["legacy"])["followers_count"],
	))
}

// NormalizeUser reads one GraphQL user result; ok is false for unavailable or
// tombstone users with no rest_id.
func NormalizeUser(result map[string]any) (User, bool) {
	if result == nil {
		return User{}, false
	}
	if tn := str(result["__typename"]); tn != "" && tn != "User" {
		return User{}, false
	}
	core := asMap(result["core"])
	legacy := asMap(result["legacy"])
	id := firstNonEmpty(str(result["rest_id"]), str(legacy["id_str"]))
	if id == "" {
		return User{}, false
	}
	relCounts := asMap(result["relationship_counts"])
	tweetCounts := asMap(result["tweet_counts"])
	bioMap := asMap(result["profile_bio"])
	locMap := asMap(result["location"])
	avatar := asMap(result["avatar"])
	verif := asMap(result["verification"])
	privacy := asMap(result["privacy"])
	persp := asMap(result["relationship_perspectives"])

	u := User{
		UserID:          id,
		ScreenName:      firstNonEmpty(str(core["screen_name"]), str(legacy["screen_name"])),
		Name:            firstNonEmpty(str(core["name"]), str(legacy["name"])),
		Bio:             firstNonEmpty(str(bioMap["description"]), str(legacy["description"])),
		Location:        firstNonEmpty(str(locMap["location"]), str(legacy["location"])),
		ProfileImageURL: firstNonEmpty(str(avatar["image_url"]), str(legacy["profile_image_url_https"])),
		IsBlueVerified:  boolOf(result["is_blue_verified"]),
		IsVerified:      boolOf(verif["verified"]) || boolOf(legacy["verified"]),
		IsProtected:     boolOf(privacy["protected"]) || boolOf(legacy["protected"]),
		FollowersCount:  firstInt64(relCounts["followers"], legacy["followers_count"]),
		FollowingCount:  firstInt64(relCounts["following"], legacy["friends_count"]),
		TweetsCount:     firstInt64(tweetCounts["tweets"], legacy["statuses_count"]),
		IsFollowingBack: boolOf(persp["following"]) || boolOf(legacy["following"]),
		Raw:             result,
	}
	if createdStr := firstNonEmpty(str(core["created_at"]), str(legacy["created_at"])); createdStr != "" {
		if created, err := time.Parse(xTimeLayout, createdStr); err == nil {
			u.AccountCreated = created.UTC()
		}
	}
	return u, true
}

// ParseNotificationItem normalizes one TimelineNotification itemContent and
// returns any embedded target tweets so they can be archived in base_x.posts.
func ParseNotificationItem(entryID string, sortIndex int64, itemContent map[string]any) (Notification, []Post, bool) {
	if itemContent == nil {
		return Notification{}, nil, false
	}
	// Some GraphQL variants nest fields inside a "payload" sub-object.
	src := itemContent
	if payload := asMap(itemContent["payload"]); payload != nil {
		src = payload
	}
	id := firstNonEmpty(str(src["id"]), str(itemContent["id"]), entryID)
	if id == "" {
		return Notification{}, nil, false
	}
	icon := firstNonEmpty(
		str(src["notification_icon"]),
		str(src["notificationType"]),
		str(itemContent["notification_icon"]),
		str(asMap(src["icon"])["id"]),
	)
	message := firstNonEmpty(
		str(asMap(src["rich_message"])["text"]),
		str(asMap(itemContent["rich_message"])["text"]),
		str(asMap(src["message"])["text"]),
		str(src["message"]),
		str(asMap(src["text"])["text"]),
	)
	template := asMap(src["template"])
	if template == nil {
		template = asMap(itemContent["template"])
	}
	// X nests from_users / target_objects under template.from_users (or
	// template.aggregate_user_actions_v1.from_users) or directly on src.
	var rawUsers []any
	var rawTargets []any
	if template != nil {
		rawUsers = list(template["from_users"])
		rawTargets = list(template["target_objects"])
		if agg := asMap(template["aggregate_user_actions_v1"]); agg != nil {
			if len(rawUsers) == 0 {
				rawUsers = list(agg["from_users"])
			}
			if len(rawTargets) == 0 {
				rawTargets = list(agg["target_objects"])
			}
		}
	}
	if len(rawUsers) == 0 {
		rawUsers = list(src["from_users"])
	}
	if len(rawUsers) == 0 {
		rawUsers = list(src["users"])
	}
	if len(rawTargets) == 0 {
		rawTargets = list(src["target_objects"])
	}
	if len(rawTargets) == 0 {
		rawTargets = list(src["targetTweets"])
	}

	var actors []NotificationActor
	seenActor := map[string]bool{}
	for _, raw := range rawUsers {
		switch v := raw.(type) {
		case string:
			if v != "" && !seenActor[v] {
				seenActor[v] = true
				actors = append(actors, NotificationActor{UserID: v})
			}
		case map[string]any:
			userRes := asMap(asMap(v["user_results"])["result"])
			if userRes == nil {
				userRes = v
			}
			if u, ok := NormalizeUser(userRes); ok && !seenActor[u.UserID] {
				seenActor[u.UserID] = true
				actors = append(actors, NotificationActor{
					UserID:     u.UserID,
					ScreenName: u.ScreenName,
					Name:       u.Name,
				})
			}
		}
	}

	var targetPostIDs []string
	var embeddedPosts []Post
	seenPost := map[string]bool{}
	for _, raw := range rawTargets {
		switch v := raw.(type) {
		case string:
			if v != "" && !seenPost[v] {
				seenPost[v] = true
				targetPostIDs = append(targetPostIDs, v)
			}
		case map[string]any:
			twRes := asMap(asMap(v["tweet_results"])["result"])
			if twRes == nil {
				twRes = v
			}
			if post, ok := NormalizeTweet(twRes); ok {
				if !seenPost[post.PostID] {
					seenPost[post.PostID] = true
					targetPostIDs = append(targetPostIDs, post.PostID)
					embeddedPosts = append(embeddedPosts, post)
					embeddedPosts = append(embeddedPosts, contextPosts(twRes)...)
				}
			}
		}
	}

	// X's timestamp_ms field carries an RFC3339Nano ISO string in 2026
	// (e.g. "2026-11-28T20:55:27.835Z"), and may also appear as epoch
	// milliseconds (string or JSON number).
	occurredAt := parseNotificationTime(src["timestamp_ms"], itemContent["timestamp_ms"])

	notif := Notification{
		NotificationID:   id,
		InteractionType:  classifyNotification(icon, message),
		NotificationIcon: icon,
		Message:          message,
		Actors:           actors,
		ActorCount:       int64(len(actors)),
		TargetPostIDs:    targetPostIDs,
		OccurredAt:       occurredAt,
		SortIndex:        sortIndex,
		IsTweetEntry:     false,
		Raw:              itemContent,
	}
	return notif, embeddedPosts, true
}

func classifyNotification(icon, message string) string {
	lowIcon := strings.ToLower(icon)
	switch {
	case strings.Contains(lowIcon, "heart") || strings.Contains(lowIcon, "like") || strings.Contains(lowIcon, "favorite"):
		return "like"
	case strings.Contains(lowIcon, "retweet") || strings.Contains(lowIcon, "repost"):
		return "repost"
	case strings.Contains(lowIcon, "person") || strings.Contains(lowIcon, "follow"):
		return "follow"
	case strings.Contains(lowIcon, "reply") || strings.Contains(lowIcon, "conversation"):
		return "reply"
	case strings.Contains(lowIcon, "quote"):
		return "quote"
	case strings.Contains(lowIcon, "mention"):
		return "mention"
	}
	lowMsg := strings.ToLower(message)
	switch {
	case strings.Contains(lowMsg, "liked"):
		return "like"
	case strings.Contains(lowMsg, "reposted") || strings.Contains(lowMsg, "retweeted"):
		return "repost"
	case strings.Contains(lowMsg, "followed you"):
		return "follow"
	case strings.Contains(lowMsg, "quoted"):
		return "quote"
	case strings.Contains(lowMsg, "replied"):
		return "reply"
	case strings.Contains(lowMsg, "mentioned"):
		return "mention"
	default:
		return "other"
	}
}

func boolOf(value any) bool {
	b, _ := value.(bool)
	return b
}

func firstInt64(values ...any) int64 {
	for _, v := range values {
		if v != nil {
			if n := int64Of(v); n != 0 {
				return n
			}
		}
	}
	return 0
}

func parseNotificationTime(values ...any) time.Time {
	for _, v := range values {
		if v == nil {
			continue
		}
		if s, ok := v.(string); ok {
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
				return t.UTC()
			}
		}
		if ms := int64Of(v); ms > 0 {
			return time.UnixMilli(ms).UTC()
		}
	}
	return time.Time{}
}

func findInstructions(value any) []any {
	switch v := value.(type) {
	case map[string]any:
		if instructions, ok := v["instructions"].([]any); ok {
			return instructions
		}
		for _, child := range v {
			if found := findInstructions(child); found != nil {
				return found
			}
		}
	case []any:
		for _, child := range v {
			if found := findInstructions(child); found != nil {
				return found
			}
		}
	}
	return nil
}

func asMap(value any) map[string]any {
	m, _ := value.(map[string]any)
	return m
}

func list(value any) []any {
	l, _ := value.([]any)
	return l
}

func str(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case nil:
		return ""
	default:
		return fmt.Sprint(v)
	}
}

func int64Of(value any) int64 {
	switch v := value.(type) {
	case float64:
		return int64(v)
	case int64:
		return v
	case int:
		return int64(v)
	case string:
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	default:
		return 0
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
