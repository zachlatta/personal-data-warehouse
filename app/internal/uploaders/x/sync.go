package x

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Stream is one list the uploader reads: which query, which relation it
// records, and the query's variables for a page.
type Stream struct {
	Name      string
	Relation  string
	Operation string
	Variables func(userID, cursor string) map[string]any
	// Page is the x.com page whose client makes this call, sent as Referer.
	Page func(handle string) string
	// Fallback is the query used for the rest of a run when Operation
	// answers 404 (x.com gating it), with its own variables and page.
	Fallback *Stream
}

// pageSize is the posts asked for per request, what the web client asks.
const pageSize = 40

func withCursor(vars map[string]any, cursor string) map[string]any {
	if cursor != "" {
		vars["cursor"] = cursor
	}
	return vars
}

// Streams are every list read, in order. His own posts first: they carry the
// C11 observation, and a run cut short by a rate limit should have read them.
var Streams = []Stream{
	{
		Name: "posts", Relation: "authored", Operation: "UserTweetsAndReplies",
		Page: func(h string) string { return "/" + h + "/with_replies" },
		Variables: func(userID, cursor string) map[string]any {
			return withCursor(map[string]any{
				"userId": userID, "count": pageSize, "includePromotedContent": false,
				"withCommunity": true, "withVoice": true,
			}, cursor)
		},
		// UserTweetsAndReplies requires x-client-transaction-id (generated
		// from /home's verification key, SVG frames and ondemand.s bundle); if
		// X changes that scheme and answers 404, fall back to UserTweets (his
		// posts, reposts and quotes) for the rest of the run so non-reply posts
		// keep landing.
		Fallback: &Stream{
			Name: "posts", Relation: "authored", Operation: "UserTweets",
			Page: func(h string) string { return "/" + h },
			Variables: func(userID, cursor string) map[string]any {
				return withCursor(map[string]any{
					"userId": userID, "count": pageSize, "includePromotedContent": false,
					"withQuickPromoteEligibilityTweetFields": true, "withVoice": true,
				}, cursor)
			},
		},
	},
	{
		Name: "likes", Relation: "liked", Operation: "Likes",
		Page: func(h string) string { return "/" + h + "/likes" },
		Variables: func(userID, cursor string) map[string]any {
			return withCursor(map[string]any{
				"userId": userID, "count": pageSize, "includePromotedContent": false,
				"withClientEventToken": false, "withBirdwatchNotes": false, "withVoice": true,
			}, cursor)
		},
	},
	{
		Name: "bookmarks", Relation: "bookmarked", Operation: "Bookmarks",
		Page: func(string) string { return "/i/bookmarks" },
		Variables: func(_ string, cursor string) map[string]any {
			return withCursor(map[string]any{"count": pageSize, "includePromotedContent": false}, cursor)
		},
	},
	{
		Name: "mentions", Relation: "mentioned", Operation: "NotificationsTimeline",
		Page: func(string) string { return "/notifications/mentions" },
		Variables: func(_ string, cursor string) map[string]any {
			return withCursor(map[string]any{"timeline_type": "Mentions", "count": pageSize}, cursor)
		},
	},
	{
		Name: "notifications", Operation: "NotificationsTimeline",
		Page: func(string) string { return "/notifications" },
		Variables: func(_ string, cursor string) map[string]any {
			return withCursor(map[string]any{"timeline_type": "All", "count": pageSize}, cursor)
		},
	},
	{
		Name: "followers", Operation: "Followers",
		Page: func(h string) string { return "/" + h + "/followers" },
		Variables: func(userID, cursor string) map[string]any {
			return withCursor(map[string]any{
				"userId": userID, "count": 20, "includePromotedContent": false,
			}, cursor)
		},
	},
}

// StreamByName finds a stream.
func StreamByName(name string) (Stream, bool) {
	for _, s := range Streams {
		if s.Name == name {
			return s, true
		}
	}
	return Stream{}, false
}

// API is what the runner needs from the x.com client.
type API interface {
	Discover() error
	Query(operation string, variables map[string]any) (map[string]any, error)
	RemainingRequests() int
}

// Uploader is what the runner needs from the ingest client.
type Uploader interface {
	UploadXBatch(gzipBytes []byte, exportedAt string) (ingestclient.StoredObject, error)
}

// Defaults for one run's page budget per stream. The newest pages catch up
// every run; the backfill walks older history a few pages a run so a first
// sync of years of likes never bursts into X's rate limits.
const (
	DefaultIncrementalPages          = 3
	DefaultBackfillPages             = 5
	DefaultRequestDelay              = 3 * time.Second
	DefaultFollowerSweepInterval     = 6 * time.Hour
	maxConsecutiveEmptyFollowerPages = 3
)

// Summary is the run's counts.
type Summary struct {
	Posts         int
	Relations     int
	Notifications int
	Followers     int
	Unfollows     int
	Batches       int
	Pages         int
	RateLimited   []string
	Failed        []string
	Deferred      bool
	// Skipped sat this run out by chance; CoolingDown are still waiting out
	// an earlier rate limit.
	Skipped     []string
	CoolingDown []string
}

// ErrStreamsFailed is returned (wrapped) when a stream failed; the others ran.
var ErrStreamsFailed = errors.New("some X streams failed")

// Runner reads every stream and uploads what it read.
type Runner struct {
	// Account is the handle, lowercased; UserID is its numeric id.
	Account string
	UserID  string
	API     API
	Client  Uploader
	State   *State
	Logger  common.Logger
	Streams []Stream
	Mode    string
	// Pages bounds the newest-first catch-up per stream; BackfillPages the
	// walk into older history per stream.
	Pages         int
	BackfillPages int
	Delay         time.Duration
	// FollowerSweepInterval is how long to wait after a completed follower
	// sweep before starting the next one (default DefaultFollowerSweepInterval).
	FollowerSweepInterval time.Duration
	// ExpectedFollowers is the account's reported follower count from
	// UserByScreenName (0 if unavailable), used to guard against truncated sweeps.
	ExpectedFollowers int
	// Pace randomizes gaps, stream order, skips, page budgets and cooldowns;
	// nil keeps every run identical (a fixed Delay, the listed order).
	Pace              *Pacer
	Sleep             func(time.Duration)
	Now               func() time.Time
	BeforeUploadCheck func() string
	// Observe posts the newest post of his own x.com shows (contract C11).
	Observe ingestclient.ObservationPoster

	requests int
	// fellBack names the streams on their Fallback query for this run.
	fellBack  map[string]bool
	guarded   bool
	summary   Summary
	exhausted bool
}

// Sync runs one pass over every stream.
func (r *Runner) Sync() (Summary, error) {
	if r.API == nil || r.Client == nil {
		return Summary{}, errors.New("x.com client and ingest client are required")
	}
	if r.Mode == "" {
		r.Mode = "incremental"
	}
	if r.Mode != "incremental" && r.Mode != "full" {
		return Summary{}, errors.New("mode must be 'full' or 'incremental'")
	}
	if r.Now == nil {
		r.Now = func() time.Time { return time.Now().UTC() }
	}
	if r.Sleep == nil {
		r.Sleep = time.Sleep
	}
	if r.Pages <= 0 {
		r.Pages = DefaultIncrementalPages
	}
	if r.BackfillPages < 0 {
		r.BackfillPages = 0
	}
	streams := r.Streams
	if streams == nil {
		streams = Streams
	}
	if r.Mode == "full" && r.State != nil {
		for _, stream := range streams {
			if err := r.State.ResetBackfill(stream.Name); err != nil {
				return r.summary, err
			}
		}
	}
	skip := map[string]bool{}
	if r.Pace != nil {
		streams = r.Pace.Order(streams)
		skip = r.Pace.Skip(streams)
	}
	for _, stream := range streams {
		if r.summary.Deferred || r.exhausted {
			break
		}
		if skip[stream.Name] {
			r.Logger.Infof("X %s: sitting this run out", stream.Name)
			r.summary.Skipped = append(r.summary.Skipped, stream.Name)
			continue
		}
		if r.State != nil {
			until, _, err := r.State.Cooldown(stream.Name)
			if err != nil {
				return r.summary, err
			}
			if until.After(r.Now()) {
				r.Logger.Infof("X %s: cooling down after a rate limit until %s", stream.Name, until.Format(time.RFC3339))
				r.summary.CoolingDown = append(r.summary.CoolingDown, stream.Name)
				continue
			}
		}
		err := r.syncStream(stream)
		var auth *AuthError
		if errors.As(err, &auth) {
			if r.State != nil && r.Pace != nil {
				until := r.Pace.ChallengeCooldown(r.Now())
				if cerr := r.State.SetCooldown(RunScope, until, "session"); cerr != nil {
					return r.summary, cerr
				}
				r.Logger.Warningf("X: no request to x.com until %s", until.Format(time.RFC3339))
			}
			return r.summary, err
		}
		var limit *RateLimitError
		if errors.As(err, &limit) {
			r.Logger.Warningf("X %s: %v; resuming next run", stream.Name, limit)
			r.summary.RateLimited = append(r.summary.RateLimited, stream.Name)
			if err := r.coolDown(stream.Name, limit.Reset); err != nil {
				return r.summary, err
			}
			continue
		}
		if err != nil {
			r.Logger.Warningf("X %s failed: %v", stream.Name, err)
			r.summary.Failed = append(r.summary.Failed, fmt.Sprintf("%s: %v", stream.Name, err))
		}
	}
	if len(r.summary.Failed) > 0 {
		return r.summary, fmt.Errorf("%w: %s", ErrStreamsFailed, strings.Join(r.summary.Failed, "; "))
	}
	return r.summary, nil
}

// coolDown holds a scope off x.com for a randomized while after a rate limit.
func (r *Runner) coolDown(scope string, reset time.Time) error {
	if r.State == nil || r.Pace == nil {
		return nil
	}
	until := r.Pace.RateLimitCooldown(reset, r.Now())
	r.Logger.Warningf("X %s: next request no sooner than %s", scope, until.Format(time.RFC3339))
	return r.State.SetCooldown(scope, until, "rate_limit")
}

// pages is this run's page budget for one walk.
func (r *Runner) pages(n int) int {
	if r.Pace == nil {
		return n
	}
	return r.Pace.Pages(n)
}

func (r *Runner) activeOperation(stream Stream) string {
	if r.fellBack[stream.Name] && stream.Fallback != nil {
		return stream.Fallback.Operation
	}
	return stream.Operation
}

func (r *Runner) syncStream(stream Stream) error {
	if stream.Name == "followers" {
		return r.syncFollowers(stream)
	}
	// Gaps an earlier run left open: it stopped (page budget, rate limit,
	// error) while its pages still held items it had never shipped.
	var pending []CatchupGap
	if r.State != nil {
		var err error
		if pending, err = r.State.Catchups(stream.Name); err != nil {
			return err
		}
	}
	// Newest first, until a page holds nothing this stream has not seen.
	top, err := r.catchUp(stream, "")
	if err != nil || r.summary.Deferred || r.exhausted {
		return err
	}
	if r.State == nil {
		return nil
	}
	activeOp := r.activeOperation(stream)
	backfill, err := r.State.Backfill(stream.Name)
	if err != nil {
		return err
	}
	if stream.Fallback != nil && !r.fellBack[stream.Name] {
		// When the primary operation (e.g. UserTweetsAndReplies) is active and
		// stored backfill state came from a fallback or untagged legacy run,
		// reset so history is cleanly walked via the primary operation rather
		// than reusing a fallback cursor or skipping history as done.
		if backfill.Started && backfill.Operation != stream.Operation {
			prev := backfill.Operation
			if prev == "" {
				prev = "untagged/legacy"
			}
			r.Logger.Infof("X %s: resetting history backfill (was %s) to walk via %s", stream.Name, prev, stream.Operation)
			if err := r.State.ResetBackfill(stream.Name); err != nil {
				return err
			}
			if err := r.State.ClearCatchupsOtherThan(stream.Name, stream.Operation); err != nil {
				return err
			}
			backfill = BackfillState{}
		}
	}
	if !backfill.Started && top.open != "" {
		// A first run's open gap is simply the history: the backfill below
		// starts there, so the catch-up does not walk it twice.
		if err := r.State.RemoveCatchup(stream.Name, top.open); err != nil {
			return err
		}
	}
	// Then each earlier gap from this same operation, from where it stopped,
	// until it meets seen items. Never pass a cursor from another endpoint.
	for _, gap := range pending {
		compatible := gap.Operation == activeOp || (gap.Operation == "" && stream.Fallback == nil)
		if !compatible {
			continue
		}
		if _, err := r.catchUp(stream, gap.Cursor); err != nil || r.summary.Deferred || r.exhausted {
			return err
		}
	}
	if stream.Fallback != nil && r.fellBack[stream.Name] && backfill.Started && backfill.Operation == stream.Operation {
		// A transient fallback run must not overwrite or mark done a primary
		// operation's backfill state.
		r.Logger.Infof("X %s: skipping history backfill while on fallback %s to preserve %s backfill state",
			stream.Name, activeOp, stream.Operation)
		return nil
	}
	if r.BackfillPages == 0 || backfill.Done {
		return nil
	}
	// Then a few pages further into history, from where the last run stopped.
	if !backfill.Started {
		// The first backfill starts where this run's catch-up stopped, so it
		// never re-reads the newest pages.
		if top.reachedEnd {
			return r.State.SetBackfill(stream.Name, "", activeOp, true, r.Now())
		}
		backfill.Cursor = top.next
	}
	cursor := backfill.Cursor
	for page, budget := 0, r.pages(r.BackfillPages); page < budget; page++ {
		read, err := r.readPage(stream, cursor, false)
		if err != nil || r.summary.Deferred {
			return err
		}
		activeOp = r.activeOperation(stream)
		if stream.Fallback != nil && r.fellBack[stream.Name] && backfill.Started && backfill.Operation == stream.Operation {
			r.Logger.Infof("X %s: fell back to %s mid-backfill; preserving %s backfill state",
				stream.Name, activeOp, stream.Operation)
			return nil
		}
		next := read.next
		done := read.items == 0 || next == "" || next == cursor
		if err := r.State.SetBackfill(stream.Name, next, activeOp, done, r.Now()); err != nil {
			return err
		}
		// The saved row is now this walk's state, so a fallback on a later
		// page of a fresh walk preserves it too.
		backfill = BackfillState{Started: true, Cursor: next, Done: done, Operation: activeOp}
		if done {
			r.Logger.Infof("X %s: history backfill complete", stream.Name)
			return nil
		}
		if r.exhausted {
			return nil
		}
		cursor = next
	}
	return nil
}

func (r *Runner) query(stream Stream, cursor string) (map[string]any, error) {
	if setter, ok := r.API.(interface{ SetReferer(string) }); ok && stream.Page != nil {
		// The page a person would be on when the web client makes this call.
		setter.SetReferer(stream.Page(r.Account))
	}
	return r.API.Query(stream.Operation, stream.Variables(r.UserID, cursor))
}

// pageRead is what one page held: its entries (readable or not), how many
// of its relations this stream had not seen before, and the next cursor.
type pageRead struct {
	items int
	fresh int
	next  string
}

// walk is where a catch-up stopped: the next cursor, whether the list ended,
// and the gap it left open (a cursor saved in state), if any.
type walk struct {
	next       string
	reachedEnd bool
	open       string
}

// catchUp reads newest-first from start ("" is the top) for up to r.Pages
// pages, until a page holds nothing new. While pages keep holding new items
// the position is saved as an open gap after every shipped page, so a run
// that stops early (the page budget, a rate limit, an error, the warehouse
// refusing the upload) is resumed by the next run instead of leaving the
// items between here and what was already shipped unread for good.
func (r *Runner) catchUp(stream Stream, start string) (walk, error) {
	w := walk{next: start, open: start}
	for page, budget := 0, r.pages(r.Pages); page < budget; page++ {
		read, err := r.readPage(stream, w.next, start == "" && page == 0)
		if err != nil || r.summary.Deferred {
			return w, err
		}
		w.next = read.next
		if read.items == 0 || read.next == "" || read.fresh == 0 {
			w.reachedEnd = read.items == 0 || read.next == ""
			return w, r.closeGap(stream, &w)
		}
		if err := r.moveGap(stream, &w, read.next); err != nil {
			return w, err
		}
		if r.exhausted {
			return w, nil
		}
	}
	return w, nil
}

func (r *Runner) moveGap(stream Stream, w *walk, next string) error {
	if r.State == nil {
		return nil
	}
	if err := r.State.ReplaceCatchup(stream.Name, w.open, next, r.activeOperation(stream), r.Now()); err != nil {
		return err
	}
	w.open = next
	return nil
}

func (r *Runner) closeGap(stream Stream, w *walk) error {
	if r.State == nil || w.open == "" {
		return nil
	}
	err := r.State.RemoveCatchup(stream.Name, w.open)
	w.open = ""
	return err
}

// readPage fetches, uploads and records one page.
func (r *Runner) readPage(stream Stream, cursor string, first bool) (pageRead, error) {
	if r.requests > 0 {
		gap := r.Delay
		if r.Pace != nil {
			gap = r.Pace.Gap()
		}
		if gap > 0 {
			r.Sleep(gap)
		}
	}
	r.requests++
	query := stream
	if r.fellBack[stream.Name] && stream.Fallback != nil {
		query = *stream.Fallback
	}
	data, err := r.query(query, cursor)
	if err != nil && stream.Fallback != nil && !r.fellBack[stream.Name] && strings.Contains(err.Error(), "HTTP 404") {
		r.Logger.Warningf("X %s: %s answered 404; reading %s instead for this run", stream.Name, stream.Operation, stream.Fallback.Operation)
		if r.fellBack == nil {
			r.fellBack = map[string]bool{}
		}
		r.fellBack[stream.Name] = true
		query = *stream.Fallback
		if r.Pace != nil {
			r.Sleep(r.Pace.Gap())
		} else if r.Delay > 0 {
			r.Sleep(r.Delay)
		}
		data, err = r.query(query, cursor)
	}
	if err != nil {
		return pageRead{}, err
	}
	stream.Operation = query.Operation
	if remaining := r.API.RemainingRequests(); remaining == 0 {
		r.Logger.Warningf("X %s: rate limit exhausted after this page; resuming next run", stream.Name)
		r.summary.RateLimited = append(r.summary.RateLimited, stream.Name)
		r.exhausted = true
		if err := r.coolDown(stream.Name, time.Time{}); err != nil {
			return pageRead{}, err
		}
	}
	r.summary.Pages++
	page := ParsePage(data)
	now := r.Now()
	posts := map[string]Post{}
	var order []string
	keep := func(p Post) {
		if _, ok := posts[p.PostID]; !ok {
			order = append(order, p.PostID)
		}
		posts[p.PostID] = p
	}
	type relation struct {
		postID    string
		sortIndex int64
	}
	var relations []relation
	var notifications []Notification
	for _, entry := range page.Entries {
		for _, post := range entry.Primary {
			keep(post)
			if stream.Name == "notifications" {
				if !r.isMine(post) {
					notifications = append(notifications, r.tweetNotification(entry.SortIndex, post))
				}
			} else if r.relates(stream, post) {
				relations = append(relations, relation{post.PostID, entry.SortIndex})
			}
		}
		for _, post := range entry.Context {
			keep(post)
		}
		for _, notif := range entry.Notifications {
			if notif.OccurredAt.IsZero() {
				notif.OccurredAt = now
			}
			notifications = append(notifications, notif)
		}
	}
	if stream.Name == "posts" && first {
		r.observeNewest(page)
	}
	read := pageRead{items: page.Items, next: page.BottomCursor}
	r.Logger.Infof("X %s: read a page via %s: %d entries, %d posts, %d notifications, more=%t",
		stream.Name, stream.Operation, page.Items, len(posts), len(notifications), page.BottomCursor != "")
	if len(posts) == 0 && len(notifications) == 0 {
		return read, nil
	}
	if !r.guarded && r.BeforeUploadCheck != nil {
		if reason := r.BeforeUploadCheck(); reason != "" {
			r.Logger.Warningf("Skipping X upload: %s", reason)
			r.summary.Deferred = true
			return pageRead{}, nil
		}
	}
	r.guarded = true
	fresh := 0
	records := make([]map[string]any, 0, len(posts)+len(relations)+len(notifications))
	for _, id := range order {
		records = append(records, Envelope(r.Account, now, "post", PostPayload(posts[id], r.UserID, r.Account)))
	}
	type seenRow struct {
		itemKey      string
		discoveredAt time.Time
	}
	var newlySeen []seenRow
	for _, rel := range relations {
		discovered := now
		if r.State != nil {
			at, ok, err := r.State.Discovered(stream.Name, rel.postID)
			if err != nil {
				return pageRead{}, err
			}
			if ok {
				discovered = at
			} else {
				fresh++
				newlySeen = append(newlySeen, seenRow{rel.postID, now})
			}
		} else {
			fresh++
		}
		records = append(records, Envelope(r.Account, now, "relation", map[string]any{
			"post_id":       rel.postID,
			"relation":      stream.Relation,
			"discovered_at": common.ISOFormat(discovered),
			"sort_index":    rel.sortIndex,
		}))
	}
	for _, notif := range notifications {
		seenKey := notif.NotificationID + "#" + strconv.FormatInt(notif.ActorCount, 10)
		if r.State != nil {
			_, ok, err := r.State.Discovered(stream.Name, seenKey)
			if err != nil {
				return pageRead{}, err
			}
			if !ok {
				fresh++
				newlySeen = append(newlySeen, seenRow{seenKey, now})
			}
		} else {
			fresh++
		}
		records = append(records, Envelope(r.Account, now, "notification", NotificationPayload(notif)))
	}
	body, err := common.GzipJSONL(records)
	if err != nil {
		return pageRead{}, err
	}
	stored, err := r.Client.UploadXBatch(body, common.ISOFormat(now))
	if err != nil {
		return pageRead{}, err
	}
	r.summary.Batches++
	r.summary.Posts += len(posts)
	r.summary.Relations += len(relations)
	r.summary.Notifications += len(notifications)
	if stream.Name == "notifications" {
		r.Logger.Infof("Uploaded X batch %s: %s page with %d posts, %d notifications (%d new)",
			stored.StorageKey, stream.Name, len(posts), len(notifications), fresh)
	} else {
		r.Logger.Infof("Uploaded X batch %s: %s page with %d posts, %d %s (%d new)",
			stored.StorageKey, stream.Name, len(posts), len(relations), stream.Relation, fresh)
	}
	if r.State != nil {
		for _, row := range newlySeen {
			if err := r.State.MarkDiscovered(stream.Name, row.itemKey, row.discoveredAt); err != nil {
				return pageRead{}, err
			}
		}
	}
	read.fresh = fresh
	return read, nil
}

func (r *Runner) isMine(post Post) bool {
	return post.AuthorUserID == r.UserID || strings.EqualFold(post.AuthorScreenName, r.Account)
}

func (r *Runner) tweetNotification(sortIndex int64, post Post) Notification {
	kind := "mention"
	targetPostID := post.PostID
	switch {
	case post.InReplyToUserID == r.UserID || strings.EqualFold(post.InReplyToScreenName, r.Account):
		kind = "reply"
		if post.InReplyToPostID != "" {
			targetPostID = post.InReplyToPostID
		}
	case post.IsQuote:
		kind = "quote"
		if post.QuotedPostID != "" {
			targetPostID = post.QuotedPostID
		}
	}
	actor := NotificationActor{
		UserID:     post.AuthorUserID,
		ScreenName: post.AuthorScreenName,
		Name:       post.AuthorName,
	}
	return Notification{
		NotificationID:  "tweet-" + post.PostID,
		InteractionType: kind,
		Message:         post.Text,
		Actors:          []NotificationActor{actor},
		ActorCount:      1,
		TargetPostIDs:   []string{targetPostID},
		OccurredAt:      post.CreatedAt,
		SortIndex:       sortIndex,
		IsTweetEntry:    true,
		Raw:             post.Raw,
	}
}

func (r *Runner) followerSweepInterval() time.Duration {
	if r.FollowerSweepInterval > 0 {
		return r.FollowerSweepInterval
	}
	return DefaultFollowerSweepInterval
}

// syncFollowers walks the Followers list incrementally across runs. Only a
// cleanly completed sweep detects unfollowers, so a rate limit, page budget,
// or crash mid-sweep never marks active followers as unfollowed.
func (r *Runner) syncFollowers(stream Stream) error {
	now := r.Now()
	if r.State == nil {
		// Dry run: read up to r.pages(r.Pages) pages without recording state.
		cursor := ""
		for page, budget := 0, r.pages(r.Pages); page < budget; page++ {
			next, done, err := r.readFollowerPageDry(stream, cursor)
			if err != nil || r.summary.Deferred || done || r.exhausted {
				return err
			}
			cursor = next
		}
		return nil
	}
	sweep, err := r.State.FollowerSweep()
	if err != nil {
		return err
	}
	if sweep.Status != "active" {
		if r.Mode != "full" && !sweep.LastCompletedAt.IsZero() {
			nextDue := sweep.LastCompletedAt.Add(r.followerSweepInterval())
			if now.Before(nextDue) {
				r.Logger.Infof("X followers: next sweep not due until %s", nextDue.Format(time.RFC3339))
				return nil
			}
		}
		sweep, err = r.State.StartFollowerSweep(now.UTC().Format(time.RFC3339Nano), now)
		if err != nil {
			return err
		}
	}
	pageLimit := r.BackfillPages
	if pageLimit <= 0 {
		pageLimit = r.Pages
	}
	for page, budget := 0, r.pages(pageLimit); page < budget; page++ {
		done, aborted, err := r.readFollowerPage(stream, &sweep)
		if err != nil || r.summary.Deferred {
			return err
		}
		if aborted {
			return r.State.AbortFollowerSweep(sweep.SweepID, r.Now())
		}
		if done {
			return r.finishFollowerSweep(sweep)
		}
		if err := r.State.SaveFollowerSweep(sweep, r.Now()); err != nil {
			return err
		}
		if r.exhausted {
			return nil
		}
	}
	return nil
}

func (r *Runner) readFollowerPageDry(stream Stream, cursor string) (string, bool, error) {
	page, err := r.fetchPage(stream, cursor)
	if err != nil {
		return "", false, err
	}
	now := r.Now()
	var records []map[string]any
	usersCount := 0
	for _, entry := range page.Entries {
		for _, u := range entry.Users {
			usersCount++
			records = append(records, Envelope(r.Account, now, "follower",
				FollowerPayload(u, now, now, time.Time{}, 1, true, "dry-run")))
		}
	}
	if len(records) > 0 {
		body, err := common.GzipJSONL(records)
		if err != nil {
			return "", false, err
		}
		if _, err := r.Client.UploadXBatch(body, common.ISOFormat(now)); err != nil {
			return "", false, err
		}
		r.summary.Batches++
		r.summary.Followers += usersCount
	}
	done := usersCount == 0 || IsEndCursor(page.BottomCursor) || page.BottomCursor == cursor
	return page.BottomCursor, done, nil
}

func (r *Runner) fetchPage(stream Stream, cursor string) (Page, error) {
	if r.requests > 0 {
		gap := r.Delay
		if r.Pace != nil {
			gap = r.Pace.Gap()
		}
		if gap > 0 {
			r.Sleep(gap)
		}
	}
	r.requests++
	data, err := r.query(stream, cursor)
	if err != nil {
		return Page{}, err
	}
	if remaining := r.API.RemainingRequests(); remaining == 0 {
		r.Logger.Warningf("X %s: rate limit exhausted after this page; resuming next run", stream.Name)
		r.summary.RateLimited = append(r.summary.RateLimited, stream.Name)
		r.exhausted = true
		if err := r.coolDown(stream.Name, time.Time{}); err != nil {
			return Page{}, err
		}
	}
	r.summary.Pages++
	return ParsePage(data), nil
}

func (r *Runner) readFollowerPage(stream Stream, sweep *FollowerSweepState) (done bool, aborted bool, err error) {
	page, err := r.fetchPage(stream, sweep.Cursor)
	if err != nil {
		return false, false, err
	}
	now := r.Now()
	var users []User
	seenOnPage := map[string]bool{}
	for _, entry := range page.Entries {
		for _, u := range entry.Users {
			if !seenOnPage[u.UserID] {
				seenOnPage[u.UserID] = true
				users = append(users, u)
			}
		}
	}
	r.Logger.Infof("X followers: read a page (sweep %s): %d entries, %d users, more=%t",
		sweep.SweepID, page.Items, len(users), !IsEndCursor(page.BottomCursor))

	if len(users) > 0 {
		if !r.guarded && r.BeforeUploadCheck != nil {
			if reason := r.BeforeUploadCheck(); reason != "" {
				r.Logger.Warningf("Skipping X upload: %s", reason)
				r.summary.Deferred = true
				return false, false, nil
			}
		}
		r.guarded = true

		records := make([]map[string]any, 0, len(users)*2)
		toStore := make([]StoredFollower, 0, len(users))
		newFollows := 0
		for _, u := range users {
			existing, ok, err := r.State.Follower(u.UserID)
			if err != nil {
				return false, false, err
			}
			firstSeen := now
			followCount := int64(1)
			isNewFollow := true
			if ok {
				if !existing.FirstSeenAt.IsZero() {
					firstSeen = existing.FirstSeenAt
				}
				if existing.Status == "following" {
					followCount = existing.FollowCount
					if followCount < 1 {
						followCount = 1
					}
					isNewFollow = false
				} else {
					followCount = existing.FollowCount + 1
				}
			}
			records = append(records, Envelope(r.Account, now, "follower",
				FollowerPayload(u, firstSeen, now, time.Time{}, followCount, true, sweep.SweepID)))
			if isNewFollow {
				newFollows++
				records = append(records, Envelope(r.Account, now, "follower_event",
					FollowerEventPayload(
						"follow:"+u.UserID+":"+sweep.SweepID,
						u.UserID, u.ScreenName, u.Name,
						"followed", !sweep.HasCompletedBaseline, now, sweep.SweepID, u.Raw,
					)))
			}
			rawBytes, _ := json.Marshal(u.Raw)
			toStore = append(toStore, StoredFollower{
				UserID:      u.UserID,
				ScreenName:  u.ScreenName,
				Name:        u.Name,
				Status:      "following",
				FirstSeenAt: firstSeen,
				LastSeenAt:  now,
				FollowCount: followCount,
				LastSweepID: sweep.SweepID,
				RawJSON:     string(rawBytes),
			})
		}
		body, err := common.GzipJSONL(records)
		if err != nil {
			return false, false, err
		}
		stored, err := r.Client.UploadXBatch(body, common.ISOFormat(now))
		if err != nil {
			return false, false, err
		}
		r.summary.Batches++
		r.summary.Followers += len(users)
		r.Logger.Infof("Uploaded X batch %s: followers page with %d users (%d new)",
			stored.StorageKey, len(users), newFollows)
		for _, f := range toStore {
			if err := r.State.MarkSweepFollowerSeen(sweep.SweepID, f.UserID); err != nil {
				return false, false, err
			}
			if err := r.State.UpsertFollower(f); err != nil {
				return false, false, err
			}
		}
	}

	terminal := IsEndCursor(page.BottomCursor) || page.BottomCursor == sweep.Cursor
	sweep.Cursor = page.BottomCursor
	sweep.PagesRead++
	sweep.UsersSeen += len(users)
	if len(users) > 0 {
		sweep.ConsecutiveEmpty = 0
		return terminal, false, nil
	}
	if terminal {
		return true, false, nil
	}
	sweep.ConsecutiveEmpty++
	if sweep.ConsecutiveEmpty >= maxConsecutiveEmptyFollowerPages {
		r.Logger.Warningf("X followers: sweep %s saw %d consecutive empty pages with live cursors; aborting sweep without marking unfollowers",
			sweep.SweepID, sweep.ConsecutiveEmpty)
		return false, true, nil
	}
	return false, false, nil
}

func (r *Runner) finishFollowerSweep(sweep FollowerSweepState) error {
	now := r.Now()
	distinctSeen, err := r.State.SweepSeenCount(sweep.SweepID)
	if err != nil {
		return err
	}
	// Safety guards: never mark followers unfollowed if the sweep saw
	// suspiciously fewer followers than the last completed baseline (<90%) or
	// the account's reported follower count from UserByScreenName (<85%).
	if sweep.HasCompletedBaseline && sweep.LastCompletedCount >= 20 && distinctSeen*10 < sweep.LastCompletedCount*9 {
		r.Logger.Warningf("X followers: sweep %s saw only %d users (<90%% of previous completed sweep %d); aborting unfollow detection to avoid false positives",
			sweep.SweepID, distinctSeen, sweep.LastCompletedCount)
		return r.State.AbortFollowerSweep(sweep.SweepID, now)
	}
	if r.ExpectedFollowers >= 20 && distinctSeen*100 < r.ExpectedFollowers*85 {
		r.Logger.Warningf("X followers: sweep %s saw only %d users (<85%% of reported follower count %d); aborting unfollow detection to avoid false positives",
			sweep.SweepID, distinctSeen, r.ExpectedFollowers)
		return r.State.AbortFollowerSweep(sweep.SweepID, now)
	}
	missing, err := r.State.MissingFollowersForSweep(sweep.SweepID)
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		records := make([]map[string]any, 0, len(missing)*2)
		for _, m := range missing {
			var raw map[string]any
			if m.RawJSON != "" {
				_ = json.Unmarshal([]byte(m.RawJSON), &raw)
			}
			if raw == nil {
				raw = map[string]any{}
			}
			records = append(records, Envelope(r.Account, now, "follower",
				UnfollowedFollowerPayload(m, now, sweep.SweepID, raw)))
			records = append(records, Envelope(r.Account, now, "follower_event",
				FollowerEventPayload(
					"unfollow:"+m.UserID+":"+sweep.SweepID,
					m.UserID, m.ScreenName, m.Name,
					"unfollowed", false, now, sweep.SweepID, raw,
				)))
		}
		body, err := common.GzipJSONL(records)
		if err != nil {
			return err
		}
		stored, err := r.Client.UploadXBatch(body, common.ISOFormat(now))
		if err != nil {
			return err
		}
		r.summary.Batches++
		r.summary.Unfollows += len(missing)
		r.Logger.Infof("Uploaded X batch %s: detected %d unfollowers on sweep %s",
			stored.StorageKey, len(missing), sweep.SweepID)
		for _, m := range missing {
			m.Status = "unfollowed"
			m.UnfollowedAt = now
			m.LastSweepID = sweep.SweepID
			if err := r.State.UpsertFollower(m); err != nil {
				return err
			}
		}
	}
	r.Logger.Infof("X followers: sweep %s complete (%d followers, %d unfollowers)",
		sweep.SweepID, distinctSeen, len(missing))
	return r.State.CompleteFollowerSweep(sweep.SweepID, distinctSeen, now)
}

// relates says whether a primary post on this stream's page carries its
// relation: his own posts on his timeline (the page also shows the posts he
// replied to), everything on his likes and bookmarks, and other people's
// posts on his mentions.
func (r *Runner) relates(stream Stream, post Post) bool {
	mine := post.AuthorUserID == r.UserID || strings.EqualFold(post.AuthorScreenName, r.Account)
	switch stream.Relation {
	case "authored":
		return mine
	case "mentioned":
		return !mine
	default:
		return true
	}
}

// observeNewest posts the newest post of his own on the first page of his
// timeline (contract C11). A pinned post is older than his newest, so taking
// the maximum is right whether or not one is pinned.
func (r *Runner) observeNewest(page Page) {
	var newest Post
	for _, entry := range page.Entries {
		for _, post := range entry.Primary {
			if r.relates(Stream{Relation: "authored"}, post) && post.CreatedAt.After(newest.CreatedAt) {
				newest = post
			}
		}
	}
	ingestclient.Observe(r.Observe, r.Logger, "x", r.Account, newest.CreatedAt, newest.PostID,
		"x.com UserTweetsAndReplies: the newest post of his own on the first page", r.Now())
}

// PostPayload is the record shipped for one post.
func PostPayload(post Post, accountUserID, account string) map[string]any {
	raw := post.Raw
	if raw == nil {
		raw = map[string]any{}
	}
	return map[string]any{
		"post_id":                 post.PostID,
		"author_user_id":          post.AuthorUserID,
		"author_screen_name":      post.AuthorScreenName,
		"author_name":             post.AuthorName,
		"created_at":              common.ISOFormat(post.CreatedAt),
		"text":                    post.Text,
		"lang":                    post.Lang,
		"conversation_id":         post.ConversationID,
		"in_reply_to_post_id":     post.InReplyToPostID,
		"in_reply_to_user_id":     post.InReplyToUserID,
		"in_reply_to_screen_name": post.InReplyToScreenName,
		"quoted_post_id":          post.QuotedPostID,
		"retweeted_post_id":       post.RetweetedPostID,
		"is_retweet":              post.IsRetweet,
		"is_quote":                post.IsQuote,
		"mentions_account":        post.Mentions(accountUserID, account),
		"reply_count":             post.ReplyCount,
		"retweet_count":           post.RetweetCount,
		"like_count":              post.LikeCount,
		"quote_count":             post.QuoteCount,
		"bookmark_count":          post.BookmarkCount,
		"view_count":              post.ViewCount,
		"url":                     post.URL(),
		"raw":                     raw,
	}
}

// Envelope wraps one record for the batch.
func Envelope(account string, exportedAt time.Time, recordType string, record map[string]any) map[string]any {
	return map[string]any{
		"schema_version": int64(1),
		"source":         "x",
		"account":        account,
		"exported_at":    common.ISOFormat(exportedAt),
		"record_type":    recordType,
		"record":         record,
	}
}

// FollowerPayload is the record shipped for an active follower.
func FollowerPayload(u User, firstSeen, lastSeen, unfollowedAt time.Time, followCount int64, isFollowing bool, sweepID string) map[string]any {
	raw := u.Raw
	if raw == nil {
		raw = map[string]any{}
	}
	var acctCreated, unfollowed string
	if !u.AccountCreated.IsZero() {
		acctCreated = common.ISOFormat(u.AccountCreated)
	}
	if !unfollowedAt.IsZero() {
		unfollowed = common.ISOFormat(unfollowedAt)
	}
	return map[string]any{
		"follower_user_id":   u.UserID,
		"screen_name":        u.ScreenName,
		"name":               u.Name,
		"bio":                u.Bio,
		"location":           u.Location,
		"profile_image_url":  u.ProfileImageURL,
		"is_blue_verified":   u.IsBlueVerified,
		"is_verified":        u.IsVerified,
		"is_protected":       u.IsProtected,
		"followers_count":    u.FollowersCount,
		"following_count":    u.FollowingCount,
		"tweets_count":       u.TweetsCount,
		"account_created_at": acctCreated,
		"is_following_back":  u.IsFollowingBack,
		"is_following":       isFollowing,
		"first_seen_at":      common.ISOFormat(firstSeen),
		"last_seen_at":       common.ISOFormat(lastSeen),
		"unfollowed_at":      unfollowed,
		"follow_count":       followCount,
		"last_sweep_id":      sweepID,
		"raw":                raw,
	}
}

// UnfollowedFollowerPayload updates a follower row when a sweep notices they
// are no longer following, preserving profile fields from their last raw snapshot.
func UnfollowedFollowerPayload(m StoredFollower, unfollowedAt time.Time, sweepID string, raw map[string]any) map[string]any {
	u, ok := NormalizeUser(raw)
	if !ok {
		u = User{UserID: m.UserID, ScreenName: m.ScreenName, Name: m.Name, Raw: raw}
	}
	if u.ScreenName == "" {
		u.ScreenName = m.ScreenName
	}
	if u.Name == "" {
		u.Name = m.Name
	}
	return FollowerPayload(u, m.FirstSeenAt, m.LastSeenAt, unfollowedAt, m.FollowCount, false, sweepID)
}

// FollowerEventPayload is the record shipped for one follow or unfollow transition.
func FollowerEventPayload(eventID, userID, screenName, name, eventType string, isInitial bool, occurredAt time.Time, sweepID string, raw map[string]any) map[string]any {
	if raw == nil {
		raw = map[string]any{}
	}
	return map[string]any{
		"event_id":            eventID,
		"follower_user_id":    userID,
		"screen_name":         screenName,
		"name":                name,
		"event_type":          eventType,
		"is_initial_snapshot": isInitial,
		"occurred_at":         common.ISOFormat(occurredAt),
		"sweep_id":            sweepID,
		"raw":                 raw,
	}
}

// NotificationPayload is the record shipped for one NotificationsTimeline item.
func NotificationPayload(n Notification) map[string]any {
	raw := n.Raw
	if raw == nil {
		raw = map[string]any{}
	}
	actors := make([]map[string]any, 0, len(n.Actors))
	for _, a := range n.Actors {
		actors = append(actors, map[string]any{
			"user_id":     a.UserID,
			"screen_name": a.ScreenName,
			"name":        a.Name,
		})
	}
	var primaryUserID, primaryScreenName, primaryName string
	if len(n.Actors) > 0 {
		primaryUserID = n.Actors[0].UserID
		primaryScreenName = n.Actors[0].ScreenName
		primaryName = n.Actors[0].Name
	}
	var targetPostID string
	if len(n.TargetPostIDs) > 0 {
		targetPostID = n.TargetPostIDs[0]
	}
	targetIDs := n.TargetPostIDs
	if targetIDs == nil {
		targetIDs = []string{}
	}
	return map[string]any{
		"notification_id":           n.NotificationID,
		"interaction_type":          n.InteractionType,
		"notification_icon":         n.NotificationIcon,
		"message":                   n.Message,
		"primary_actor_user_id":     primaryUserID,
		"primary_actor_screen_name": primaryScreenName,
		"primary_actor_name":        primaryName,
		"actor_count":               n.ActorCount,
		"actors":                    actors,
		"target_post_id":            targetPostID,
		"target_post_ids":           targetIDs,
		"is_tweet_entry":            n.IsTweetEntry,
		"occurred_at":               common.ISOFormat(n.OccurredAt),
		"sort_index":                n.SortIndex,
		"raw":                       raw,
	}
}
