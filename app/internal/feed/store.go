package feed

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// epoch is how the warehouse stores "absent" timestamps (AGENTS.md).
var epoch = time.Unix(0, 0).UTC()

// Store reads and writes base_feed and reads marts_feed. The tables and
// views are created by the Python ensure path (feed.py), never here.
type Store struct {
	DB      *sql.DB
	Timeout time.Duration
	Now     func() time.Time
	// Expand is overridden only by integration tests with isolated schemas.
	Expand func(string) string
	// ResolveX reads an X post for a pushed x.com url (xpost.go); nil
	// leaves X links as plain cards. Register sets ResolveXPost.
	ResolveX XResolver
	// ReadArticle checks a pushed card's article (pushread.go); nil checks
	// nothing. Register sets the shared ArticleReader's Read.
	ReadArticle ArticleCheck
}

func NewStore(databaseURL string, timeout time.Duration) (*Store, error) {
	db, err := pgpool.Open(databaseURL, pgpool.PoolFeed)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &Store{DB: db, Timeout: timeout, Now: time.Now}, nil
}

func (s *Store) q(query string) string {
	if s.Expand != nil {
		return s.Expand(query)
	}
	return warehouse.ExpandRelations(query)
}

func (s *Store) now() time.Time {
	if s.Now == nil {
		return time.Now().UTC()
	}
	return s.Now().UTC()
}

func (s *Store) ctx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.Timeout)
}

func orEpoch(t time.Time) time.Time {
	if t.IsZero() {
		return epoch
	}
	return t
}

func fromEpoch(t time.Time) *time.Time {
	if t.IsZero() || !t.After(epoch) {
		return nil
	}
	utc := t.UTC()
	return &utc
}

func tagsLiteral(tags []string) string {
	// A text[] literal: every element double-quoted with \ and " escaped.
	parts := make([]string, len(tags))
	for i, tag := range tags {
		parts[i] = `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(tag) + `"`
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func linksJSON(links []Link) (string, error) {
	if links == nil {
		links = []Link{}
	}
	raw, err := json.Marshal(links)
	return string(raw), err
}

// ListOptions selects cards for an agent; what Zach sees is Feed(). URLs
// keeps cards whose url, key or one of whose links is one of them: "is this
// already a card?" asked directly instead of by paging.
type ListOptions struct {
	Source           string
	ItemIDs          []string
	URLs             []string
	IncludeRemoved   bool
	IncludeDismissed bool
	Limit            int
}

const itemColumns = `i.item_id, i.source, i.item_key, i.title, i.body, i.url, i.links, i.image_url, i.media, i.embed, i.author, i.site,
	to_jsonb(i.tags), i.score, i.published_at, i.expires_at, i.metadata, i.pushed_by, i.created_at, i.updated_at,
	i.removed_at, i.removed_reason,
	COALESCE(e.impressions, 0), COALESCE(e.dwell_ms, 0), COALESCE(e.scroll_pasts, 0), COALESCE(e.opens, 0),
	COALESCE(e.links_opened, 0), COALESCE(e.read_ms, 0), COALESCE(e.expands, 0), COALESCE(e.dismissed, 0),
	COALESCE(e.dismiss_reason, ''), COALESCE(e.engaged, 0), COALESCE(e.engagement_score, 0), e.first_seen_at,
	COALESCE(e.saved, 0), e.saved_at, COALESCE(e.liked, 0), e.liked_at,
	COALESCE((SELECT max(v.version) FROM @feed_item_versions v WHERE v.item_id = i.item_id), 0)`

func (s *Store) List(ctx context.Context, opts ListOptions) ([]Item, error) {
	where := []string{"TRUE"}
	args := []any{}
	if opts.Source != "" {
		args = append(args, opts.Source)
		where = append(where, fmt.Sprintf("i.source = $%d", len(args)))
	}
	if len(opts.ItemIDs) > 0 {
		args = append(args, tagsLiteral(opts.ItemIDs))
		where = append(where, fmt.Sprintf("i.item_id = ANY($%d::text[])", len(args)))
	}
	if len(opts.URLs) > 0 {
		args = append(args, tagsLiteral(opts.URLs))
		n := len(args)
		where = append(where, fmt.Sprintf(`(i.url = ANY($%[1]d::text[]) OR i.item_key = ANY($%[1]d::text[])
			OR EXISTS (SELECT 1 FROM jsonb_array_elements(i.links) l WHERE l->>'url' = ANY($%[1]d::text[])))`, n))
	}
	if !opts.IncludeRemoved {
		where = append(where, "i.removed_at = 'epoch'")
	}
	if !opts.IncludeDismissed {
		where = append(where, "COALESCE(e.dismissed, 0) = 0")
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = 50
	}
	args = append(args, limit)
	return s.query(ctx, `SELECT `+itemColumns+`
		FROM @feed_items i LEFT JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		WHERE `+strings.Join(where, " AND ")+fmt.Sprintf(`
		ORDER BY i.created_at DESC, i.item_id LIMIT $%d`, len(args)), args...)
}

// Feed is what he is shown, on the phone and the web page: live, unexpired, undismissed cards he has not
// seen yet, ranked, then, so the feed never runs dry, seen cards he passed
// over. A card leaves the fresh part at its first impression (Zach,
// 2026-10-20: "after I've seen a post, don't show it to me again"), but an
// empty feed is worse (Zach, 2026-10-21: "doesn't do the thing where it says
// that the feed is empty anymore ... just have it always have more stuff"):
// when the unseen cards run out, the rest of the page is cards he saw without
// engaging (no open, share, save or 5 s on screen), least seen and longest
// ago first, marked Resurfaced. Cards he engaged with or saved never come back.
// freshCardsWhere is the Feed's unseen part (and UnseenCount's total): live,
// unexpired ($1 is now), undismissed and never shown.
const freshCardsWhere = `i.removed_at = 'epoch' AND (i.expires_at = 'epoch' OR i.expires_at > $1)
		  AND COALESCE(e.dismissed, 0) = 0 AND COALESCE(e.impressions, 0) = 0`

func (s *Store) Feed(ctx context.Context, limit int) ([]Item, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	// Read a wider pool than is shown so ranking has room to work.
	items, err := s.query(ctx, `SELECT `+itemColumns+`
		FROM @feed_items i LEFT JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		WHERE `+freshCardsWhere+`
		ORDER BY i.score DESC, i.created_at DESC LIMIT $2`, s.now(), limit*3)
	if err != nil {
		return nil, err
	}
	ranked := Rank(items)
	if len(ranked) >= limit {
		return ranked[:limit], nil
	}
	again, err := s.query(ctx, `SELECT `+itemColumns+`
		FROM @feed_items i JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		WHERE i.removed_at = 'epoch' AND (i.expires_at = 'epoch' OR i.expires_at > $1)
		  AND e.impressions > 0 AND e.dismissed = 0 AND e.engaged = 0 AND e.saved = 0
		ORDER BY e.impressions, e.last_event_at, i.score DESC, i.item_id LIMIT $2`, s.now(), limit-len(ranked))
	if err != nil {
		return nil, err
	}
	for i := range again {
		again[i].Resurfaced = true
	}
	return append(ranked, again...), nil
}

// UnseenCount is the true number of live, unexpired, undismissed cards Zach
// has not seen yet, independent of Feed's page limit.
func (s *Store) UnseenCount(ctx context.Context) (int64, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	var n int64
	err := s.DB.QueryRowContext(ctx, s.q(`SELECT count(*)
		FROM @feed_items i LEFT JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		WHERE `+freshCardsWhere+``), s.now()).Scan(&n)
	return n, err
}

// Saved is his read-later queue, most recently saved first. A saved card
// stays in it after it expires or an agent removes it from the feed: only he
// takes it out (unsave), or a dismissal.
func (s *Store) Saved(ctx context.Context, limit int) ([]Item, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	return s.query(ctx, `SELECT `+itemColumns+`
		FROM @feed_items i JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		WHERE e.saved = 1 AND e.dismissed = 0
		ORDER BY e.saved_at DESC, i.item_id LIMIT $1`, limit)
}

// Search is his feed history (Zach, voice memo 2026-10-24: "let me
// interactively search through all my past entries so I can easily find
// stuff that has been surfaced for me before"): every card he was shown,
// opened, saved or liked, including ones since dismissed, removed or
// expired. Every word in query must appear in the card's title, text,
// author, site, url, tags or embedded post; cards matching every word in
// the title come first, then the most recently seen. An empty query lists
// the whole history, most recently seen first.
func (s *Store) Search(ctx context.Context, query string, limit int) ([]Item, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	words := strings.Fields(query)
	if len(words) > 10 {
		words = words[:10]
	}
	args := []any{}
	matchAll, titleAll := []string{"TRUE"}, []string{}
	escape := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	for _, word := range words {
		args = append(args, "%"+escape.Replace(word)+"%")
		matchAll = append(matchAll, fmt.Sprintf("concat_ws(' ', i.title, i.body, i.author, i.site, i.url, array_to_string(i.tags, ' '),"+
			" i.embed->>'text', i.embed->>'author_name', i.embed->>'author_handle', i.embed->'quote'->>'text') ILIKE $%d", len(args)))
		titleAll = append(titleAll, fmt.Sprintf("i.title ILIKE $%d", len(args)))
	}
	order := ""
	if len(titleAll) > 0 {
		order = "(" + strings.Join(titleAll, " AND ") + ") DESC, "
	}
	args = append(args, limit)
	return s.query(ctx, `SELECT `+itemColumns+`
		FROM @feed_items i JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		WHERE (e.impressions > 0 OR e.opens > 0 OR e.saved = 1 OR e.liked = 1)
		  AND `+strings.Join(matchAll, " AND ")+`
		ORDER BY `+order+`e.last_event_at DESC NULLS LAST, i.created_at DESC, i.item_id
		LIMIT `+fmt.Sprintf("$%d", len(args)), args...)
}

// SetSaved puts cards in or takes them out of the read-later queue by
// recording save or unsave events, the same events the clients write, so an
// agent saving on his behalf ("save that for me") and a tap on a card
// are one history. Every id must name a card.
func (s *Store) SetSaved(ctx context.Context, ids []string, save bool, m Mutation) (int, error) {
	if len(ids) == 0 {
		return 0, invalid("pass item_id(s)")
	}
	known, err := s.List(ctx, ListOptions{ItemIDs: ids, IncludeRemoved: true, IncludeDismissed: true, Limit: len(ids)})
	if err != nil {
		return 0, err
	}
	found := map[string]bool{}
	for _, item := range known {
		found[item.ItemID] = true
	}
	kind := "unsave"
	if save {
		kind = "save"
	}
	now := s.now()
	events := make([]Event, 0, len(ids))
	for _, id := range ids {
		if !found[id] {
			return 0, fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		metadata := map[string]any{"via": "agent"}
		if m.Agent != "" {
			metadata["agent"] = m.Agent
		}
		if m.Reason != "" {
			metadata["reason"] = m.Reason
		}
		events = append(events, Event{EventID: newEventID(now), Type: kind, ItemID: id, OccurredAt: now, Metadata: metadata})
	}
	accepted, _, err := s.RecordEvents(ctx, events, m.Actor, "agent")
	return accepted, err
}

func newEventID(now time.Time) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("agent-%d-%s", now.UnixMilli(), hex.EncodeToString(b[:]))
}

func (s *Store) query(ctx context.Context, query string, args ...any) ([]Item, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	rows, err := s.DB.QueryContext(ctx, s.q(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []Item{}
	for rows.Next() {
		var (
			item                        Item
			tags, links, media, embed   []byte
			metadata                    []byte
			published, expires, removed time.Time
			dismissed, engaged, saved   int64
			liked                       int64
			firstSeen, savedAt, likedAt sql.NullTime
		)
		if err := rows.Scan(&item.ItemID, &item.Source, &item.Key, &item.Title, &item.Body, &item.URL, &links,
			&item.ImageURL, &media, &embed, &item.Author, &item.Site, &tags, &item.Score, &published, &expires, &metadata, &item.PushedBy,
			&item.CreatedAt, &item.UpdatedAt, &removed, &item.RemovedReason,
			&item.Engagement.Impressions, &item.Engagement.DwellMS, &item.Engagement.ScrollPasts,
			&item.Engagement.Opens, &item.Engagement.LinksOpened, &item.Engagement.ReadMS, &item.Engagement.Expands,
			&dismissed, &item.Engagement.DismissReason, &engaged, &item.Engagement.Score, &firstSeen,
			&saved, &savedAt, &liked, &likedAt, &item.Version); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(media, &item.Media)
		if item.Media == nil {
			item.Media = []Media{}
		}
		item.Embed = decodeEmbed(embed)
		_ = json.Unmarshal(links, &item.Links)
		if item.Links == nil {
			item.Links = []Link{}
		}
		_ = json.Unmarshal(tags, &item.Tags)
		if item.Tags == nil {
			item.Tags = []string{}
		}
		if len(metadata) > 0 {
			_ = json.Unmarshal(metadata, &item.Metadata)
		}
		item.PublishedAt, item.ExpiresAt, item.RemovedAt = fromEpoch(published), fromEpoch(expires), fromEpoch(removed)
		item.CreatedAt, item.UpdatedAt = item.CreatedAt.UTC(), item.UpdatedAt.UTC()
		item.Engagement.Dismissed, item.Engagement.Engaged = dismissed == 1, engaged == 1
		if firstSeen.Valid {
			item.Engagement.FirstSeenAt = fromEpoch(firstSeen.Time)
		}
		item.Engagement.Saved = saved == 1
		if savedAt.Valid {
			item.Engagement.SavedAt = fromEpoch(savedAt.Time)
		}
		item.Engagement.Liked = liked == 1
		if likedAt.Valid {
			item.Engagement.LikedAt = fromEpoch(likedAt.Time)
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// RecordEvents stores validated events; a repeated event_id is a duplicate,
// not an error, so a client can retry a batch blindly.
func (s *Store) RecordEvents(ctx context.Context, events []Event, clientName, device string) (accepted, duplicates int, err error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = tx.Rollback() }()
	statement := s.q(`
		INSERT INTO @feed_events (event_id, event_type, item_id, session_id, occurred_at, received_at,
			dwell_ms, visible_fraction, position, client_name, device, metadata)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb)
		ON CONFLICT (event_id) DO NOTHING`)
	now := s.now()
	for _, e := range events {
		metadata := []byte("{}")
		if e.Metadata != nil {
			if metadata, err = json.Marshal(e.Metadata); err != nil || len(metadata) > maxMetadataLen {
				return 0, 0, invalid("event %s: metadata must be JSON under %d bytes", e.EventID, maxMetadataLen)
			}
		}
		position := int64(-1)
		if e.Position != nil {
			position = *e.Position
		}
		res, err := tx.ExecContext(ctx, statement, e.EventID, e.Type, e.ItemID, e.SessionID, e.OccurredAt.UTC(), now,
			e.DwellMS, e.VisibleFraction, position, clientName, device, string(metadata))
		if err != nil {
			return 0, 0, fmt.Errorf("record event %s: %w", e.EventID, err)
		}
		if n, _ := res.RowsAffected(); n == 1 {
			accepted++
		} else {
			duplicates++
		}
	}
	return accepted, duplicates, tx.Commit()
}

// EventQuery selects raw engagement events.
type EventQuery struct {
	ItemID string
	Source string
	Types  []string
	Since  time.Time
	Limit  int
}

func (s *Store) Events(ctx context.Context, q EventQuery) ([]Event, error) {
	where := []string{"TRUE"}
	args := []any{}
	if q.ItemID != "" {
		args = append(args, q.ItemID)
		where = append(where, fmt.Sprintf("e.item_id = $%d", len(args)))
	}
	if q.Source != "" {
		args = append(args, q.Source)
		where = append(where, fmt.Sprintf("i.source = $%d", len(args)))
	}
	if len(q.Types) > 0 {
		args = append(args, tagsLiteral(q.Types))
		where = append(where, fmt.Sprintf("e.event_type = ANY($%d::text[])", len(args)))
	}
	if !q.Since.IsZero() {
		args = append(args, q.Since)
		where = append(where, fmt.Sprintf("e.occurred_at >= $%d", len(args)))
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	args = append(args, limit)
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	rows, err := s.DB.QueryContext(ctx, s.q(`
		SELECT e.event_id, e.event_type, e.item_id, e.session_id, e.occurred_at, e.received_at, e.dwell_ms,
		       e.visible_fraction, e.position, e.client_name, e.device, e.metadata
		FROM @feed_events e LEFT JOIN @feed_items i ON i.item_id = e.item_id
		WHERE `+strings.Join(where, " AND ")+fmt.Sprintf(`
		ORDER BY e.occurred_at DESC, e.event_id LIMIT $%d`, len(args))), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := []Event{}
	for rows.Next() {
		var (
			e        Event
			position int64
			metadata []byte
		)
		if err := rows.Scan(&e.EventID, &e.Type, &e.ItemID, &e.SessionID, &e.OccurredAt, &e.ReceivedAt, &e.DwellMS,
			&e.VisibleFraction, &position, &e.ClientName, &e.Device, &metadata); err != nil {
			return nil, err
		}
		e.OccurredAt, e.ReceivedAt = e.OccurredAt.UTC(), e.ReceivedAt.UTC()
		if position >= 0 {
			e.Position = &position
		}
		if len(metadata) > 0 && string(metadata) != "{}" {
			_ = json.Unmarshal(metadata, &e.Metadata)
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// SourceStats is a row of marts_feed.source_engagement plus the same source's
// cards first seen in the requested window, from marts_feed.item_engagement.
// The Window fields follow the window; every other field is all time.
type SourceStats struct {
	Source         string     `json:"source"`
	Items          int64      `json:"items"`
	LiveItems      int64      `json:"live_items"`
	ItemsSeen      int64      `json:"items_seen"`
	Impressions    int64      `json:"impressions"`
	DwellMS        int64      `json:"dwell_ms"`
	ItemsOpened    int64      `json:"items_opened"`
	ReadMS         int64      `json:"read_ms"`
	ItemsEngaged   int64      `json:"items_engaged"`
	ItemsDismissed int64      `json:"items_dismissed"`
	ItemsSaved     int64      `json:"items_saved"`
	ItemsLiked     int64      `json:"items_liked"`
	OpenRate       *float64   `json:"open_rate"`
	EngagedRate    *float64   `json:"engaged_rate"`
	DismissRate    *float64   `json:"dismiss_rate"`
	AvgScore       *float64   `json:"avg_engagement_score"`
	LastPushedAt   *time.Time `json:"last_pushed_at,omitempty"`
	LastEventAt    *time.Time `json:"last_event_at,omitempty"`

	WindowItemsSeen    int64    `json:"window_items_seen"`
	WindowItemsOpened  int64    `json:"window_items_opened"`
	WindowItemsEngaged int64    `json:"window_items_engaged"`
	WindowAvgScore     *float64 `json:"window_avg_engagement_score"`
}

// Share is one share event in the window and, when one matches, what Zach
// wrote when he sent the card on.
type Share struct {
	ItemID   string         `json:"item_id"`
	Source   string         `json:"source"`
	Title    string         `json:"title"`
	SharedAt time.Time      `json:"shared_at"`
	Message  *SharedMessage `json:"message"`
}

// SharedMessage is the first self-priority email or Slack message on the
// timeline within shareMessageWindow after the share whose snippet contains
// the first shareTitlePrefix characters of the card's title (any case).
type SharedMessage struct {
	Adapter string `json:"adapter"`
	EventID string `json:"event_id"`
	Snippet string `json:"snippet"` // The first 200 characters.
}

const (
	shareMessageWindow = "5 minutes"
	shareTitlePrefix   = 30
)

// TasteStats is one curation section (the card's metadata.taste) for the
// window. Labels that differ only by case, surrounding spaces or a trailing
// colon are one section, shown in their most common spelling; Taste is ""
// for cards without one.
type TasteStats struct {
	Taste       string   `json:"taste"`
	ItemsSeen   int64    `json:"items_seen"`   // Cards first seen in the window.
	ItemsOpened int64    `json:"items_opened"` // Of those, opened at least once.
	OpenShare   *float64 `json:"open_share"`   // items_opened / items_seen, 2 places; null when none seen.
	AvgScore    *float64 `json:"avg_engagement_score"`
	LiveUnseen  int64    `json:"live_unseen"` // Not removed, not expired, never seen: what is still waiting.
}

// TagStats is one normalized tag for the window. Tags are lowercased with
// runs of spaces and hyphens collapsed to a single hyphen (no stemming);
// only tags with at least 3 seen in the window or 3 live unseen are listed.
type TagStats struct {
	Tag         string   `json:"tag"`
	ItemsSeen   int64    `json:"items_seen"`   // Cards first seen in the window.
	ItemsOpened int64    `json:"items_opened"` // Of those, opened at least once.
	OpenShare   *float64 `json:"open_share"`   // items_opened / items_seen, 2 places; null when none seen.
	AvgScore    *float64 `json:"avg_engagement_score"`
	LiveUnseen  int64    `json:"live_unseen"` // Not removed, not expired, never seen: what is still waiting.
}

// StatsQuery selects the window and the optional breakdown.
type StatsQuery struct {
	Source string
	Since  time.Time
	By     string // "", "taste" or "tag".
}

// Stats is the agent's read of how the feed is landing.
type Stats struct {
	Sources      []SourceStats    `json:"sources"`
	EventsByType map[string]int64 `json:"events_by_type"`
	Since        time.Time        `json:"since"`
	Sessions     int64            `json:"sessions"` // Sittings starting in the window; all sources, emulator excluded.
	Shares       []Share          `json:"shares"`
	ByTaste      []TasteStats     `json:"by_taste,omitempty"`
	ByTag        []TagStats       `json:"by_tag,omitempty"`
	TopItems     []Item           `json:"top_items"`
	Ignored      []Item           `json:"ignored"`
	// PhoneApp is the update and runtime the phone last reported (a Feed
	// sitting or an offline sync), whatever the window; nil before any has.
	PhoneApp *PhoneApp `json:"phone_app"`
}

// StatsBreakdowns are the values --by accepts.
var StatsBreakdowns = []string{"taste", "tag"}

func (s *Store) Stats(ctx context.Context, query StatsQuery) (Stats, error) {
	source, since := query.Source, query.Since
	out := Stats{Sources: []SourceStats{}, EventsByType: map[string]int64{}, Since: since, Shares: []Share{}}
	if query.By != "" && !slices.Contains(StatsBreakdowns, query.By) {
		return out, invalid("unknown by %q; valid: %s", query.By, strings.Join(StatsBreakdowns, ", "))
	}
	qctx, cancel := s.ctx(ctx)
	defer cancel()
	rows, err := s.DB.QueryContext(qctx, s.q(`
		SELECT s.source, s.items, s.live_items, s.items_seen, s.impressions, s.dwell_ms, s.items_opened, s.read_ms, s.items_engaged,
		       s.items_dismissed, s.open_rate::float8, s.engaged_rate::float8, s.dismiss_rate::float8,
		       s.avg_engagement_score::float8, s.last_pushed_at, s.last_event_at, s.items_saved, s.items_liked,
		       COALESCE(w.seen, 0), COALESCE(w.opened, 0), COALESCE(w.engaged, 0), w.avg_score::float8
		FROM @marts_feed_source_engagement s
		LEFT JOIN (
			SELECT source, count(*) AS seen, count(*) FILTER (WHERE opens > 0) AS opened,
			       count(*) FILTER (WHERE engaged = 1) AS engaged,
			       round(avg(engagement_score)::numeric, 2) AS avg_score
			FROM @marts_feed_item_engagement WHERE first_seen_at >= $2 GROUP BY source
		) w ON w.source = s.source
		WHERE ($1 = '' OR s.source = $1) ORDER BY s.items DESC, s.source`), source, since)
	if err != nil {
		return out, err
	}
	for rows.Next() {
		var (
			row              SourceStats
			pushed, lastSeen sql.NullTime
		)
		if err := rows.Scan(&row.Source, &row.Items, &row.LiveItems, &row.ItemsSeen, &row.Impressions, &row.DwellMS,
			&row.ItemsOpened, &row.ReadMS, &row.ItemsEngaged, &row.ItemsDismissed, &row.OpenRate, &row.EngagedRate,
			&row.DismissRate, &row.AvgScore, &pushed, &lastSeen, &row.ItemsSaved, &row.ItemsLiked,
			&row.WindowItemsSeen, &row.WindowItemsOpened, &row.WindowItemsEngaged, &row.WindowAvgScore); err != nil {
			rows.Close()
			return out, err
		}
		if pushed.Valid {
			row.LastPushedAt = fromEpoch(pushed.Time)
		}
		if lastSeen.Valid {
			row.LastEventAt = fromEpoch(lastSeen.Time)
		}
		out.Sources = append(out.Sources, row)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return out, err
	}
	typeRows, err := s.DB.QueryContext(qctx, s.q(`
		SELECT e.event_type, count(*)
		FROM @feed_events e LEFT JOIN @feed_items i ON i.item_id = e.item_id
		WHERE e.occurred_at >= $1 AND ($2 = '' OR i.source = $2)
		GROUP BY e.event_type`), since, source)
	if err != nil {
		return out, err
	}
	for typeRows.Next() {
		var (
			kind string
			n    int64
		)
		if err := typeRows.Scan(&kind, &n); err != nil {
			typeRows.Close()
			return out, err
		}
		out.EventsByType[kind] = n
	}
	typeRows.Close()
	if err := typeRows.Err(); err != nil {
		return out, err
	}
	// Use the sitting rollup, including historical session stitching. Only
	// started_at is read so this works before the rebuilt view is deployed.
	// Visits span sources; source filters apply to cards and events only.
	if err := s.DB.QueryRowContext(qctx, s.q(`
		SELECT count(*) FROM @marts_feed_sessions WHERE started_at >= $1`), since).Scan(&out.Sessions); err != nil {
		return out, err
	}
	if out.PhoneApp, err = s.phoneApp(qctx); err != nil {
		return out, err
	}
	if out.Shares, err = s.shares(qctx, source, since); err != nil {
		return out, err
	}
	switch query.By {
	case "taste":
		if out.ByTaste, err = s.tasteStats(qctx, source, since); err != nil {
			return out, err
		}
	case "tag":
		if out.ByTag, err = s.tagStats(qctx, source, since); err != nil {
			return out, err
		}
	}
	sourceFilter := ""
	args := []any{}
	if source != "" {
		args = append(args, source)
		sourceFilter = " AND i.source = $1"
	}
	if out.TopItems, err = s.query(ctx, `SELECT `+itemColumns+`
		FROM @feed_items i JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		WHERE e.engaged = 1`+sourceFilter+`
		ORDER BY e.engagement_score DESC, e.read_ms + e.dwell_ms DESC LIMIT 10`, args...); err != nil {
		return out, err
	}
	// Seen at least twice and never opened, expanded, read or dismissed:
	// what the feed keeps showing that is not landing.
	out.Ignored, err = s.query(ctx, `SELECT `+itemColumns+`
		FROM @feed_items i JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		WHERE e.impressions >= 2 AND e.engaged = 0 AND e.dismissed = 0`+sourceFilter+`
		ORDER BY e.impressions DESC LIMIT 10`, args...)
	return out, err
}

func (s *Store) shares(ctx context.Context, source string, since time.Time) ([]Share, error) {
	rows, err := s.DB.QueryContext(ctx, s.q(`
		SELECT e.item_id, i.source, i.title, e.occurred_at, m.adapter, m.event_id, m.snippet
		FROM @feed_events e JOIN @feed_items i ON i.item_id = e.item_id
		LEFT JOIN LATERAL (
			SELECT t.adapter, t.event_id, left(t.snippet, 200) AS snippet
			FROM @timeline_events t
			WHERE t.priority = 'self' AND t.adapter IN ('gmail_email', 'slack_message')
			  AND t.occurred_at >= e.occurred_at AND t.occurred_at <= e.occurred_at + interval '`+shareMessageWindow+`'
			  AND btrim(i.title) <> ''
			  AND strpos(lower(t.snippet), lower(left(btrim(i.title), $3))) > 0
			ORDER BY t.occurred_at, t.adapter, t.event_id LIMIT 1
		) m ON true
		WHERE e.event_type = 'share' AND e.occurred_at >= $1 AND ($2 = '' OR i.source = $2)
		ORDER BY e.occurred_at DESC, e.event_id`), since, source, shareTitlePrefix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Share{}
	for rows.Next() {
		var (
			share                     Share
			adapter, eventID, snippet sql.NullString
		)
		if err := rows.Scan(&share.ItemID, &share.Source, &share.Title, &share.SharedAt, &adapter, &eventID, &snippet); err != nil {
			return nil, err
		}
		share.SharedAt = share.SharedAt.UTC()
		if eventID.Valid {
			share.Message = &SharedMessage{Adapter: adapter.String, EventID: eventID.String, Snippet: snippet.String}
		}
		out = append(out, share)
	}
	return out, rows.Err()
}

func (s *Store) tasteStats(ctx context.Context, source string, since time.Time) ([]TasteStats, error) {
	rows, err := s.DB.QueryContext(ctx, s.q(`
		WITH cards AS (`+tasteCardsSQL(`$2 = '' OR i.source = $2`)+`)
		SELECT mode() WITHIN GROUP (ORDER BY label) AS taste,
		       count(*) FILTER (WHERE first_seen_at >= $1) AS seen,
		       count(*) FILTER (WHERE first_seen_at >= $1 AND opens > 0) AS opened,
		       round(avg(engagement_score) FILTER (WHERE first_seen_at >= $1)::numeric, 2)::float8 AS avg_score,
		       count(*) FILTER (WHERE live_unseen) AS live_unseen
		FROM cards GROUP BY lower(label)
		HAVING count(*) FILTER (WHERE first_seen_at >= $1 OR live_unseen) > 0
		ORDER BY seen DESC, taste`), since, source, s.now())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []TasteStats{}
	for rows.Next() {
		var row TasteStats
		if err := rows.Scan(&row.Taste, &row.ItemsSeen, &row.ItemsOpened, &row.AvgScore, &row.LiveUnseen); err != nil {
			return nil, err
		}
		if row.ItemsSeen > 0 {
			share := math.Round(float64(row.ItemsOpened)/float64(row.ItemsSeen)*100) / 100
			row.OpenShare = &share
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// tasteCardsSQL and tagCardsSQL are the per-card rows behind --by taste,
// --by tag and a push's stock note, so all three count a section or tag
// alike. $3 is now; where filters the cards. A section label drops case,
// surrounding spaces and a trailing colon (normalizeTasteLabel is its Go
// twin); a tag is lowercased with runs of spaces and hyphens as one hyphen
// (normalizeTagKey).
func tasteCardsSQL(where string) string {
	return `
		SELECT btrim(regexp_replace(btrim(COALESCE(i.metadata->>'taste', '')), ':+$', '')) AS label,
		       e.first_seen_at, e.opens, e.engagement_score, ` + liveUnseenSQL + ` AS live_unseen
		FROM @feed_items i JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		WHERE ` + where
}

func tagCardsSQL(where string) string {
	return `
		SELECT DISTINCT i.item_id, btrim(lower(regexp_replace(btrim(raw_tag), '[\s-]+', '-', 'g')), '-') AS tag,
		       e.first_seen_at, e.opens, e.engagement_score, ` + liveUnseenSQL + ` AS live_unseen
		FROM @feed_items i JOIN @marts_feed_item_engagement e ON e.item_id = i.item_id
		CROSS JOIN LATERAL unnest(i.tags) AS raw_tag
		WHERE ` + where
}

const liveUnseenSQL = `(e.first_seen_at IS NULL AND e.removed_at IS NULL AND (e.expires_at IS NULL OR e.expires_at > $3))`

func (s *Store) tagStats(ctx context.Context, source string, since time.Time) ([]TagStats, error) {
	rows, err := s.DB.QueryContext(ctx, s.q(`
		WITH cards AS (`+tagCardsSQL(`$2 = '' OR i.source = $2`)+`)
		SELECT tag,
		       count(*) FILTER (WHERE first_seen_at >= $1) AS seen,
		       count(*) FILTER (WHERE first_seen_at >= $1 AND opens > 0) AS opened,
		       round(avg(engagement_score) FILTER (WHERE first_seen_at >= $1)::numeric, 2)::float8 AS avg_score,
		       count(*) FILTER (WHERE live_unseen) AS live_unseen
		FROM cards
		WHERE tag <> ''
		GROUP BY tag
		HAVING count(*) FILTER (WHERE first_seen_at >= $1) >= 3 OR count(*) FILTER (WHERE live_unseen) >= 3
		ORDER BY seen DESC, live_unseen DESC, tag`), since, source, s.now())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []TagStats{}
	for rows.Next() {
		var row TagStats
		if err := rows.Scan(&row.Tag, &row.ItemsSeen, &row.ItemsOpened, &row.AvgScore, &row.LiveUnseen); err != nil {
			return nil, err
		}
		if row.ItemsSeen > 0 {
			share := math.Round(float64(row.ItemsOpened)/float64(row.ItemsSeen)*100) / 100
			row.OpenShare = &share
		}
		out = append(out, row)
	}
	return out, rows.Err()
}
