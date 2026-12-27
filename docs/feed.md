# The Feed tab

A card feed in the PDW phone app, and on a page in the web app, that agents fill through `pdw feed` (or the `feed_*` MCP
tools), with detailed engagement logging into the warehouse. Built 2026-10-20 from Zach's
request for a Muse-style feed he owns, measured the way a social feed measures its readers.
Agents: the how-to is `pdw readme feed` (`app/internal/guide/topics/feed.md`).

## How it works

```
agent ── pdw feed push / feed_push ──▶ app (app/internal/feed) ──▶ base_feed.items
agent ── pdw feed get / edit / remove / restore / history ──▶ the same tools
                         every change ──trigger──▶ base_feed.item_versions (append-only)
phone, web ── GET /api/feed ◀── ranked unseen live cards (score, freshness, sources interleaved),
                           then resurfaced seen-but-skipped cards so it is never empty
phone, web ── POST /api/feed/events ──▶ base_feed.events ──▶ marts_feed.item_engagement / source_engagement / sessions
                                                  └──▶ timeline.events (open / dismiss, tier self)
```

- **Items** (`base_feed.items`) are idempotent on `(source, item_key)`; `item_id` is
  `source:key` and the key defaults to the url. Removal is soft (`removed_at`). `links`
  (jsonb, at most 10 `{url, title, site}`) are more links on one card, shown as rows under
  the body; `url` stays the main tap target and, if absent, is the first link.
- **Rich cards** (added 2026-10-20 from Zach's screen recordings of his PDW, Instagram and
  X feeds: "make my feed as maximally interesting and engaging as possible"): `media`
  (jsonb, at most 10 `{type: image|video|gif, url, thumbnail_url, width, height, alt}`) is a
  full-bleed swipeable carousel; `embed` (jsonb, `{}` = none) is a post shown natively in
  the card. The one embed type is `x_post` (author, avatar, verified, text, created_at,
  replies/reposts/likes/views, media, quote, the author's own thread). The push path fills
  it for any card whose url is an x.com/twitter.com status (`xpost.go`, from
  `api.fxtwitter.com`, 8 s timeout, 8 at a time); a post it cannot read stays a plain card
  and the push still succeeds. Since 2026-10-23 (voice memo: "look at the Muse feed
  structure ... I like how the Muse feed is displayed") every card is one row laid out like
  Muse's feed: the source icon in a left column; beside it the headline with its age and a
  `...` menu, a few lines of text with links in blue, the picture inset with rounded
  corners, and an action row led by the heart (like), then Details, open page, share and
  save. An X post keeps X's own row (its heart is the like button). A tap opens the detail
  view (whole thread or summary, every photo, all links); the compass opens the page.
  **Videos play in the card** (same memo: "embed videos if possible"; `video.ts`,
  `video-player.tsx`): a card whose url is a YouTube or Vimeo video, or whose one media item
  is a video (an X post's mp4), shows a poster and plays in place in a WebView (YouTube's
  embedded player, or a plain `<video>` sent with no referrer because video.twimg.com
  refuses a foreign one). TikTok videos and Instagram reels play the same way, upright
  (4:5), since 2026-10-24 (voice memo: "video content ... stuff from X ... Instagram, other
  things"): TikTok's player in a frame (on Android told it runs in Chrome, or it shows a
  "watch on TikTok" gate), Instagram's embed page loaded as the page itself (it refuses
  frames) with a script that fills the frame with its video. An Instagram `/p/` link stays a
  photo card. One video plays at a time; leaving the screen stops it. A video
  among several photos still plays in the system player. A rail of source
  bubbles at the top (ringed while a source has unseen cards) narrows the feed to one
  source.
- **Search past cards** (added 2026-10-24 from Zach's voice memo: "let me interactively
  search through all my past entries so I can easily find stuff that has been surfaced for
  me before"). The magnifying glass at the top right of the Feed opens a search box; the
  list becomes his feed history, searched as he types (250 ms after the last key):
  `GET /api/feed/search?q=...&limit=` (`Store.Search`) returns every card he was shown,
  opened, saved or liked, including ones since dismissed, removed or expired. Every word
  must appear (case-insensitive substring) in the title, text, author, site, url, tags or
  embedded X post; cards with every word in the title come first, then the most recently
  seen. An empty box lists the whole history. Results are ordinary cards (open, save, like,
  hide all work); impressions there log `view: search`, and each search logs a `ui` event
  `search` with the query and result count.
- **The whole article in the detail view** (added 2026-10-24 from Zach's voice memo: "embed
  the entire article content directly inline instead of me having to tap out ... with the
  images and all that stuff right there"). A card that is not an X post or a video shows,
  under its summary, the full article at its url: `GET /api/feed/article?url=...`
  (`article.go`) fetches the page with a desktop Safari agent (12 s timeout, 8 MiB cap,
  public addresses only: loopback, private, link-local and CGNAT addresses are refused after
  DNS), keeps the readable part with Mozilla's Readability algorithm
  (`codeberg.org/readeck/go-readability/v2`), strips scripts, styles, forms, frames (an
  iframe becomes a link), event handlers, inline styles and non-http(s) links, and answers
  `{url, title, byline, site, image_url, published_at, language, html, words}`; a page under
  80 words (a login wall, an app, a PDF) is a 422 and the phone says to open the page. Reads
  are cached in memory for 6 hours (failures 10 minutes), and concurrent reads share one
  fetch. The phone (`article.ts`, `article-view.tsx`) shows it in a WebView as tall as its
  content, in the app's colors and type, under a nonce-only CSP; it hides the article's copy
  of the photo the card already shows, and adds the page's lead image when the card has
  none. Every link tap goes to the in-app browser like any other link. The laptop page reads the
  same route into a sandboxed frame; see [The page on the laptop](#the-page-on-the-laptop).
  When an inline article fails online, a full-width “Open the page” button opens the card’s primary URL in the tracked browser; a cached 422 shows it immediately for a day, while offline failures keep their offline message.
- **Ready to read offline** (added 2026-10-26 from Zach's email: "Have pdw feed download
  it's items and articles so stuff is ready to read offline"). After every fresh feed page
  the app gets online, the phone (`offline-sync.ts`, then `offline.ts`, the plan and
  bookkeeping in `offline-store.ts`) writes the page to disk and downloads every saved card
  and the first 40 cards of the page in served order, seen or not. Every one gets its
  pictures (photos, video posters, an X post's avatar, media and quoted post, the source
  icon) into expo-image's disk cache. Every one
  with an article gets the article, read through the same `GET /api/feed/article`, into
  `Documents/pdw-offline/` with up to 15 of its pictures (3 MB each, 8 MB per article; past
  that a picture stays a network image and is hidden offline), three articles at a time.
  No server change and no batch endpoint: the server's 6-hour read cache serves it, and the
  phone asks for a url once (a page with no article is not asked again for a day). An
  article opened online is kept too. The detail view reads the stored copy first, its
  pictures inlined as `data:` URIs, and says "Saved offline"; one not downloaded says so
  when there is no connection. Offline, the feed shows a banner with the age of its cards,
  and when the page on disk is past the cold start's 3 days it still shows one up to 14
  days old. The store keeps 250 MB at most and 14 days for cards no longer in the feed or
  Saved; over the cap the least recently opened go first, saved cards last. **Videos are not
  downloaded** (an embedded player cannot be stored and an mp4 is large): offline a video
  shows its poster and "Needs a connection to play". Pages opened in the feed's browser are
  not downloaded either. A fresh page comes from the Feed tab's own loads, from the
  Review tab's Feed door (every Review paint, foreground and 60 s tick fetches the feed),
  and from the app launching or coming to the front on any other tab (the copy had
  only been refreshed by opening the Feed tab, so days spent only in Review left the
  offline page old, removed cards included). Outside the Feed tab it
  runs at most once every 30 minutes unless the served or saved card ids changed; it logs
  no `load` and no `impression`, and leaves out hides still waiting to upload. A Feed tab
  already on screen keeps its list until its own next load; when that load fails offline it
  shows the newer page from disk. A card hidden on the older list is taken out of the newer
  page on disk rather than that list being written over it. Each run logs a `ui`
  `offline_prefetch` event (`trigger` = `feed`, `review_door` or `foreground`; `cards`,
  `media_urls`, `planned`, `articles`, `failed`, `stopped_offline`, `stored`,
  `store_bytes`, since 2026-12-04 `update_id`, `channel`, `runtime_version` as on
  `session_start`, and since 2026-12-05 `failed_urls`: up to 10 `{url, reason}`, the
  reason being the server's text for a 422 ("the page answered HTTP 403"), else
  `http_<status>` or `unknown`, so an agent can name the cards that will not read offline;
  `dwell_ms` = how long it took), and the `ui` `article` event says `offline: true` when
  the article came from the phone. Offline means a request that never reached the server;
  the app has no network-type check, so it downloads on cellular too.
- **Card context** (added 2026-10-21 after reviewing the recordings): `GET /api/feed`
  sends the phone only `hn_points` and `hn_comments`. No card has a line above it saying
  why it is here: the `taste` line (and an X post's title in that spot) came out on
  2026-10-24 because Zach did not want it. A Muse card drops its leading `*kind*` line
  and shows its "**For you:**" text as the summary, without Muse as the author; a Hacker
  News card shows points and comments as a counts row (tap: the discussion) instead of the
  "80 points · 14 comments on Hacker News · discussion" line (`mobile/.../card-context.ts`).
  A reload that brings new cards while he is scrolled down shows X's "N new" pill; a tap
  on an X post's author opens their profile.
- **Versions** (`base_feed.item_versions`, added 2026-10-20 at Zach's request that "if
  something is edited or deleted the past versions persist"): an `AFTER INSERT OR UPDATE OR
  DELETE` trigger on `base_feed.items` (`internal.feed_item_version`) writes one row per
  change: `version` (1, 2, ... per card), `action` (`create`, `update`, `rank`, `remove`,
  `restore`, `delete`, or `baseline` for cards that predate versioning), `actor` (the pdw
  client), `agent`, `reason`, `restored_from`, `changed_fields`, `diff`
  (`{field: {from, to}}`) and the full `snapshot`. Because the trigger, not the Go code,
  writes history, no path (a tool, a superuser's SQL) changes a card without a version, and
  a write that changes nothing visible writes none. The Go module names the actor, agent,
  reason and action through transaction-local settings (`pdw.feed_*`); plain SQL is
  classified from what changed. `internal.feed_item_versions_immutable` refuses UPDATE,
  DELETE and TRUNCATE on the versions table. A hard DELETE of a card leaves a `delete`
  tombstone whose snapshot is the card as it was, and `restore` recreates it from that.
- **Events** (`base_feed.events`) are written by the phone and the web page with device-generated ids, so a
  retried batch is counted once. **Every duration is active time** (since 2026-10-24, from Zach:
  "Don't count inactive time as spending time on it"; `mobile/src/features/feed/active-time.ts`):
  time counts while the app is in front and he touched it in the last minute, or while a
  video plays (in the feed's own browser since 2026-10-24: a touch, scroll or key on the page
  in the last minute, or a video or audio playing there). Time in another app, with the phone locked or
  with the screen untouched past a minute counts nothing. A `close` and `session_end` keep
  the clock time in `metadata.wall_ms`; a detail view's `close` subtracts the link and
  video time opened from it (`metadata.nested_ms`), which have closes of their own. Before
  2026-10-24 durations were clock time and a detail view also counted its links: the
  plasma-arc speaker card's 14 minutes on 2026-10-23 was the detail view left open while
  he was in Instagram. Types: `session_start`, `session_end` (dwell = sitting
  length; metadata: cards seen, deepest position, acts), `impression` (one stretch of a card
  at least 50% on screen: `dwell_ms` at or above 50%, `visible_fraction` = peak, `position`,
  `metadata.visible_ms` = any part on screen; on the phone, `replaced-list.ts` holds finished
  impressions while a `first` or `stale` reload is about to replace a list within 120 px of the
  top — starting with the cached first paint — and on commit or screen exit posts holds of 300 ms
  or more and drops shorter flashes, settling early if the reader scrolls past 120 px), `open` (`metadata.mode` detail, browser, or reader before 2026-10-20;
  a browser open carries `metadata.url` and `link_index`, 0 = the main url),
  `close` (`dwell_ms` = active time after the open; the detail view adds `scroll_depth` and `nested_ms`), `expand`
  (tapped "More"), `dismiss` (`metadata.reason`: `not_interested`,
  `less_like_this`, or `swipe` = swiped left, since 2026-10-23) / `undismiss` (the 5-second Undo),
  `like` / `unlike` (the heart; `metadata.via` `button`, `menu` or `detail`), `share` (tapped the paper plane or share button, or swiped left before 2026-10-23, to email
  the card from the default mail app; `metadata.via` = `mailto`, `superhuman` before 2026-10-21),
  `media` (`metadata.action`: `swipe` a carousel, `play` a video, `view` a photo opened full
  screen, `view_swipe` to another photo there, `share` one photo from it; `index` is the
  photo's place in the card's media; the detail view adds `metadata.in` = `detail`).
  A tap on a photo in an X post (feed or detail) or in the detail view's carousel opens
  the full-screen viewer: swipe between photos, pinch or double-tap to zoom, and the share
  button downloads that one photo (X photos at `name=orig`) to the share sheet.
  A `close` with `metadata.mode` `video` is watch time; `metadata.inline` = it played in
  the card (a `media` `play` with `inline` starts it). Inline video closes carry
  `metadata.autoplay`: true when playback started automatically, false when he started it.
  `save` / `unsave` put a card in or out of his read-later queue (`metadata.via`: `button`,
  `swipe`, `menu`, `detail`, `undo`, or `agent` when `feed_save` did it for him).
- **What he does inside a page** (`web`, since 2026-10-24, from Zach: "It'd be better if it
  measured everything I was doing inside the open web view, so that way it can see if I'm
  actually interacting and what I'm actually doing"). Links open in the feed's own browser
  (`mobile/src/features/feed/tracked-browser.tsx`, a WebView), not the system browser, and
  a script in each page (`web-tracker.ts`) reports what he does. Every `web` event has the
  card's `item_id` and `metadata.action`, `via`, `link_index` and `url` (the page):
  - `page`: one per page he visited, when he leaves it. `dwell_ms` = active time on it;
    `metadata`: `title`, `description`, `site_name`, `words`, `page_index` (0 = the link
    he opened, then each page he went on to), `from_url`, `max_scroll_pct`, `scrolls`,
    `taps`, `links_tapped`, `selections`, `copies`, `fields`, `media_plays`, `headings`
    (the headings he scrolled past, in order) and `read`: the paragraphs he stopped on,
    each with its active time (`ms`, two seconds or more, longest first, at most 20).
  - `tap` (`tag`, `text`, `href` when a link), `select` (selected text), `copy`, `media`
    (`media_action` play, pause, ended; `kind`, `src`, `t`, `duration`), `field` (a form
    field got focus: `field_type` only; what he types is never read), `open_external` (he
    sent the page to the system browser with the compass, or the page opened an app link).
  - The browser `close` adds `pages`, `final_url` and `external` (true = the system browser
    showed it, so nothing inside was seen). Instagram, X, TikTok, Threads and Facebook links
    still open in the system browser, which hands them to the app he is signed in to.
  - Query: `SELECT occurred_at, item_id, dwell_ms, metadata->>'url', metadata->>'max_scroll_pct', metadata->'read' FROM base_feed.events WHERE event_type = 'web' AND metadata->>'action' = 'page' ORDER BY occurred_at DESC LIMIT 20`.
- **Everything else he does** (added 2026-10-21 from Zach's voice memo: "collect
  everything ... a surveillance state of me that you can query later to understand how I'm
  using it"). Three more event types, which need no card:
  - `load`: one fetch of the feed. `dwell_ms` = how long it took; `metadata.trigger`
    (`first`, `stale` = back after 10 minutes, `pull`), `ok`, `cards`, `saved`, and
    `item_ids`, the served order (cut at 12 KB, `item_ids_truncated`), so a query can
    tell what he was shown but never scrolled to.
  - `scroll`: one gesture, finger down to the list at rest (`scroll-gestures.ts`).
    `dwell_ms` = its length; `metadata`: `from_y`, `to_y`, `distance`, `direction`,
    `drag_ms`, `release_velocity` (points/ms), `momentum`, `from_card` / `to_card`
    (position at the top of the screen), `viewport`, `view`. In a card's detail view it
    has the card's `item_id` and `metadata.in` = `detail`, `content_height`.
  - `ui`: any other tap, named by `metadata.action`: `filter` (the source rail; `from`,
    `to`), `refresh` (pull to refresh), `menu_open` / `menu_pick` (`choice`, including
    `cancel`; `dwell_ms` = time the menu was up), `undo`, `swipe_start` (`toward` save, dismiss since 2026-10-23, or
    share, whether or not it went far enough), `scroll_to_top` (status bar tap), `tab_to_top` (Feed tapped in the tab bar while on it, from `from_y`),
    `end_reached` (scrolled to "That is everything"), `share_failed`, `new_pill_shown` /
    `new_pill` (X's "new posts" pill: a reload brought `count` cards while he was scrolled
    down; `new_pill` = he tapped it, from `from_y`). A tap on an X post's author or a Hacker
    News counts row is an `open` (`via` `post_link`) with the profile or discussion `metadata.url`.
  - `session_start` adds `metadata.trigger` (`launch` = first sitting since the app
    started, `foreground`, `focus` = back from another tab),
    `gap_ms` since the last sitting, `since_app_start_ms`, `app_version`, `update_id`,
    `channel`, `runtime_version` (the native runtime an OTA must match), `os`, `color_scheme`, `tz`; `session_end` adds `reason` (`background`,
    `blur`). Impressions add `metadata.view` (`all`, `saved`, `source:<s>`), `height`
    and `ended_at`. `media` adds `zoom` and `view_close` (`dwell_ms` = time in the photo
    viewer). A link tapped in a card's summary is now an `open` (`via` `body_link`); one
    tapped in the inline article, `via` `article_link`. `ui` `article` is the inline
    article's load: `dwell_ms` = how long it took, `metadata.ok`, `words` or `error`.
  - `marts_feed.sessions` rolls these up per sitting: `started_at`, `ended_at`,
    `duration_ms`, `trigger`, `end_reason`, `device`, `app_version`, `update_id`,
    `cards_seen`, `impressions`, `card_dwell_ms`, `deepest_position`, `scrolls`,
    `scroll_distance`, `opens`, `expands`, `shares`, `saves`, `dismisses`, `taps`, `loads`,
    `events`, `likes`. A sitting joins consecutive raw sessions on the same device when
    the recorded gap or measured end-to-start gap is nonnegative and under two minutes.
    `sitting_id` and `session_id` identify its first raw session; duration sums active
    time, excluding gaps. Detail views and the in-app browser retain the mobile session;
    backgrounding still ends it. Clients preceding the session fix prepared on 2026-10-31 may record empty
    `session_id`: eligible engagement within the sitting interval is attributed by device; after a blur,
    attribution extends to the next session start without merging longer gaps
    or rewriting raw events. `pdw feed stats` counts these sittings, excluding
    emulators, across all sources even when its card counts are source-filtered.
- **Saved for later** (added 2026-10-21 from Zach's voice memo: "some kind of way to mark
  something as ... an important thing for me to read or consume, like add to my queue"):
  the bookmark on a card (the card's action row, an X post's metrics row, the detail
  view's header, the `...` menu) or a swipe right saves it, with Undo. The rail then leads
  with an orange **Saved** bubble (with a count) that shows the queue, newest saved first.
  The queue is the latest of `save` and `unsave` per card (`marts_feed.item_engagement`
  `saved`, `saved_at`). `GET /api/feed` returns it as `saved` beside `items`; a saved card
  stays in it after it expires or an agent removes it, and leaves only on unsave or a
  dismissal. Agents read it with `pdw feed list --view saved` and save for him only when he
  asks (`pdw feed save ID`, `feed_save`). A save counts as engaged and adds 3 to
  `engagement_score`, and is a `feed_engagement` timeline event. The phone keeps its own
  taps pending for 2 minutes (`saved-queue.ts`) so a reload that beats the event upload
  does not undo them on screen.
- **Likes, on top of measured engagement.** The like button was removed on 2026-10-20 ("we
  should just have it measure engagement") and brought back on 2026-10-23 (voice memo:
  "add the like button back so I can mark which things I like"). The heart on every card's
  action row (and the detail view's header) records `like` / `unlike`; the current state is
  `liked`, `liked_at` on `marts_feed.item_engagement`, `items_liked` per source, `likes`
  per sitting, and a like is a `feed_engagement` timeline event ("Liked: ..."). `engaged` =
  opened (any link, or the detail view), tapped More, swiped photos or started a video himself
  (only non-autoplay `media` events count with expands), shared, saved, liked, or 5 s on screen;
  `engagement_score` = 2 per open (up to 3) + 1 for More, a photo swipe or a user-started video play + 3 for a share + 3 while saved +
  5 while liked + time on the card (up to 6 for a minute) + reading time (up to 10 for ten
  minutes) - 5 if dismissed (`feed.py` `ENGAGEMENT_SCORE_SQL`).

  Autoplay (`metadata.autoplay = true`) is not engagement. `autoplays` counts automatic starts, and `watch_ms` records inline video viewing separately from reading. Inline video closes also count as reading only when their autoplay flag is false; historical closes without that flag count as reading when the item has a user-started media event. Unmuting an autoplay does not record a user-started play.

  The feed shows unseen cards first: a
  card leaves that part at its first impression (Zach, 2026-10-20: "after I've seen a post,
  don't show it to me again"; `store.go` `Feed`), and saved cards stay in Saved. The feed is
  never empty (Zach, 2026-10-21: "just have it always have more stuff"): when the unseen
  cards run out, the page continues with seen cards he passed over (not engaged, saved or
  dismissed), least seen and longest ago first, flagged `resurfaced` ("Seen before" on the
  card). The "all caught up" screen and the end-of-feed footer are gone.

- **Analytics**: `marts_feed.sessions` (per sitting, above), `marts_feed.item_engagement` (per card, current dismissed state, engaged,
  engagement_score, link_count, links_opened; `scroll_pasts` = impressions under 1 s) and
  `marts_feed.source_engagement` (per source rates, average score). `pdw feed stats` reads them:
  its per-source block is the cards first seen since `--since` (`first_seen_at` on
  `marts_feed.item_engagement`: seen, opened, engaged, average score, `-` when none were seen),
  with the all-time average beside it. All-time items, dismissals, dwell and read time stay in the
  JSON, because a stale all-time score must not read as how a source is doing now.
  `shares` pairs each share in the window with the first `self` `gmail_email` or `slack_message`
  timeline event within 5 minutes after it whose snippet contains the card title's first 30
  characters (case-insensitive), or `null`: a share's count said nothing about why he sent it.
  `phone_app` (the line under the header) is the phone's newest event that names its update,
  a `session_start` or an `offline_prefetch`, whatever the window, emulator and web excluded
  (most app opens land on Review or Timeline and never start a Feed sitting, but each runs
  the offline sync); `seen_at` is that event's time: its `update_id`, that update's publish
  time (EAS update ids are UUIDv7, so the first 48 bits are Unix ms), its age in days,
  `channel` and `runtime_version`.
  An OTA reaches only a build with the same runtime, so an update older than the last publish
  means no OTA reached the phone; `mobile-update.yml` warns when a publish moves the Android
  runtime, and `mobile/fingerprint.config.js` keeps build-only config plugins out of it.
  `--by taste` adds `by_taste`, one row per `metadata.taste` section (labels that differ only by
  case, surrounding spaces or a trailing colon merged; most common spelling shown): cards first
  seen in the window, opened, `open_share`, average score and live unseen cards. `--by tag` adds
  `by_tag`, the same shape per normalized tag (lowercased, runs of spaces and hyphens collapsed to
  `-`, no stemming, listing tags with at least 3 seen in the window or 3 live unseen). On push,
  each newly created card (not updates) returns `stock` with its `metadata.taste` section's live
  unseen count and 14-day open share plus each tag's live unseen count and 21-day open share in
  that source, and `pdw feed push` prints a `stock:` line flagging (`!`) any section or tag with
  5+ unseen and under 5% opened. All are computed in Go from existing relations, so no view change
  is needed. Since 2026-12-05 the push also reads each created card's article, or a changed url's
  (`pushread.go`), unless it is an X post or a video, by the phone's own rule: of the 40 cards cached for
  offline reading, one answered 422 "the page answered HTTP 403" and nothing had said so.
  It goes through the shared `ArticleReader` (so its 6-hour cache is warm for the phone), 4 at a
  time, and the push waits at most the reader's 12 s: the card's result carries `reader`, `ok
  (<words> words)`, the reader's error, or `timeout`, and `pdw feed push` prints a `reader:` line
  beside `stock:`. It never fails the push.
- **Review-to-Feed door** (added 2026-11-26): when the phone's Review tab (`mobile/src/app/(tabs)/mutations.tsx`)
  has no pending requests ("All caught up. Nothing is waiting on you."), `ReviewToFeedDoor`
  (`mobile/src/features/feed/review-door-card.tsx`, logic in `review-door.ts`) asynchronously reads
  `GET /api/feed` (which also returns `unseen_count`, the true total of live unseen cards) and,
  when `unseen_count > 0`, renders one compact card under that line with the top unseen card's
  title, picture (if any), source and "N new in Feed". A tap opens the Feed tab scrolled to that
  card. It logs `ui` events with `action: 'review_to_feed'` (`metadata.event`: `'shown'` once per
  paint with `item_id` and `unseen`, `'tapped'` on tap) and never logs a feed `impression`.
  The marts count only Zach's devices (his phones and the web page): events from a build under test (client `android-emulator`,
  device `sdk_gphone*`, or a `*simulator*` client) are kept in `base_feed.events` but left out
  (`TEST_CLIENT_SQL` in `feed.py`). On 2026-10-24 an agent checking video autoplay on the emulator
  scrolled the live feed, and its impressions marked 15 cards as seen, so they left his unseen feed.
- **C1/C2**: opens, shares, saves, likes and dismissals are `feed_engagement` timeline events at tier
  `self` (Zach did them). Impressions, closes, expands and sessions are telemetry and stay in
  `base_feed.events`; cards are entities reached through the marts view.
- **C7**: pipeline `feed` with no freshness expectation (it is quiet when nobody pushes or
  reads); `marts_ops.pipeline_health` still shows its last write.

The phone (the page's outbox is under [The page on the laptop](#the-page-on-the-laptop)) keeps unsent events in `Documents/pdw-feed-outbox.json`, sends them every 15 s, at
40 queued, and when the tab or app goes to the background, and backs off up to 5 minutes
when offline. A batch the server refuses as malformed (400) is dropped rather than retried.

## The page on the laptop

`/feed` in the web app (added 2026-11-06; request: "I want to basically replace all my web
browsing with it"). `app/internal/webapp/static/feed.js` draws one column in exactly the order
`GET /api/feed` served, with no cached paint, so a first paint cannot flash a card. A card shows its
title, text, picture, links and Hacker News counts; an X post shows its author, text, up to four
photos or its lone video. Pictures sit in a box whose shape is known before they load (`.fpic`,
1.91:1 unless the card gives a size), so a late image never moves a card. Every link opens a new
tab and records an `open` (`mode` `browser`; `via` `card`, `link`, `body_link`, `post_link` or
`article_link`; `url`; `link_index`). Time in that other tab counts nothing, and there is no `close`
for it. Not built here: search, the source rail, the Saved view, share, autoplay, the "N new" pill,
X threads, TikTok and Instagram players (those cards keep a poster that opens the link, as an HLS
video does: desktop Chrome's `<video>` cannot play it) and `less_like_this`.

- **Like, save, hide.** Each card has Like, Save, Hide and Read buttons, sending the phone's fields
  (`metadata.via` `button`, `key` or `undo`; a hide is `dismiss` with `reason` `not_interested`).
  Save and hide offer a 5 s undo (`z`), which records `ui` `undo` and then `undismiss` or a save
  toggle. Every load drops cards with a `dismiss` in the outbox from before or after the fetch
  (`applyPendingDismissals`), and a like or save stays pending until a server read agrees
  (`mergeSaved`), so a stale answer cannot undo a tap. As on the phone, the one gap is a card hidden
  during a reload whose `dismiss` also finishes sending during it: it can return until the next
  reload. A card keeps the `position` it was served at.
- **Keys:** `j`/`k` next and previous (`k` goes to the top of a part-read card first), `o` or Enter
  the reader, `v` the main link, `1`-`9` the card's numbered links, `p` play or stop, `l` like, `s` save,
  `x` hide, `z` undo, `r` reload, Esc close the reader or stop the video. They act on the current
  card, outlined: the topmost card an impression would count as on screen (at least half of it, or
  half the screen for a taller card; `currentIndex` in `feed_log.js`), else the most visible one.
  Until 2026-11-12 it was the first card whose bottom was below a line 24 px from the top, so a
  tall card scrolled away until only its buttons showed stayed outlined, and `l`, `s`, `x`, `o`,
  `v`, `p` and `1`-`9` acted on it, while the next card filled the screen. Impressions never used
  that rule. `j`/`k` set `scrollTop` with no
  animation. A held key does not repeat (`event.repeat` is ignored): a held `j` would mark a card seen
  on every repeat that reached a frame. Keys are also ignored with Ctrl, Meta or Alt, in an input and
  while the token gate is open; Enter on a focused link or button stays native, and so do PageDown,
  Space and the arrows. After a click inside a YouTube or Vimeo player the keys go to the player
  until he clicks the page again: a cross-origin frame cannot hand them back.
- **The reader** is an overlay. It logs `open` with `mode` `detail` and `ui` `article` as the phone
  does, and reads `GET /api/feed/article` into an `<iframe sandbox="allow-scripts" srcdoc>` with no
  same-origin, a nonce-only CSP (plus `base-uri` and `form-action` `'none'`) and no referrer, so script
  inside cannot reach the token in `localStorage`. The page accepts a message only from that frame's
  window, carrying that open's random nonce, in one of three shapes: `height` (bounded), `link`
  (http(s) only; a new tab and an `open` with `via` `article_link`) and `key` (Esc, because a click in
  the frame takes the keyboard). An X post, a video or a card with no url shows its own text with no
  fetch (`articleUrl`, the phone's rule); a failed read offers "Open the page". Impressions stop while
  it covers the list. `close` carries `mode` `detail`, active `dwell_ms`, `scroll_depth`, `wall_ms` and
  `nested_ms` 0. Input inside the frame never reaches the page, so scrolling the overlay is what touches
  the clock: reading one screen for over a minute counts only that minute. Hiding the tab writes a
  `close`; the reader stays open and the next `close` has `resumed: true`.
- **Video** (`cardPlayer`): a click or `p` swaps the poster for the player in the same box, one at a
  time. YouTube keeps the referrer it insists on; a file plays in a `srcdoc` frame with none, because
  `<video>` has no `referrerpolicy` and X's host refuses a foreign one. It stops under 25% on screen
  and when the tab hides, the reader opens, the card is hidden or the page is left. It logs `media`
  (`action` `play`, `inline`) and `close` (`mode` `video`, `inline`, `autoplay` false, `wall_ms`) and
  keeps the clock busy while playing. Only a file reports a pause; a paused YouTube or Vimeo video keeps
  the clock busy until it stops, as on the phone.
- **Back after 10 minutes** reloads (`load` `trigger` `stale`), and nothing is measured until that
  settles, so a stale list cannot be marked seen. Within 120 px of the top the new list replaces the
  old one; further down the list stays put and the `load` still names what was served. `r` records `ui`
  `refresh`, ends open stretches, holds measuring, loads with `trigger` `pull`, replaces the list and
  goes to the top. A failed reload keeps the cards and shows a short note.
- **It counts as Zach.** Its client is `crobat-web` and its device `crobat`, fixed because a browser
  cannot read its hostname: another machine's browser would be mislabelled and still count. **Any
  browser on the live `/feed`, including an agent's, marks his cards seen and removes them from the
  fresh part on his phone. Check it only against a local database with fake cards.** There is no
  test switch in the product.
- **Same rules as the phone, ported, not shared.** The web app is plain JavaScript that
  shares no modules with the phone's TypeScript, so
  `feed_log.js` holds line-for-line copies of `active-time.ts`, `viewability.ts`, `event-queue.ts`,
  the logger in `engagement.ts`, `applyPendingDismissals` and `saved-queue.ts`, and `feed_card.js` the
  markdown, link, card-context, video and article rules.
  Change a rule in both; `tests/feed.test.mjs` reuses the phone's test numbers.
- **A hidden tab measures nothing.** A tab opened in the background does not load or start a sitting
  until it is first visible, and a list that arrives while hidden waits, because any stretch that
  reaches 50% is an impression and one impression takes a card out of the fresh part. Hiding the tab
  ends the sitting (`reason` `background`); leaving `/feed` for another view ends it (`blur`). Both end
  every open stretch first, so each hide is a new impression and sub-300 ms ones are possible on a
  quick flick through the tab. `session_start` has `trigger` `launch`, `foreground` or `focus`,
  and `app_version`, `update_id`, `channel` and `runtime_version` all read `web`.
- **`scroll` here** is one scroll from first move to 150 ms at rest, without the phone's `drag_ms`,
  `release_velocity` and `momentum`, which need a finger.
- **Outbox:** `localStorage` (`pdw_feed_outbox`, at most 5,000 events, read on every use because two
  tabs share it), sent every 15 s, at 40 queued, and on every sitting's end with one `fetch` keepalive
  under the browser's 64 KB limit. What does not fit is sent on the next visit, so a card can take
  that long to leave the phone's fresh part.

## Agent commands

`pdw feed push` (alias `add`), `get ID [--version N]`, `update` (alias `edit`; ids,
or `--source S` for every live card; `--clear` empties fields), `remove` (alias `delete`;
soft), `restore ID [--version N]` or `--source S`, `history [ID] [--source S] [--full]`,
`rank`, `save` / `unsave`, `list` (`--view saved` is the queue), `stats`, `events`, `shelf`. Mutations take `--agent` (default `$PDW_AGENT_NAME`,
else `$PASEO_AGENT_ID`) and `--reason`. MCP: `feed_push`, `feed_get`, `feed_update`,
`feed_remove`, `feed_restore`, `feed_history`, `feed_rank`, `feed_list`, `feed_save`, `feed_stats`,
`feed_events`. No scheduled agent writes the feed yet; Zach asked to hold off.

### Why `get`, `history` and `events` are tools and not only SQL

Reads go through SQL by default, and all three relations these tools read
(`base_feed.items`, `base_feed.item_versions`, `base_feed.events`, plus
`marts_feed.item_engagement`) are open to `pdw sql`. Use SQL for anything the tools do not
filter: aggregates, joins across cards, other windows. The three read tools stay because
each returns something one SQL row does not, and each is the read half of a write tool:

- **`feed_get`** assembles one card from three relations: the live row, its engagement from
  `marts_feed.item_engagement` and its version count. When the row is gone (a hard
  `DELETE`), it answers with the delete tombstone's snapshot and `deleted: true`; with
  `version` it answers with that version's full snapshot. That output is the shape
  `feed_update` and `feed_restore` take, so reverting a card is `get --version N`, then
  `restore --version N`. In SQL that is a three-way join with a fallback into jsonb
  snapshots.
- **`feed_history`** lists versions with `changed_fields` and `diff` decoded and leaves out
  the full snapshots unless asked (each is a whole card). Its source filter reads the
  snapshot's `source`, so it also finds cards that no longer have a row. The version
  numbers that `feed_restore` and `feed_get` take come from it. It is the least used of the
  three (5 sessions in the 30 days to 2026-12-01). If it falls out of use, retire it with
  its CLI subcommand, the guide rows and the `CLI_FEED_READ_RE` entry in `agent_usage.py`.
- **`feed_events`** is how the feed agents read engagement (`pdw feed events` ran in 295
  sessions in the 30 days to 2026-12-01). An event carries only `item_id`, so a source
  filter in SQL needs a join to `base_feed.items`; the tool filters by source in one call,
  checks `types` against the event types the app writes (an unknown type is an error that
  lists the valid ones, not an empty result), reads `since` as a duration (`7d`) and caps
  `limit` at 1,000. Its rows are the same `Event` the phone posts to `/api/feed/events`.
  Unlike the marts, it includes events from test builds.

All three are `other_read` in `marts_ops.agent_usage`, so opening a session on one is not
counted as a search-first start.

An order list puts those cards above every card you did not list, best first; use --score to place cards at exact weights.

## Turning it off

- **Kindle shelf (`pdw feed shelf`)**: builds one daily reflowable AZW3 digest (`pdw-feed-shelf-YYYY-MM-DD.azw3`, titled `Feed: Thu Dec 10`) in `/mnt/us/documents` from the top unseen `picks` cards in Feed order whose readable article (`GET /api/feed/article`) is at least 600 words (up to 5 articles, with a contents page and each card's title, site, word count, `metadata.why`, and text), keeps the 7 newest shelf documents without touching other files, and logs a cardless `ui` event (`action: "kindle_shelf"`, `item_ids`, `document`) without marking cards seen. On the Kindle (`ops/kindle/pdw-feed-shelf.conf` / `pdw-feed-shelf.sh`), it runs at most once every 20 hours while awake and on Wi-Fi; turn it off by touching `/var/local/kindle-pdw/feed-shelf.paused` or running `initctl stop pdw-feed-shelf`.
- The Feed itself has no off switch: it is part of the app and of the phone. To take it out,
  follow [Removing it](#removing-it). On a server without it, or without a database, the phone's
  tab says so, and the rest of the phone app works as before.

## Removing it

Delete these files and directories:

- `app/internal/feed/` (store, HTTP API, tools, rich cards and X embeds, tests),
  `app/internal/server/feed_route_test.go`
- `app/cmd/pdw-cli/feed.go`, `app/cmd/pdw-cli/feed_test.go`
- `app/internal/guide/topics/feed.md`
- `app/internal/webapp/static/feed.js`, `feed_log.js`, `feed_card.js`, `tests/feed.test.mjs`
- `mobile/src/features/feed/` (including `scroll-gestures.ts`), `mobile/src/app/(tabs)/feed.tsx`, `mobile/src/app/feed/`
  (on the phone, `Documents/pdw-offline/` goes with the app's data)
- `src/personal_data_warehouse/feed.py`, `tests/test_feed.py`, this file

Then remove one registration in each of these places:

| file | line |
| --- | --- |
| `app/internal/server/server.go` | `extra = append(extra, feed.Register(...)...)` and the `feed` import |
| `app/cmd/pdw-cli/run.go` | `case "feed"`, the `"feed": feedUsage` help entry, and the `feed` block in `usage` |
| `app/internal/guide/guide.go` | the `feed` topic; `brief.md` the two Feed tab rows |
| `app/internal/webapp/` | `/feed` in `Routes` and `views` (`webapp.go`) and its route test; the `feed` route in `static/app.js`; the nav link in `static/index.html`; the `feed` block in `static/api.js`; the `feed` rules in `static/app.css`; the `/feed` mentions in `README.md` and `docs/agents/mutations-and-app.md` |
| `mobile/src/app/(tabs)/_layout.tsx` | `<Tabs.Screen name="feed" ... />` and its import |
| `mobile/src/app/(tabs)/mutations.tsx` | `ReviewToFeedDoor` and its `connectFeedLogger` / `review-door-card` imports |
| `mobile/src/app/_layout.tsx` | `<Stack.Screen name="feed/[id]" ... />`, `<TrackedBrowserHost />`, the offline-copy `useEffect` (`refreshOfflineCopy`) and their three feed imports |
| `mobile/package.json` | `src/features/*/*.test.mjs` in the test script (harmless if left) |
| `src/personal_data_warehouse/postgres.py` | `ensure_feed_tables(self)` in `ensure_timeline_tables` |
| `src/personal_data_warehouse/search_functions.py` | the `feed` entry in `SEARCH_SOURCE_DEFS` |
| module `personal_data_warehouse.timeline` | `_FEED_ENGAGEMENT` and its entries in `TIMELINE_ADAPTERS`, `TIMELINE_CONTEXT_GENERIC_ADAPTERS`, `TIMELINE_TABLE_COVERAGE`, `RAW_DDL_TABLES` |
| `src/personal_data_warehouse/pipeline_health.py` | the `feed` pipeline and the three `TABLE_PIPELINES` rows |
| `src/personal_data_warehouse/pdw_cli_commands.py` | `"feed"` |
| `src/personal_data_warehouse/warehouse_catalog.json` | `base_feed`, `marts_feed`, the six `feed_*` / `marts_feed_*` relations and the two `feed_item_version*` functions; then run `uv run python scripts/generate_go_warehouse_catalog.py` |
| `tests/test_timeline.py` | `_seed_feed` and the `feed_engagement` expectations |
| `app/internal/query/overview_guidance_test.go` | the cap note for the feed relations (lower the cap back) |
| `tests/test_schema_reorg_contract.py` | the feed lines in the per-layer object counts (base, marts, internal) |

Finally drop the data (as superuser): `DROP SCHEMA marts_feed CASCADE; DROP SCHEMA
base_feed CASCADE; DROP FUNCTION internal.feed_item_version(),
internal.feed_item_versions_immutable(); DELETE FROM timeline.events WHERE adapter =
'feed_engagement';`. Dropping the schema is the one way past the append-only guard, which
is deliberate.
