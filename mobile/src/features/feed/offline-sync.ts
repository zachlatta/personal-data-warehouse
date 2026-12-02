// Keeps the phone's offline copy of the feed current whichever tab he is on.
// Every fresh page the app gets online, the Feed tab's own load, the Review
// tab's Feed door, or the app coming to the front, goes through
// syncOfflineCopy: it writes the page to disk (feed-cache.ts) and downloads the
// saved cards and the next 40 for reading offline (offline.ts). Outside the
// Feed tab it runs at most once every 30 minutes unless the served cards
// changed. It records no impression and no `load`, so it never counts as a
// feed session, and it never touches a mounted Feed tab's list: that screen
// keeps what it shows until its own next load.
import type { AppConfig } from '@/lib/config';

import { fetchFeed, type FeedItem, type FeedPage } from './api';
import { pendingFeedEvents } from './engagement';
import { readFeedCache, writeFeedCache } from './feed-cache';
import { isPrefetchRunning, prefetchOffline, type OfflineTrigger } from './offline';
import { applyPendingDismissals } from './refresh';

export const OFFLINE_SYNC_INTERVAL_MS = 30 * 60_000;

// The last sync that started a download, for the throttle.
let lastAt = 0;
let lastKey: string | null = null;
// The last time any sync wrote the page to disk.
let lastWriteAt = 0;

// The served cards in order, then the saved ones: a card added, removed or
// moved is a changed page.
function servedKey(page: FeedPage): string {
  return `${page.items.map((i) => i.item_id).join(',')}|${(page.saved ?? []).map((i) => i.item_id).join(',')}`;
}

/**
 * Write page to disk and start the offline download. The Feed tab's own
 * load always runs; the other triggers skip a page with the same cards as
 * the last download within OFFLINE_SYNC_INTERVAL_MS. Returns whether a
 * download started.
 */
export function syncOfflineCopy(config: AppConfig, served: FeedPage, trigger: OfflineTrigger, now = Date.now()): boolean {
  // A card he hid that has not reached the server yet stays hidden offline.
  const page = { ...served, items: applyPendingDismissals(served.items, pendingFeedEvents()) };
  const key = servedKey(page);
  if (trigger !== 'feed' && key === lastKey && now - lastAt < OFFLINE_SYNC_INTERVAL_MS) return false;
  writeFeedCache(page, now);
  lastWriteAt = now;
  // A download already running would drop this one: leave the throttle
  // alone so the next page downloads.
  if (isPrefetchRunning()) return false;
  lastAt = now;
  lastKey = key;
  void prefetchOffline(config, page.items, page.saved ?? [], trigger);
  return true;
}

/** When the page on disk was last written by any trigger (0 = never). */
export function lastOfflineCopyAt(): number {
  return lastWriteAt;
}

// How many Feed screens (the tab, the launcher's left page) are focused.
let feedScreensInFront = 0;

/**
 * On a Feed screen's offline load: show the page on disk when nothing is on
 * screen, or when another tab wrote a newer page since screenAt (the
 * screen's last load or adoption). It runs only on the screen's own load, so
 * the list never moves while he reads it.
 */
export function shouldAdoptDiskPage(hasCards: boolean, screenAt: number): boolean {
  return !hasCards || lastWriteAt > screenAt;
}

/**
 * Keep the disk page in step with a Feed screen's list (hides included) so a
 * hidden card does not come back on the next cold start. When another tab
 * wrote a newer page since screenAt, the older list is not written over it:
 * the cards hidden on screen are taken out of the newer page instead, which
 * keeps its own time.
 */
export function persistScreenList(
  screenAt: number,
  list: { items: FeedItem[]; saved: FeedItem[] },
  hiddenIds: string[],
  // When the screen's cards were fetched, kept as the page's age on disk.
  pageAt = Date.now(),
  now = Date.now(),
): void {
  if (screenAt >= lastWriteAt) {
    writeFeedCache({ items: list.items, saved: list.saved, generated_at: new Date(pageAt).toISOString() }, pageAt);
    return;
  }
  const hidden = new Set(hiddenIds);
  const disk = readFeedCache(now, Number.POSITIVE_INFINITY);
  if (!disk || !disk.page.items.some((i) => hidden.has(i.item_id))) return;
  writeFeedCache({ ...disk.page, items: disk.page.items.filter((i) => !hidden.has(i.item_id)) }, disk.at);
}

/** A Feed screen says when it gains or loses focus: it syncs on its own loads. */
export function setFeedScreenInFront(value: boolean): void {
  feedScreensInFront = Math.max(0, feedScreensInFront + (value ? 1 : -1));
}

let inFlight: Promise<FeedPage> | null = null;

/** One GET /api/feed shared by every caller that asks while it is running. */
export function fetchFeedShared(config: AppConfig): Promise<FeedPage> {
  if (!inFlight) {
    inFlight = fetchFeed(config).finally(() => {
      inFlight = null;
    });
  }
  return inFlight;
}

/**
 * Fetch the feed and sync the offline copy, for the app coming to the front
 * on a tab other than the Feed. A failure (offline, server down) leaves the
 * copy on disk as it was.
 */
export async function refreshOfflineCopy(config: AppConfig, trigger: OfflineTrigger): Promise<void> {
  if (feedScreensInFront > 0) return;
  try {
    syncOfflineCopy(config, await fetchFeedShared(config), trigger);
  } catch {
    // The copy on disk stays; the next foreground or Review paint tries again.
  }
}
