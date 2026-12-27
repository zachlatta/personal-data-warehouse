import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { runInNewContext } from 'node:vm';
import ts from 'typescript';
import test from 'node:test';
import assert from 'node:assert/strict';

import * as refresh from './refresh.ts';
import { ApiError } from '../../lib/request.ts';

const require = createRequire(import.meta.url);
const MIN = 60_000;

function item(id) {
  return { item_id: id, source: 'picks', key: id, title: id, tags: [], score: 1, created_at: '', engagement: { impressions: 0, opens: 0, engaged: false, engagement_score: 0 } };
}

function page(ids, saved = []) {
  return { items: ids.map(item), saved: saved.map(item), generated_at: '2026-01-01T00:00:00Z' };
}

// Loads offline-sync.ts with the disk cache, the prefetch and the network
// stubbed, the way the app would call them.
function harness({ pages = [], failure = null } = {}) {
  let clock = 1_000_000;
  let fetches = 0;
  let busy = false;
  const writes = [];
  const prefetches = [];
  const pending = [];
  let disk = null;
  const modules = {
    './api': {
      fetchFeed: async () => {
        const i = fetches++;
        await new Promise((resolve) => setImmediate(resolve));
        if (failure) throw failure;
        return pages[Math.min(i, pages.length - 1)];
      },
    },
    './feed-cache': {
      writeFeedCache: (p, now) => {
        writes.push({ ids: p.items.map((i) => i.item_id), saved: (p.saved ?? []).map((i) => i.item_id), now });
        disk = { page: p, at: now };
      },
      readFeedCache: () => disk,
    },
    './engagement': { pendingFeedEvents: () => pending },
    './refresh': refresh,
    './offline': {
      prefetchOffline: async (config, items, saved, trigger) => {
        prefetches.push({ ids: items.map((i) => i.item_id), saved: saved.map((i) => i.item_id), trigger });
      },
      isPrefetchRunning: () => busy,
      setOffline: () => {},
    },
  };
  const source = ts.transpileModule(readFileSync(new URL('./offline-sync.ts', import.meta.url), 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS },
  }).outputText;
  const exports = {};
  runInNewContext(source, { exports, require: (id) => modules[id] ?? require(id), Date: Object.assign(class extends Date {}, { now: () => clock }) });
  return {
    mod: exports,
    writes,
    prefetches,
    fetches: () => fetches,
    advance: (ms) => { clock += ms; },
    now: () => clock,
    pending,
    disk: () => disk,
    setBusy: (v) => { busy = v; },
  };
}

const config = { baseUrl: 'https://x.test', token: 't', clientName: 'c' };

test('a door page writes the cache and starts one prefetch tagged review_door', () => {
  const h = harness();
  assert.equal(h.mod.syncOfflineCopy(config, page(['a', 'b'], ['s']), 'review_door'), true);
  assert.deepEqual(h.writes.map((w) => w.ids), [['a', 'b']]);
  assert.deepEqual(JSON.parse(JSON.stringify(h.prefetches)), [{ ids: ['a', 'b'], saved: ['s'], trigger: 'review_door' }]);
});

test('the same cards within 30 minutes start nothing; after 30 minutes or with changed ids they start one', () => {
  const h = harness();
  h.mod.syncOfflineCopy(config, page(['a', 'b']), 'review_door');
  h.advance(29 * MIN);
  assert.equal(h.mod.syncOfflineCopy(config, page(['a', 'b']), 'foreground'), false);
  assert.equal(h.prefetches.length, 1);
  assert.equal(h.writes.length, 1);

  // A card added, removed or reordered is a changed page.
  assert.equal(h.mod.syncOfflineCopy(config, page(['c', 'a']), 'foreground'), true);
  assert.equal(h.prefetches.length, 2);
  assert.equal(h.prefetches[1].trigger, 'foreground');

  // A saved card change counts too.
  assert.equal(h.mod.syncOfflineCopy(config, page(['c', 'a'], ['s']), 'review_door'), true);
  assert.equal(h.prefetches.length, 3);

  h.advance(30 * MIN);
  assert.equal(h.mod.syncOfflineCopy(config, page(['c', 'a'], ['s']), 'review_door'), true);
  assert.equal(h.prefetches.length, 4);
  assert.equal(h.writes.length, 4);
});

test('the Feed tab always syncs and counts for the throttle', () => {
  const h = harness();
  assert.equal(h.mod.syncOfflineCopy(config, page(['a']), 'feed'), true);
  assert.equal(h.mod.syncOfflineCopy(config, page(['a']), 'feed'), true);
  assert.equal(h.prefetches.length, 2);
  h.advance(5 * MIN);
  assert.equal(h.mod.syncOfflineCopy(config, page(['a']), 'review_door'), false);
  assert.equal(h.prefetches.length, 2);
  assert.equal(h.mod.lastOfflineCopyAt(), 1_000_000);
});

test('a run already downloading still gets the page written, and is not counted, so the next page downloads', () => {
  const h = harness();
  h.setBusy(true);
  assert.equal(h.mod.syncOfflineCopy(config, page(['a']), 'feed'), false);
  assert.equal(h.prefetches.length, 0);
  assert.equal(h.writes.length, 1);
  assert.equal(h.mod.lastOfflineCopyAt(), 1_000_000);
  h.setBusy(false);
  assert.equal(h.mod.syncOfflineCopy(config, page(['a']), 'review_door'), true);
  assert.equal(h.prefetches.length, 1);
  assert.equal(h.writes.length, 2);
});

test('fetchFeedShared gives concurrent callers one request', async () => {
  const h = harness({ pages: [page(['a'])] });
  const [one, two] = await Promise.all([h.mod.fetchFeedShared(config), h.mod.fetchFeedShared(config)]);
  assert.equal(h.fetches(), 1);
  assert.equal(one, two);
  await h.mod.fetchFeedShared(config);
  assert.equal(h.fetches(), 2);
});

test('refreshOfflineCopy fetches and syncs with the foreground trigger, and swallows an offline failure or a server with no Feed', async () => {
  const h = harness({ pages: [page(['a', 'b'])] });
  await h.mod.refreshOfflineCopy(config, 'foreground');
  assert.equal(h.fetches(), 1);
  assert.deepEqual(h.prefetches.map((p) => p.trigger), ['foreground']);

  for (const failure of [new TypeError('Network request failed'), new ApiError(404, 'Request failed (HTTP 404).')]) {
    const failed = harness({ failure });
    await failed.mod.refreshOfflineCopy(config, 'foreground');
    assert.equal(failed.prefetches.length, 0);
    assert.equal(failed.writes.length, 0);
  }
});

test('refreshOfflineCopy skips the request while the Feed tab is in front (its own load syncs)', async () => {
  const h = harness({ pages: [page(['a'])] });
  h.mod.setFeedScreenInFront(true);
  await h.mod.refreshOfflineCopy(config, 'foreground');
  assert.equal(h.fetches(), 0);
  h.mod.setFeedScreenInFront(false);
  await h.mod.refreshOfflineCopy(config, 'foreground');
  assert.equal(h.fetches(), 1);
});

test('syncOfflineCopy leaves out hides still waiting to upload, before writing and downloading', () => {
  const h = harness();
  h.pending.push({ type: 'dismiss', item_id: 'b' }, { type: 'dismiss', item_id: 'c' }, { type: 'undismiss', item_id: 'c' });
  assert.equal(h.mod.syncOfflineCopy(config, page(['a', 'b', 'c']), 'review_door'), true);
  assert.deepEqual(h.writes[0].ids, ['a', 'c']);
  assert.deepEqual(h.prefetches[0].ids, ['a', 'c']);
});

test('a mounted Feed adopts the disk page on an offline load only when another tab wrote a newer one', () => {
  const h = harness();
  // Nothing on screen: any disk page beats an empty feed.
  assert.equal(h.mod.shouldAdoptDiskPage(false, 0), true);
  // Cards on screen and no newer page on disk: keep them.
  assert.equal(h.mod.shouldAdoptDiskPage(true, 0), false);
  assert.equal(h.mod.shouldAdoptDiskPage(true, h.now()), false);
  // The Feed loaded earlier; Review wrote a newer page later.
  const feedLoadedAt = h.now();
  h.mod.syncOfflineCopy(config, page(['a']), 'feed');
  h.advance(60 * MIN);
  h.mod.syncOfflineCopy(config, page(['new', 'a']), 'review_door');
  assert.equal(h.mod.shouldAdoptDiskPage(true, feedLoadedAt), true);
  // Once adopted, the screen is as new as the disk: no second adoption.
  assert.equal(h.mod.shouldAdoptDiskPage(true, h.mod.lastOfflineCopyAt()), false);
});

test('a current Feed list is written as is; a hide on an older mounted list is taken out of the newer disk page', () => {
  const h = harness();
  const screenAt = h.now();
  h.mod.syncOfflineCopy(config, page(['a', 'b'], ['s']), 'feed');
  // The screen is current: its list (one hidden) goes to disk.
  h.mod.persistScreenList(screenAt, { items: page(['a']).items, saved: page([], ['s']).saved }, ['b']);
  assert.deepEqual(h.disk().page.items.map((i) => i.item_id), ['a']);

  // Review writes a newer page with the cards the old screen still shows.
  h.advance(5 * MIN);
  h.mod.syncOfflineCopy(config, page(['new', 'a', 'x'], ['s']), 'review_door');
  const newerAt = h.disk().at;
  // He hides x on the older list: the newer page stays, minus x, with its own time.
  h.mod.persistScreenList(screenAt, { items: page(['a']).items, saved: page([], ['s']).saved }, ['b', 'x']);
  assert.deepEqual(h.disk().page.items.map((i) => i.item_id), ['new', 'a']);
  assert.deepEqual(h.disk().page.saved.map((i) => i.item_id), ['s']);
  assert.equal(h.disk().at, newerAt);
  assert.equal(h.mod.lastOfflineCopyAt(), newerAt);

  // Nothing hidden that the newer page holds: the disk is left alone.
  const writes = h.writes.length;
  h.mod.persistScreenList(screenAt, { items: page(['a']).items, saved: [] }, ['b']);
  assert.equal(h.writes.length, writes);
});
