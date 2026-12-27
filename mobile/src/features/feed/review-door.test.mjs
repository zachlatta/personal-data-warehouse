import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { runInNewContext } from 'node:vm';
import ts from 'typescript';
import test from 'node:test';
import assert from 'node:assert/strict';

import { FeedJumpController, consumeFeedJump, requestFeedJump, reviewDoorPreview } from './review-door.ts';
import * as refresh from './refresh.ts';
import { ApiError } from '../../lib/request.ts';

function item(id, overrides = {}) {
  return {
    item_id: id,
    source: 'picks',
    key: id,
    title: `Title ${id}`,
    tags: [],
    score: 1,
    created_at: '2026-11-26T00:00:00Z',
    engagement: { impressions: 0, opens: 0, engaged: false, engagement_score: 0 },
    ...overrides,
  };
}

test('reviewDoorPreview picks the top unseen item and prefers server unseen_count', () => {
  const page = {
    items: [item('picks:1', { image_url: 'https://example.com/a.jpg', source: 'hn' }), item('picks:2')],
    unseen_count: 17,
    generated_at: '2026-11-26T00:00:00Z',
  };
  assert.deepEqual(reviewDoorPreview(page), {
    itemId: 'picks:1',
    title: 'Title picks:1',
    source: 'hn',
    imageUrl: 'https://example.com/a.jpg',
    unseen: 17,
  });
});

test('reviewDoorPreview falls back to counting unseen items and hides when 0 unseen', () => {
  const page = {
    items: [item('picks:1'), item('picks:2'), item('picks:3', { resurfaced: true })],
    generated_at: '2026-11-26T00:00:00Z',
  };
  assert.equal(reviewDoorPreview(page)?.unseen, 2);
  assert.equal(reviewDoorPreview({ items: [item('picks:3', { resurfaced: true })], unseen_count: 0, generated_at: '' }), null);
  assert.equal(reviewDoorPreview({ items: [], unseen_count: 0, generated_at: '' }), null);
});

test('requestFeedJump / consumeFeedJump is one-shot', () => {
  requestFeedJump('picks:42');
  assert.equal(consumeFeedJump(), 'picks:42');
  assert.equal(consumeFeedJump(), null);
});

const require = createRequire(import.meta.url);

function doorHarness({ page = null, pages = null, failure = null, clock = null } = {}) {
  const state = [];
  const refs = [];
  const effectDeps = [];
  let stateCursor = 0;
  let refCursor = 0;
  let effectCursor = 0;
  const pendingEffects = [];
  const uiEvents = [];
  const otherEvents = [];
  let openedFeed = 0;
  let fetchCount = 0;
  const cacheWrites = [];
  const prefetches = [];

  const react = {
    useState(initial) {
      const i = stateCursor++;
      if (!(i in state)) state[i] = typeof initial === 'function' ? initial() : initial;
      return [state[i], (value) => { state[i] = typeof value === 'function' ? value(state[i]) : value; }];
    },
    useRef(initial) {
      const i = refCursor++;
      if (!(i in refs)) refs[i] = { current: initial };
      return refs[i];
    },
    useEffect(fn, deps) {
      const i = effectCursor++;
      const prev = effectDeps[i];
      const changed = !prev || !deps || deps.length !== prev.length || deps.some((d, idx) => !Object.is(d, prev[idx]));
      if (changed) {
        effectDeps[i] = deps;
        pendingEffects.push(fn);
      }
    },
  };
  const modules = {
    react,
    'react-native': { Pressable: 'pressable', View: 'view', StyleSheet: { create: (s) => s } },
    'expo-image': { Image: 'image' },
    '@/components/themed-text': { ThemedText: 'text' },
    '@/constants/theme': { Spacing: { one: 4, two: 8, three: 12 } },
    '@/hooks/use-theme': { useTheme: () => ({ surface: '#fff', surfaceBorder: '#ddd', textSecondary: '#777', text: '#111' }) },
    './api': {
      fetchFeed: async () => {
        const idx = fetchCount++;
        if (failure) throw failure;
        if (pages) return pages[Math.min(idx, pages.length - 1)];
        return page;
      },
    },
    './engagement': {
      recordUi: (action, fields) => uiEvents.push({ action, ...fields }),
      recordFeedEvent: (type, fields) => otherEvents.push({ type, ...fields }),
      pendingFeedEvents: () => [],
    },
    './refresh': refresh,
    './review-door': { reviewDoorPreview, requestFeedJump, consumeFeedJump },
    './feed-cache': { writeFeedCache: (p) => cacheWrites.push(p.items.map((i) => i.item_id)), readFeedCache: () => null },
    './offline': {
      prefetchOffline: async (_config, items, saved, trigger) => {
        prefetches.push({ ids: items.map((i) => i.item_id), saved: saved.map((i) => i.item_id), trigger });
      },
      isPrefetchRunning: () => false,
    },
  };
  // The real offline-sync path, over the stubbed disk cache and prefetch.
  const syncSource = ts.transpileModule(readFileSync(new URL('./offline-sync.ts', import.meta.url), 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS },
  }).outputText;
  modules['./offline-sync'] = {};
  runInNewContext(syncSource, {
    exports: modules['./offline-sync'],
    require: (id) => modules[id] ?? require(id),
    Date: clock ? Object.assign(class extends Date {}, { now: () => clock.now }) : Date,
  });
  const source = ts.transpileModule(readFileSync(new URL('./review-door-card.tsx', import.meta.url), 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, jsx: ts.JsxEmit.ReactJSX },
  }).outputText;
  const exports = {};
  runInNewContext(source, { exports, require: (id) => modules[id] ?? require(id) });

  const config = { baseUrl: 'https://x.test', token: 't', clientName: 'c' };
  const onOpenFeed = () => { openedFeed++; };
  const render = (paintKey = 0, refreshKey = 0) => {
    stateCursor = 0;
    refCursor = 0;
    effectCursor = 0;
    return exports.ReviewToFeedDoor({ config, paintKey, refreshKey, onOpenFeed });
  };
  const flushEffects = async () => {
    for (const fn of pendingEffects.splice(0)) fn();
    await new Promise((resolve) => setImmediate(resolve));
  };
  return { render, flushEffects, uiEvents, otherEvents, cacheWrites, prefetches, openedFeed: () => openedFeed, fetchCount: () => fetchCount };
}

function collectText(node) {
  if (node == null || typeof node === 'boolean') return [];
  if (typeof node === 'string' || typeof node === 'number') return [String(node)];
  if (Array.isArray(node)) return node.flatMap(collectText);
  return collectText(node.props?.children);
}

test('ReviewToFeedDoor shows the top unseen card, count, and one shown event for 3 unseen items; tap logs tapped and jumps', async () => {
  const page = {
    items: [
      item('picks:top', { title: 'Top unseen pick', source: 'picks', image_url: 'https://example.com/pic.jpg' }),
      item('picks:2'),
      item('picks:3'),
    ],
    unseen_count: 3,
    generated_at: '2026-11-26T00:00:00Z',
  };
  const h = doorHarness({ page });
  assert.equal(h.render(), null);
  await h.flushEffects();
  const tree = h.render();
  assert.ok(tree, 'card must render for 3 unseen items');
  await h.flushEffects();
  // Re-rendering does not duplicate the shown event.
  h.render();
  await h.flushEffects();

  const text = collectText(tree).join(' | ');
  assert.match(text, /3 new in Feed/);
  assert.match(text, /Top unseen pick/);
  assert.match(text, /picks/);

  assert.equal(h.otherEvents.length, 0, 'must not record a feed impression');
  assert.equal(h.uiEvents.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(h.uiEvents[0])), {
    action: 'review_to_feed',
    metadata: { event: 'shown', item_id: 'picks:top', unseen: 3 },
  });

  // Tapping records tapped, queues the jump target, and navigates to Feed.
  tree.props.onPress();
  assert.equal(h.openedFeed(), 1);
  assert.equal(consumeFeedJump(), 'picks:top');
  assert.equal(h.uiEvents.length, 2);
  assert.deepEqual(JSON.parse(JSON.stringify(h.uiEvents[1])), {
    action: 'review_to_feed',
    metadata: { event: 'tapped', item_id: 'picks:top' },
  });
});

test('ReviewToFeedDoor renders nothing and logs nothing when 0 unseen, the request fails or the server has no Feed', async () => {
  for (const opts of [
    { page: { items: [], unseen_count: 0, generated_at: '' } },
    { failure: new Error('offline') },
    { failure: new ApiError(404, 'Request failed (HTTP 404).') },
  ]) {
    const h = doorHarness(opts);
    assert.equal(h.render(), null);
    await h.flushEffects();
    assert.equal(h.render(), null);
    await h.flushEffects();
    assert.equal(h.uiEvents.length, 0);
  }
});

test('ReviewToFeedDoor periodic refresh updates count without logging shown; focus/resume logs exactly one', async () => {
  const page1 = {
    items: [item('picks:first', { title: 'First pick', source: 'picks' })],
    unseen_count: 4,
    generated_at: '2026-11-26T00:00:00Z',
  };
  const page2 = {
    items: [item('picks:periodic', { title: 'Periodic pick', source: 'hn' })],
    unseen_count: 5,
    generated_at: '2026-11-26T00:01:00Z',
  };
  const page3 = {
    items: [item('picks:second', { title: 'Second pick', source: 'hn' })],
    unseen_count: 2,
    generated_at: '2026-11-26T00:05:00Z',
  };
  const h = doorHarness({ pages: [page1, page2, page3] });
  // Initial mount: paintKey=0, refreshKey=0 -> 1 fetch, 1 shown.
  h.render(0, 0);
  await h.flushEffects();
  let tree = h.render(0, 0);
  await h.flushEffects();
  assert.match(collectText(tree).join(' | '), /4 new in Feed/);
  assert.equal(h.fetchCount(), 1);
  assert.equal(h.uiEvents.length, 1);

  // Plain rerender at the same keys does not refetch or log again.
  h.render(0, 0);
  await h.flushEffects();
  assert.equal(h.fetchCount(), 1);
  assert.equal(h.uiEvents.length, 1);

  // Periodic refresh bumps refreshKey only: refetches and updates count/card,
  // but must NOT log another shown event.
  h.render(0, 1);
  await h.flushEffects();
  tree = h.render(0, 1);
  await h.flushEffects();
  assert.match(collectText(tree).join(' | '), /5 new in Feed/);
  assert.match(collectText(tree).join(' | '), /Periodic pick/);
  assert.equal(h.fetchCount(), 2);
  assert.equal(h.uiEvents.length, 1);

  // Focus / foreground resume / pull bumps paintKey: refetches and logs one new shown.
  h.render(1, 1);
  await h.flushEffects();
  tree = h.render(1, 1);
  await h.flushEffects();
  assert.match(collectText(tree).join(' | '), /2 new in Feed/);
  assert.match(collectText(tree).join(' | '), /Second pick/);
  assert.equal(h.fetchCount(), 3);
  assert.equal(h.uiEvents.length, 2);
  assert.deepEqual(JSON.parse(JSON.stringify(h.uiEvents[1])), {
    action: 'review_to_feed',
    metadata: { event: 'shown', item_id: 'picks:second', unseen: 2 },
  });

  // Rerender at paintKey=1 does not duplicate.
  h.render(1, 1);
  await h.flushEffects();
  assert.equal(h.uiEvents.length, 2);
});

test('ReviewToFeedDoor keeps the offline copy current: its page writes the feed cache and starts one prefetch, throttled for 30 minutes unless the cards change', async () => {
  const clock = { now: 5_000_000 };
  const first = { items: [item('picks:a'), item('picks:b')], saved: [item('picks:s')], unseen_count: 2, generated_at: '' };
  const changed = { items: [item('picks:c'), item('picks:a')], saved: [item('picks:s')], unseen_count: 2, generated_at: '' };
  const h = doorHarness({ pages: [first, first, changed], clock });
  h.render(0, 0);
  await h.flushEffects();
  h.render(0, 0);
  await h.flushEffects();
  assert.deepEqual(h.cacheWrites, [['picks:a', 'picks:b']]);
  assert.deepEqual(JSON.parse(JSON.stringify(h.prefetches)), [{ ids: ['picks:a', 'picks:b'], saved: ['picks:s'], trigger: 'review_door' }]);

  // The 60 s tick ten minutes later, same cards: no new download.
  clock.now += 10 * 60_000;
  h.render(0, 1);
  await h.flushEffects();
  h.render(0, 1);
  await h.flushEffects();
  assert.equal(h.fetchCount(), 2);
  assert.equal(h.prefetches.length, 1);
  assert.equal(h.cacheWrites.length, 1);

  // A later paint with changed cards downloads again at once.
  clock.now += 60_000;
  h.render(1, 1);
  await h.flushEffects();
  h.render(1, 1);
  await h.flushEffects();
  assert.equal(h.fetchCount(), 3);
  assert.equal(h.prefetches.length, 2);
  assert.deepEqual(h.cacheWrites[1], ['picks:c', 'picks:a']);
});

test('ReviewToFeedDoor offline refresh logs no feed impression and no load', async () => {
  const page = { items: [item('picks:a')], saved: [], unseen_count: 1, generated_at: '' };
  const h = doorHarness({ page });
  h.render();
  await h.flushEffects();
  h.render();
  await h.flushEffects();
  assert.equal(h.prefetches.length, 1);
  assert.deepEqual(h.otherEvents, [], 'no recordFeedEvent: no impression, no load');
  assert.deepEqual(h.uiEvents.map((e) => e.action), ['review_to_feed']);
  assert.ok(!h.uiEvents.some((e) => e.action === 'load' || e.action === 'impression'));
});

test('FeedJumpController scrolls immediately on an already-mounted list, waits for stale loads, retries on scrollToIndexFailed, and clears on empty settle or blur', () => {
  const calls = [];
  const timers = [];
  const scroller = {
    scrollToOffset: (opts) => calls.push(['offset', opts.offset]),
    scrollToIndex: (opts) => calls.push(['index', opts.index]),
  };
  const schedule = (fn) => { timers.push(fn); return timers.length; };
  const ctrl = new FeedJumpController(schedule);

  // 1. Already-mounted list, target at index 2: jumps immediately and clears pending.
  ctrl.arm('picks:2');
  assert.equal(ctrl.hasPending(), true);
  ctrl.tryJump(['picks:0', 'picks:1', 'picks:2'], { filtered: false, loading: false, settled: true }, scroller);
  assert.deepEqual(calls, [['index', 2]]);
  assert.equal(ctrl.hasPending(), false);
  // Later render does not surprise-scroll.
  ctrl.tryJump(['picks:0', 'picks:1', 'picks:2'], { filtered: false, loading: false, settled: true }, scroller);
  assert.deepEqual(calls, [['index', 2]]);

  // 2. scrollToIndexFailed scrolls to estimated offset and retries scrollToIndex once.
  ctrl.onScrollToIndexFailed({ index: 2, averageItemLength: 320 }, scroller);
  assert.deepEqual(calls, [['index', 2], ['offset', 640]]);
  assert.equal(timers.length, 1);
  timers.shift()();
  assert.deepEqual(calls, [['index', 2], ['offset', 640], ['index', 2]]);
  // A second failure clears state and does not loop.
  ctrl.onScrollToIndexFailed({ index: 2, averageItemLength: 320 }, scroller);
  assert.equal(timers.length, 0);

  // 3. Stale reload in flight: waits until loading finishes, then lands on the new item.
  calls.length = 0;
  ctrl.arm('picks:new');
  ctrl.tryJump(['picks:old'], { filtered: false, loading: true, settled: true }, scroller);
  assert.deepEqual(calls, []);
  assert.equal(ctrl.hasPending(), true);
  ctrl.tryJump(['picks:new', 'picks:old'], { filtered: false, loading: false, settled: true }, scroller);
  assert.deepEqual(calls, [['offset', 0]]);
  assert.equal(ctrl.hasPending(), false);

  // 4. Settled with an empty list (or failed load): scrolls to top and clears armed target
  // so it cannot stay armed and fire as a surprise scroll later.
  calls.length = 0;
  ctrl.arm('picks:missing');
  ctrl.tryJump([], { filtered: false, loading: false, settled: true }, scroller);
  assert.deepEqual(calls, [['offset', 0]]);
  assert.equal(ctrl.hasPending(), false);

  // 5. Leaving the Feed tab before a load finishes clears the armed target.
  calls.length = 0;
  ctrl.arm('picks:abandoned');
  ctrl.tryJump([], { filtered: false, loading: true, settled: false }, scroller);
  assert.equal(ctrl.hasPending(), true);
  ctrl.clear();
  assert.equal(ctrl.hasPending(), false);
  ctrl.tryJump(['picks:abandoned'], { filtered: false, loading: false, settled: true }, scroller);
  assert.deepEqual(calls, []);
});
