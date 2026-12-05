import test from 'node:test';
import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';

// Replace only native IO; run the real prefetch and the real event logger.
const natives = {
  'expo-constants': 'export default {expoConfig:{version:"test"}}',
  'expo-device': 'export const modelName="test", osName="test", osVersion="test";',
  'expo-updates': 'export const updateId="update-b", channel="preview", runtimeVersion="runtime-b";',
  'expo-image': 'export const Image={async prefetch(){return true}};',
  'react': 'export function useSyncExternalStore(){}',
  'react-native': 'export const AppState={currentState:"active",addEventListener(){}}; export const Appearance={getColorScheme(){return "light"}};',
  'expo-file-system': 'export const Paths={document:"test"}; export class Directory {exists=true; create(){}} export class File {exists=false; write(){} textSync(){return null}}',
  // A test sets globalThis.fetchArticleFixture to answer each article url.
  './api': `export async function postFeedEvents() {throw Error("offline fixture")}
    export class FeedApiError extends Error { constructor(status, message) { super(message); this.status = status; } }
    export async function fetchArticle(config, url) {
      if (!globalThis.fetchArticleFixture) throw Error("no fetch");
      return globalThis.fetchArticleFixture(url);
    }`,
};
const hooks = registerHooks({
  resolve(specifier, context, next) {
    if (specifier in natives) return { url: `native:${specifier}`, shortCircuit: true };
    if (context.parentURL?.includes('/features/feed/') && specifier.startsWith('./') && !specifier.endsWith('.ts')) {
      return next(specifier + '.ts', context);
    }
    return next(specifier, context);
  },
  load(url, context, next) {
    const source = natives[url.replace(/^native:/, '')];
    return url.startsWith('native:') ? { format: 'module', source, shortCircuit: true } : next(url, context);
  },
});
const offline = await import('./offline.ts');
const logger = await import('./engagement.ts');
const { FeedApiError } = await import('./api');
hooks.deregister();

function lastRun() {
  return logger.pendingFeedEvents().filter((e) => e.type === 'ui' && e.metadata?.action === 'offline_prefetch').at(-1);
}

function card(url) {
  return { item_id: `test:${url}`, source: 'test', key: url, title: url, url, tags: [], score: 0, created_at: '2026-12-05T00:00:00Z', engagement: { impressions: 0, opens: 0, engaged: false, engagement_score: 0 } };
}

const article = (url) => ({ url, html: '<p>words</p>', words: 400 });

// Runs a prefetch over cards whose article fetch answers with fixture(url),
// and returns the offline_prefetch event it logged.
async function prefetchWith(urls, fixture) {
  globalThis.fetchArticleFixture = fixture;
  try {
    await offline.prefetchOffline({}, urls.map(card), [], 'feed');
  } finally {
    delete globalThis.fetchArticleFixture;
  }
  const run = lastRun();
  assert.ok(run, 'no offline_prefetch event');
  return run.metadata;
}

// A failure count alone cannot say which cards failed: the event names
// each failed url and why it failed.
test('offline_prefetch names the article that failed and the server error', async () => {
  const urls = ['https://a.example/one', 'https://a.example/forbidden', 'https://a.example/three'];
  const metadata = await prefetchWith(urls, async (url) => {
    if (url === 'https://a.example/forbidden') throw new FeedApiError(422, 'the page answered HTTP 403');
    return article(url);
  });
  assert.equal(metadata.articles, 2);
  assert.equal(metadata.failed, 1);
  assert.deepEqual(metadata.failed_urls, [{ url: 'https://a.example/forbidden', reason: 'the page answered HTTP 403' }]);
});

test('offline_prefetch reports a non-422 answer as http_<status> and anything else as unknown', async () => {
  const urls = ['https://b.example/server-error', 'https://b.example/thrown'];
  const metadata = await prefetchWith(urls, async (url) => {
    if (url === 'https://b.example/server-error') throw new FeedApiError(502, 'PDW is unavailable. Please try again shortly.');
    throw new SyntaxError('Unexpected token < in JSON');
  });
  assert.equal(metadata.failed, 2);
  const reasons = Object.fromEntries(metadata.failed_urls.map((f) => [f.url, f.reason]));
  assert.deepEqual(reasons, { 'https://b.example/server-error': 'http_502', 'https://b.example/thrown': 'unknown' });
});

test('offline_prefetch lists at most 10 failed urls but counts every failure', async () => {
  const urls = Array.from({ length: 12 }, (_, i) => `https://c.example/${i}`);
  const metadata = await prefetchWith(urls, async () => {
    throw new FeedApiError(422, 'no readable article');
  });
  assert.equal(metadata.failed, 12);
  assert.equal(metadata.failed_urls.length, 10);
  for (const f of metadata.failed_urls) assert.ok(urls.includes(f.url));
});

test('offline_prefetch keeps failed_urls small enough for the server to accept the event', async () => {
  const urls = Array.from({ length: 10 }, (_, i) => `https://d.example/${i}?q=${'x'.repeat(4000)}`);
  const metadata = await prefetchWith(urls, async () => {
    throw new FeedApiError(422, 'y'.repeat(4000));
  });
  assert.equal(metadata.failed_urls.length, 10);
  for (const f of metadata.failed_urls) {
    assert.ok(f.url.length <= 500, `url is ${f.url.length} chars`);
    assert.ok(f.reason.length <= 200, `reason is ${f.reason.length} chars`);
  }
  // base_feed.events refuses metadata of 16384 bytes or more, and drops the batch.
  assert.ok(JSON.stringify(metadata).length < 16384);
});

test('offline_prefetch with no failures carries an empty failed_urls', async () => {
  const metadata = await prefetchWith(['https://e.example/fine'], async (url) => article(url));
  assert.equal(metadata.failed, 0);
  assert.deepEqual(metadata.failed_urls, []);
});

// An app open on Review or Timeline sends no session_start, but it does sync
// the offline copies; that event says which update and runtime the phone
// runs, so feed stats sees an OTA arrive without a Feed-tab sitting.
test('offline_prefetch names the update, runtime and channel the phone runs', async () => {
  await offline.prefetchOffline({}, [], [], 'foreground');
  const run = logger.pendingFeedEvents().filter((e) => e.type === 'ui' && e.metadata?.action === 'offline_prefetch').at(-1);
  assert.ok(run, 'no offline_prefetch event');
  assert.equal(run.metadata.trigger, 'foreground');
  assert.equal(run.metadata.update_id, 'update-b');
  assert.equal(run.metadata.runtime_version, 'runtime-b');
  assert.equal(run.metadata.channel, 'preview');
});
