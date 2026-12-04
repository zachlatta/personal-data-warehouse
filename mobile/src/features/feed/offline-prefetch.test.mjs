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
  './api': 'export async function postFeedEvents() {throw Error("offline fixture")} export async function fetchArticle() {throw Error("no fetch")} export class FeedApiError extends Error {}',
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
hooks.deregister();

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
