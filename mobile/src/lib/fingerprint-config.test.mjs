import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { cpSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const require = createRequire(import.meta.url);
const mobile = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const { createFingerprintAsync } = require('@expo/fingerprint');
const { BUILD_ONLY_PLUGINS, withoutBuildOnlyPlugins } = require('../../fingerprint.config.js');

const SKIP_TOP_LEVEL = new Set(['node_modules', 'android', 'ios', '.expo', 'dist']);

// A copy of the app with node_modules linked in, so a test can edit app.json without
// touching the checkout other agents share.
function copyProject({ withFingerprintConfig }) {
  const dir = mkdtempSync(path.join(tmpdir(), 'pdw-fingerprint-'));
  cpSync(mobile, dir, {
    recursive: true,
    filter: (src) => {
      const rel = path.relative(mobile, src);
      const top = rel.split(path.sep)[0];
      if (SKIP_TOP_LEVEL.has(top)) return false;
      if (!withFingerprintConfig && rel === 'fingerprint.config.js') return false;
      return true;
    },
  });
  symlinkSync(path.join(mobile, 'node_modules'), path.join(dir, 'node_modules'), 'dir');
  return dir;
}

function dropPlugin(dir, plugin) {
  const file = path.join(dir, 'app.json');
  const appJson = JSON.parse(readFileSync(file, 'utf8'));
  const before = appJson.expo.plugins.length;
  appJson.expo.plugins = appJson.expo.plugins.filter((entry) => (Array.isArray(entry) ? entry[0] : entry) !== plugin);
  assert.equal(appJson.expo.plugins.length, before - 1, `${plugin} is listed in app.json`);
  writeFileSync(file, `${JSON.stringify(appJson, null, 2)}\n`);
}

async function androidHash(dir) {
  return (await createFingerprintAsync(dir, { platforms: ['android'], silent: true })).hash;
}

test('withoutBuildOnlyPlugins drops only the build-only entries and keeps the sorted serialization', () => {
  const contents = JSON.stringify({
    name: 'PDW',
    plugins: ['./plugins/with-bounded-gradle', './plugins/with-left-screen', ['expo-notifications', { color: '#208AEF' }]],
  });
  assert.equal(
    withoutBuildOnlyPlugins(contents),
    JSON.stringify({ name: 'PDW', plugins: ['./plugins/with-left-screen', ['expo-notifications', { color: '#208AEF' }]] }),
  );
  assert.equal(withoutBuildOnlyPlugins('{"name":"PDW"}'), '{"name":"PDW"}');
});

test('build-only plugins do not move the Android runtime fingerprint', { timeout: 180_000 }, async () => {
  for (const plugin of BUILD_ONLY_PLUGINS) {
    const listed = copyProject({ withFingerprintConfig: true });
    const unlisted = copyProject({ withFingerprintConfig: true });
    try {
      dropPlugin(unlisted, plugin);
      assert.equal(await androidHash(listed), await androidHash(unlisted), `${plugin} changes the Android fingerprint`);
    } finally {
      rmSync(listed, { recursive: true, force: true });
      rmSync(unlisted, { recursive: true, force: true });
    }
  }
});

test('without fingerprint.config.js the build-only plugin would move the fingerprint', { timeout: 180_000 }, async () => {
  const listed = copyProject({ withFingerprintConfig: false });
  const unlisted = copyProject({ withFingerprintConfig: false });
  try {
    dropPlugin(unlisted, BUILD_ONLY_PLUGINS[0]);
    assert.notEqual(await androidHash(listed), await androidHash(unlisted));
  } finally {
    rmSync(listed, { recursive: true, force: true });
    rmSync(unlisted, { recursive: true, force: true });
  }
});
