import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import { newestTwoRuntimes, runtimeChangeWarning } from '../../scripts/ota-runtime-change.mjs';

const script = fileURLToPath(new URL('../../scripts/ota-runtime-change.mjs', import.meta.url));

// The Android runtimes of the mobile-update runs of 2026-11-26 and 2026-11-29:
// the second publish moved the runtime and no phone on the first got it.
const BEFORE = '334fac3b1bc811654debffce6ec0ea6d42239c6d';
const AFTER = '6c329206480c9b1292118420c48c31c32ca116f4';
const list = (...runtimes) => ({
  name: 'preview',
  id: 'branch',
  currentPage: runtimes.map((runtimeVersion, i) => ({ runtimeVersion, group: `g${i}`, platforms: 'android', message: 'm' })),
});
const WARNING = `Android runtime changed from ${BEFORE} to ${AFTER}: phones on ${BEFORE} get no OTA until they install a new build.`;

function run(input) {
  const dir = mkdtempSync(path.join(tmpdir(), 'pdw-ota-'));
  const summary = path.join(dir, 'summary.md');
  try {
    const stdout = execFileSync(process.execPath, [script], {
      input: JSON.stringify(input),
      env: { ...process.env, GITHUB_STEP_SUMMARY: summary },
      encoding: 'utf8',
    });
    let written = '';
    try {
      written = readFileSync(summary, 'utf8');
    } catch {}
    return { stdout, summary: written };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('newestTwoRuntimes reads the newest update group and the one before it', () => {
  assert.deepEqual(newestTwoRuntimes(list(AFTER, BEFORE, BEFORE)), { current: AFTER, previous: BEFORE });
  assert.deepEqual(newestTwoRuntimes(list(AFTER)), { current: AFTER, previous: null });
  assert.deepEqual(newestTwoRuntimes({}), { current: null, previous: null });
});

test('runtimeChangeWarning names both runtimes, and is null when nothing moved', () => {
  assert.equal(runtimeChangeWarning({ previous: BEFORE, current: AFTER }), WARNING);
  assert.equal(runtimeChangeWarning({ previous: AFTER, current: AFTER }), null);
  assert.equal(runtimeChangeWarning({ previous: null, current: AFTER }), null);
});

test('the 2026-11-29 publish after the 2026-11-26 one would have warned in the log and the job summary', () => {
  const { stdout, summary } = run(list(AFTER, BEFORE));
  assert.equal(stdout, `::warning::${WARNING}\n`);
  assert.equal(summary, `${WARNING}\n`);
});

test('a publish on the same runtime does not warn', () => {
  const { stdout, summary } = run(list(AFTER, AFTER));
  assert.ok(!stdout.includes('::warning::'), stdout);
  assert.match(stdout, /Android runtime unchanged/);
  assert.equal(summary, '');
});
