// Says when an OTA publish moved the Android runtime. An installed build takes
// only updates with its own runtime (the native fingerprint), so after a move
// every phone on the old runtime keeps the update it has until it installs a
// new build. "Fingerprint unchanged" from `fingerprint:compare` is measured
// against the newest EAS build, not the build on the phone, and missed this on
// 2026-11-29. This compares the two newest Android update groups instead.
//
// Usage (CI, after the publish):
//   eas update:list --branch preview --platform android --limit 2 --json --non-interactive \
//     | node scripts/ota-runtime-change.mjs
// Prints a GitHub `::warning::` and appends the same line to $GITHUB_STEP_SUMMARY.
import { appendFileSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

/** The runtimes of the newest and the one before it, from `update:list --json`. */
export function newestTwoRuntimes(list) {
  const groups = Array.isArray(list?.currentPage) ? list.currentPage : [];
  const runtimes = groups.map((group) => group?.runtimeVersion).filter((runtime) => typeof runtime === 'string' && runtime);
  return { current: runtimes[0] ?? null, previous: runtimes[1] ?? null };
}

/** The warning when the runtime moved, or null. */
export function runtimeChangeWarning({ previous, current }, platform = 'Android') {
  if (!previous || !current || previous === current) return null;
  return `${platform} runtime changed from ${previous} to ${current}: phones on ${previous} get no OTA until they install a new build.`;
}

function main() {
  const list = JSON.parse(readFileSync(0, 'utf8'));
  const runtimes = newestTwoRuntimes(list);
  const warning = runtimeChangeWarning(runtimes);
  if (!warning) {
    console.log(`Android runtime unchanged (${runtimes.current ?? 'none'}); the OTA reaches phones on it.`);
    return;
  }
  console.log(`::warning::${warning}`);
  if (process.env.GITHUB_STEP_SUMMARY) {
    appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${warning}\n`);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main();
}
