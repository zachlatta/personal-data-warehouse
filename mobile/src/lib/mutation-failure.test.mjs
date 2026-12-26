// A write whose answer was lost ends failed_terminal, and its error is the only
// place that says Google may have done it. Each review card must show it.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import test from 'node:test';
import vm from 'node:vm';
import ts from 'typescript';

const require = createRequire(import.meta.url);

// Everything a card imports that is not under test: a component is its own
// name, a hook answers with nothing to do.
const theme = new Proxy({}, { get: () => '#000' });
const stubs = {
  react: {
    useState: (initial) => [typeof initial === 'function' ? initial() : initial, () => {}],
    useMemo: (make) => make(),
    useCallback: (fn) => fn,
    useRef: (current) => ({ current }),
    useEffect: () => {},
  },
  'react-native': new Proxy({ StyleSheet: { create: (styles) => styles, hairlineWidth: 1 } }, { get: (known, name) => known[name] ?? name }),
  '@/constants/theme': { Palette: theme, Spacing: theme },
  '@/hooks/use-theme': { useTheme: () => theme },
  '@/hooks/use-review-draft-state': { useReviewDraftState: (_key, initial) => [typeof initial === 'function' ? initial() : initial, () => {}] },
};
// The logic a card shows, which runs as it is.
const real = new Set(['approval-tokens', 'email-editor', 'format', 'mutation-review']);

function load(path, name) {
  const source = ts.transpileModule(readFileSync(new URL(path, import.meta.url), 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX },
  }).outputText;
  const modules = (id) => {
    if (stubs[id]) return stubs[id];
    if (id === 'react/jsx-runtime') return require(id);
    const lib = id.replace('@/lib/', '');
    if (real.has(lib)) return require(`./${lib}.ts`);
    return new Proxy({}, { get: (_, part) => (/^use[A-Z]/.test(part) ? () => ({}) : part) });
  };
  return vm.runInNewContext(`${source}\n${name};`, { exports: {}, require: modules, setTimeout, clearTimeout });
}

function texts(node, out = []) {
  if (Array.isArray(node)) node.forEach((child) => texts(child, out));
  else if (node && typeof node === 'object') {
    if (node.type === 'ThemedText') out.push([node.props.children].flat().join(''));
    texts(node.props?.children, out);
  }
  return out;
}

const event = {
  calendar_id: 'primary', summary: 'Example', start: { dateTime: '2030-01-01T10:00:00Z' }, end: { dateTime: '2030-01-01T11:00:00Z' },
};
const contact = { op: 'create_contact', person: { names: [{ givenName: 'Example' }] } };
const cards = [
  ['email', '../components/gmail-email-compose-review.tsx', 'GmailEmailComposeCard', 'may have been sent', {
    provider: 'gmail', operation: 'gmail.send_email', payload: { message: { to: ['guest@example.com'], subject: 'Example', body_text: 'Hello' } },
  }],
  ['calendar event', '../components/calendar-mutation-review.tsx', 'CalendarMutationCard', 'may have been sent', {
    provider: 'google_calendar', operation: 'calendar.create_event', payload: { event }, preview: { event },
  }],
  ['contact', '../components/contact-mutation-review.tsx', 'ContactMutationCard', 'may have applied', {
    provider: 'google_people', operation: 'contacts.batch_mutation', payload: { operations: [contact] },
  }],
  // These two have no card of their own; the request screen draws them.
  ['Drive', '../app/mutations/[id].tsx', 'MutationCardBody', 'may have applied', {
    provider: 'google_drive', operation: 'google_drive.create_folder', payload: { name: 'Example', parent_id: 'parent' },
  }],
  ['calendar update', '../app/mutations/[id].tsx', 'MutationCardBody', 'may have been sent', {
    provider: 'google_calendar', operation: 'calendar.update_event', payload: { event_id: 'event-1', patch: { summary: 'New' } },
  }],
];

for (const [kind, path, name, words, fields] of cards) {
  test(`a lost answer is told on the ${kind} card`, () => {
    const error = `The example ${words}: Google's answer was lost.`;
    const mutation = { id: 'm1', status: 'failed_terminal', account: 'user@example.com', preview: {}, ...fields, error };
    const tree = load(path, name)({ mutation, pending: false, busy: false, onRemove() {} });
    assert.equal(texts(tree).filter((line) => line === error).length, 1);
  });
}

test('a request whose worker never reported back says so, and closing it is one button', () => {
  const Bar = load('../components/stale-claim-bar.tsx', 'StaleClaimBar');
  let closed = 0;
  const tree = Bar({ request: { stale_claim_count: 1 }, busy: false, bottomInset: 0, onClose: () => { closed += 1; } });
  const said = texts(tree).join(' ');
  assert.match(said, /never reported back/);
  assert.match(said, /nothing is sent or tried again/);
  assert.match(said, /Close as outcome unknown/);
  const button = [tree.props.children].flat().find((node) => node.type === 'Pressable');
  button.props.onPress();
  assert.equal(closed, 1);
  assert.equal(Bar({ request: { stale_claim_count: 0 }, busy: false, bottomInset: 0, onClose() {} }), null);
  // A server that predates the count.
  assert.equal(Bar({ request: {}, busy: false, bottomInset: 0, onClose() {} }), null);
});

test('the status a stopped worker leaves reads as unknown, not as running', () => {
  assert.equal(require('./mutation-review.ts').requestStatusTitle('outcome_unknown'), 'Outcome unknown');
});
