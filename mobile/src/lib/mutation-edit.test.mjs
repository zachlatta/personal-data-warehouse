// The phone saves an email, a Slack message and a text through the one edit
// route, naming the revision its screen showed. These run the real review
// screen, the real cards and the real api.ts against a server that answers as
// app/internal/mutations/edit_api.go does.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import test from 'node:test';
import vm from 'node:vm';
import ts from 'typescript';

const require = createRequire(import.meta.url);
const { ApiError, editMutation } = require('./api.ts');
const { forgetMutationRequests, rememberMutationRequest } = require('./mutation-cache.ts');

const config = { baseUrl: 'https://pdw.example.test', clientName: 'phone', token: 'example-token' };

function message(id, provider, operation, payload) {
  return { id, request_id: 'req-1', provider, operation, account: 'user@example.test', status: 'pending_review', payload, preview: {}, error: '' };
}
const email = (id = 'mut-1') => message(id, 'gmail', 'gmail.send_email', { message: { to: ['guest@example.test'], subject: 'Hello', body_text: 'Old words' } });
const slack = (id = 'mut-1') => message(id, 'slack', 'slack.send_message', { conversation_id: 'C1', text: 'Old words' });
const text = (id = 'mut-1') => message(id, 'android_messages', 'android_messages.send_message', { recipient: '+15555550100', text: 'Old words' });

const kinds = [
  ['email', email, { kind: 'email', fields: { delivery_mode: 'send', 'message.subject': 'New subject' } }],
  ['Slack message', slack, { kind: 'message', fields: { text: 'New words' } }],
  ['text', text, { kind: 'message', fields: { text: 'New words' } }],
];

// One request on the server, at a revision that every edit raises. bumpBy is
// how far an edit moves it: more than one is someone else's change as well.
function serve(t, mutations, { revision = 7, status = 'pending_review', bumpBy = 1 } = {}) {
  const calls = [];
  const state = { revision, status };
  const stored = () => ({ id: 'req-1', title: 'Example', reason: '', error: '', status: state.status, revision: state.revision, mutation_count: mutations.length, pending_mutation_count: mutations.length, mutations });
  const answer = (code, body) => new Response(JSON.stringify(body), { status: code });
  t.mock.method(globalThis, 'fetch', async (raw, init = {}) => {
    const url = new URL(raw);
    const body = init.body ? JSON.parse(init.body) : null;
    calls.push({ method: init.method ?? 'GET', path: url.pathname, revision: url.searchParams.get('expected_revision'), body });
    const edited = url.pathname.match(/^\/api\/mutations\/requests\/req-1\/mutations\/([^/]+)\/edit$/);
    if (edited && init.method === 'POST') {
      if (state.status !== 'pending_review' || url.searchParams.get('expected_revision') !== String(state.revision)) {
        return answer(409, { error: 'this request was updated elsewhere; reload to see the latest version', conflict: true, revision: state.revision, status: state.status });
      }
      state.revision += bumpBy;
      return answer(200, { mutation: mutations.find((row) => row.id === edited[1]), request: stored(), revision: state.revision, status: state.status });
    }
    if (url.pathname === '/api/mutations/requests/req-1') return answer(200, { request: stored() });
    if (url.pathname === '/api/mutations/requests') return answer(200, { requests: [] });
    return answer(404, { error: 'not found' });
  });
  return { calls, state, stored };
}
const edits = (calls) => calls.filter((call) => call.method === 'POST');

for (const [kind, mutation, edit] of kinds) {
  test(`api.ts saves a changed ${kind} on the shared route at the revision shown`, async (t) => {
    const { calls } = serve(t, [mutation()]);
    const saved = await editMutation(config, 'req-1', 'mut-1', edit.fields, 7);
    assert.deepEqual(calls, [{ method: 'POST', path: '/api/mutations/requests/req-1/mutations/mut-1/edit', revision: '7', body: { fields: edit.fields } }]);
    assert.equal(saved.revision, 8);
    assert.equal(saved.mutation.id, 'mut-1');
  });

  test(`api.ts says in plain words that a change to a stale ${kind} was not saved`, async (t) => {
    const { calls } = serve(t, [mutation()], { revision: 9 });
    await assert.rejects(editMutation(config, 'req-1', 'mut-1', edit.fields, 7), (error) =>
      error instanceof ApiError && error.status === 409
      && /changed since you opened it/.test(error.message) && /not saved/.test(error.message) && /still here/.test(error.message));
    assert.equal(calls.length, 1, 'a refused edit is not tried again');
  });
}

test('an edit of a request decided elsewhere says what became of it', async (t) => {
  serve(t, [slack()], { status: 'approved' });
  await assert.rejects(editMutation(config, 'req-1', 'mut-1', { text: 'New words' }, 7), /is now approved: it was decided elsewhere/);
});

test('a refusal that is not a conflict keeps the words of the server', async (t) => {
  t.mock.method(globalThis, 'fetch', async () => new Response(JSON.stringify({ error: 'The message is empty.', field_errors: { text: 'The message is empty.' } }), { status: 422 }));
  await assert.rejects(editMutation(config, 'req-1', 'mut-1', { text: '' }, 7), (error) => error.status === 422 && error.message === 'The message is empty.');
});

// --- the screen and its cards ---------------------------------------------------

// A minimal hooks runtime: state and refs last between renders, effects do not run.
function hooks() {
  const slots = [];
  let cursor = 0;
  const slot = (make) => {
    const i = cursor++;
    if (!(i in slots)) slots[i] = make();
    return [slots[i], (next) => { slots[i] = typeof next === 'function' ? next(slots[i]) : next; }];
  };
  return {
    begin() { cursor = 0; },
    react: {
      useState: (initial) => slot(() => (typeof initial === 'function' ? initial() : initial)),
      useRef: (initial) => slot(() => ({ current: initial }))[0],
      useMemo: (make) => make(),
      useCallback: (fn) => fn,
      useEffect: () => {},
    },
  };
}

const realLibs = new Set(['api', 'approval-tokens', 'format', 'mutation-cache', 'mutation-review', 'review-drafts', 'review-queue']);

function load(path, react, held = []) {
  const source = ts.transpileModule(readFileSync(new URL(path, import.meta.url), 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX },
  }).outputText;
  const stubs = {
    react,
    'react-native': new Proxy({ StyleSheet: { create: (styles) => styles, hairlineWidth: 1 }, useColorScheme: () => 'light' }, { get: (known, name) => known[name] ?? name }),
    'expo-router': { Stack: { Screen: 'Screen' }, router: { replace() {}, back() {}, canGoBack: () => false }, useLocalSearchParams: () => ({ id: 'req-1' }) },
    '@/components/undo-bar': { UndoBar: 'UndoBar', useDecidedRequestIds: () => [] },
    '@/lib/undo-decision': { decisions: { hold: (entry) => held.push(entry), decidedRequestIds: () => [] } },
    '@/lib/session': { useConfig: () => config },
    '@/lib/haptics': { confirm() {} },
  };
  const modules = (id) => {
    if (stubs[id]) return stubs[id];
    if (id === 'react/jsx-runtime') return require(id);
    if (id === '@/components/message-editor') return load('../components/message-editor.tsx', react);
    if (id === '@/hooks/use-review-draft-state') return load('../hooks/use-review-draft-state.ts', react);
    const lib = id.replace('@/lib/', '');
    if (realLibs.has(lib)) return require(`./${lib}.ts`);
    return new Proxy({}, { get: (_, part) => (/^use[A-Z]/.test(part) ? () => ({}) : part) });
  };
  const exports = {};
  vm.runInNewContext(source, { exports, require: modules, setTimeout, clearTimeout, Error });
  return exports;
}

function find(node, wanted, out = []) {
  if (Array.isArray(node)) node.forEach((child) => find(child, wanted, out));
  else if (node && typeof node === 'object') {
    if (wanted(node)) out.push(node);
    find(node.props?.children, wanted, out);
  }
  return out;
}

function mountScreen(request) {
  forgetMutationRequests();
  rememberMutationRequest(request);
  const runtime = hooks();
  const held = [];
  const Screen = load('../app/mutations/[id].tsx', runtime.react, held).default;
  const draw = () => {
    runtime.begin();
    const screen = Screen();
    const tree = screen.type(screen.props);
    return {
      cards: find(tree, (node) => typeof node.type === 'function' && node.type.name === 'MutationCard'),
      approve: find(tree, (node) => node.type === 'Pressable' && node.props.accessibilityRole === 'button').at(-1),
      error: find(tree, (node) => typeof node.type === 'function' && node.type.name === 'RequestOverview')[0].props.error,
    };
  };
  return { draw, held };
}

// What each card does with text typed on it: an email answers when the screen
// asks for it, the others report as they change.
function type(card, edit) {
  if (edit.kind === 'email') card.props.onRegisterEmailFlush(async () => edit.fields);
  card.props.onPendingChange(edit);
}

for (const [kind, mutation, edit] of kinds) {
  test(`Approve saves the ${kind} typed on screen at the revision shown, then decides`, async (t) => {
    const server = serve(t, [mutation()]);
    const { draw, held } = mountScreen(server.stored());
    const screen = draw();
    type(screen.cards[0], edit);
    await screen.approve.props.onPress();
    assert.deepEqual(edits(server.calls), [{ method: 'POST', path: '/api/mutations/requests/req-1/mutations/mut-1/edit', revision: '7', body: { fields: edit.fields } }]);
    assert.equal(held.length, 1);
    assert.equal(draw().error, null);
  });

  test(`Approve decides nothing when the ${kind} shown is stale, and keeps what was typed`, async (t) => {
    const server = serve(t, [mutation()]);
    const { draw, held } = mountScreen(server.stored());
    const screen = draw();
    server.state.revision = 9;
    type(screen.cards[0], edit);
    await screen.approve.props.onPress();
    assert.equal(held.length, 0);
    const after = draw();
    assert.match(after.error, /changed since you opened it/);
    assert.equal(server.calls.length, 1, 'the screen does not read the request again over the typed text');
    assert.equal(after.cards[0].props.busy, false);
    assert.equal(after.cards[0].props.mutation, screen.cards[0].props.mutation);
    // The edit is still held: Approve tries it again rather than sending the old words.
    await after.approve.props.onPress();
    assert.equal(held.length, 0);
    assert.deepEqual(edits(server.calls).map((call) => call.body), [{ fields: edit.fields }, { fields: edit.fields }]);
  });
}

test('two edits in one request each name the revision the one before it left', async (t) => {
  const server = serve(t, [slack('mut-1'), text('mut-2')]);
  const { draw, held } = mountScreen(server.stored());
  const { cards, approve } = draw();
  cards.forEach((card) => type(card, { kind: 'message', fields: { text: 'New words' } }));
  await approve.props.onPress();
  assert.deepEqual(edits(server.calls).map((call) => call.revision), ['7', '8']);
  assert.equal(held.length, 1);
});

test('a change someone else made between two edits stops the second one', async (t) => {
  const server = serve(t, [slack('mut-1'), text('mut-2')], { bumpBy: 2 });
  const { draw, held } = mountScreen(server.stored());
  const { cards, approve } = draw();
  cards.forEach((card) => type(card, { kind: 'message', fields: { text: 'New words' } }));
  await approve.props.onPress();
  assert.deepEqual(edits(server.calls).map((call) => call.revision), ['7', '8']);
  assert.equal(held.length, 0);
  assert.match(draw().error, /changed since you opened it/);
});

function mountCard(mutation, path, name, onSave) {
  require('./review-drafts.ts').reviewDrafts.clear();
  const runtime = hooks();
  const Card = load(path, runtime.react)[name];
  return () => {
    runtime.begin();
    const card = Card({ mutation, pending: true, onSave });
    const editor = find(card, (node) => node.type?.name === 'MessageEditor')[0];
    const tree = editor.type(editor.props);
    return {
      input: find(tree, (node) => node.type === 'TextInput')[0],
      meta: find(tree, (node) => node.type === 'ComposeMeta')[0],
      said: find(tree, (node) => node.type === 'ThemedText').map((node) => [node.props.children].flat().join('')).join(' | '),
    };
  };
}

for (const [kind, mutation, path, name, tooLong] of [
  ['Slack message', slack, '../components/slack-send-review.tsx', 'SlackSendMessageCard', 'Slack messages are at most 4000 characters.'],
  ['text', text, '../components/text-message-review.tsx', 'TextMessageCard', 'Texts are at most 4000 characters.'],
]) {
  test(`a stale Save leaves the ${kind} editor open with the typed text`, async (t) => {
    serve(t, [mutation()], { revision: 9 });
    const draw = mountCard(mutation(), path, name, async (fields) => { await editMutation(config, 'req-1', 'mut-1', fields, 7); });
    draw().input.props.onChangeText('New words');
    draw().meta.props.onSave();
    await new Promise((resolve) => { setTimeout(resolve, 20); });
    const after = draw();
    assert.equal(after.input.props.value, 'New words');
    assert.equal(after.meta.props.dirty, true);
    assert.match(after.said, /changed since you opened it/);
  });

  test(`an empty or overlong ${kind} is refused before it is saved`, async () => {
    const saves = [];
    const draw = mountCard(mutation(), path, name, async (fields) => { saves.push(fields); });
    for (const [words, refusal] of [['  ', 'The message cannot be empty.'], ['x'.repeat(4001), tooLong]]) {
      draw().input.props.onChangeText(words);
      draw().meta.props.onSave();
      assert.equal(draw().said, refusal);
    }
    assert.deepEqual(saves, []);
  });
}

test('a text with an attachment may lose its caption', async () => {
  const saves = [];
  const mutation = text();
  mutation.payload.attachments = [{ filename: 'example.png', content_type: 'image/png', size_bytes: 10 }];
  const draw = mountCard(mutation, '../components/text-message-review.tsx', 'TextMessageCard', async (fields) => { saves.push({ ...fields }); });
  draw().input.props.onChangeText(' ');
  draw().meta.props.onSave();
  assert.deepEqual(saves, [{ text: '' }]);
});
