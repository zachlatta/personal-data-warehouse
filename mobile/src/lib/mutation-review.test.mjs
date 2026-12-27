import test from 'node:test';
import assert from 'node:assert/strict';

import {
  mutationDisplayPayload,
  appleContactPointExists,
  appleContactsBatchSummary,
  appleContactsReview,
  assembleEmailBody,
  calendarDayLayout,
  calendarMutationReview,
  contactBatchSummary,
  contactMutationReview,
  formatGmailLabel,
  gmailBatchSummary,
  gmailEmailReview,
  gmailEmailEditFields,
  gmailEmailEditsFor,
  hasGmailThreadMutations,
  gmailSenderName,
  gmailThreadDayGroups,
  gmailThreadToggle,
  gmailVisibleThreads,
  gmailThreadReviews,
  gmailThreadUrl,
  isAppleContactsMutation,
  isCalendarCreateMutation,
  isContactMutation,
  isGmailSendEmailMutation,
  isGmailThreadMutation,
  isSlackMarkReadMutation,
  isSlackSendMessageMutation,
  emailPlainTextToHTML,
  emailSignatureSummary,
  htmlEmailText,
  looksAutomatedSender,
  pendingApproveLabel,
  splitIncomingEmailText,
  canDecideRequest,
  requestDecision,
  gmailRequestSummary,
  mergeMutationPage,
  shownRevision,
  withMutationStatus,
  withOwnChange,
  withSavedEdit,
  requestKindLabel,
  isTextMessageSendMutation,
  textMessageReview,
  requestStatusTitle,
  mutationReviewContext,
  requestLifecycle,
  requestLifecycleNote,
  slackMarkReadGroups,
  slackMarkReadReview,
  slackSendMessageReview,
  gmailSettingsReview,
  isGmailSettingsMutation,
} from './mutation-review.ts';

test('Drive review shows resolved names and notification choice without staging internals', () => {
  const fields = mutationDisplayPayload({
    provider: 'google_drive',
    payload: { name: 'report.txt', staging_key: 'private/key', data_base64: 'aGVsbG8=' },
    preview: { google_drive: { name: 'report.txt', parent_id_name: 'Destination', size_bytes: 5, send_notification_email: false } },
  });
  assert.equal(fields.parent_id_name, 'Destination');
  assert.equal(fields.send_notification_email, false);
  assert.equal(fields.staging_key, undefined);
  assert.equal(fields.data_base64, undefined);
});

test('a calendar create mutation becomes a complete day view with real conflicts and guests', () => {
  const mutation = {
    id: 'mut-calendar',
    provider: 'google_calendar',
    operation: 'calendar.create_event',
    account: 'zach@example.test',
    status: 'pending_review',
    title: 'Create event: Chess',
    result: {
      calendar_id: 'primary',
      event_id: 'created-chess',
      response: {
        id: 'created-chess',
        htmlLink: 'https://calendar.google.com/calendar/event?eid=created-chess',
        organizer: { email: 'zach@example.test' },
      },
    },
    payload: {
      calendar_id: 'primary',
      send_updates: 'all',
      event: {
        summary: 'Chess at Example Hall',
        description: 'An invented session.',
        location: 'Example Hall',
        start: { dateTime: '2026-09-19T09:00:00', timeZone: 'America/New_York' },
        end: { dateTime: '2026-09-19T11:00:00', timeZone: 'America/New_York' },
        attendees: [
          { email: 'zach@example.test', displayName: 'Zach', self: true, responseStatus: 'accepted' },
          { email: 'ada@example.test', displayName: 'Ada Lovelace', organizer: true, responseStatus: 'accepted' },
          { email: 'grace@example.test', displayName: 'Grace Hopper', optional: true, responseStatus: 'needsAction' },
        ],
      },
    },
    preview: {
      event: {
        operation: 'create', calendar_id: 'primary', send_updates: 'all', summary: 'Chess at Example Hall',
        description: 'An invented session.', location: 'Example Hall',
        start: { dateTime: '2026-09-19T09:00:00', timeZone: 'America/New_York' },
        end: { dateTime: '2026-09-19T11:00:00', timeZone: 'America/New_York' },
        attendees: [
          { email: 'zach@example.test', displayName: 'Zach', self: true, responseStatus: 'accepted' },
          { email: 'ada@example.test', displayName: 'Ada Lovelace', organizer: true, responseStatus: 'accepted' },
          { email: 'grace@example.test', displayName: 'Grace Hopper', optional: true, responseStatus: 'needsAction' },
        ],
      },
      calendar_day: {
        time_zone: 'America/New_York',
        day_start: '2026-09-19T00:00:00-04:00',
        day_end: '2026-09-20T00:00:00-04:00',
        proposed_start_at: '2026-09-19T09:00:00-04:00',
        proposed_end_at: '2026-09-19T11:00:00-04:00',
        source_synced_at: '2026-09-02T20:46:00Z',
        events: [
          { event_id: 'early', calendar_id: 'primary', summary: 'Morning run', start_at: '2026-09-19T07:30:00-04:00', end_at: '2026-09-19T08:15:00-04:00' },
          {
            event_id: 'conflict', calendar_id: 'work', summary: 'Breakfast with Ada', location: 'Example Cafe',
            start_at: '2026-09-19T09:30:00-04:00', end_at: '2026-09-19T10:30:00-04:00', transparency: 'opaque',
            attendees: [{ email: 'zach@example.test', self: true, responseStatus: 'accepted' }, { email: 'ada@example.test', displayName: 'Ada Lovelace' }],
          },
          {
            event_id: 'declined', calendar_id: 'primary', summary: 'Declined hold',
            start_at: '2026-09-19T09:15:00-04:00', end_at: '2026-09-19T09:45:00-04:00',
            attendees: [{ email: 'zach@example.test', self: true, responseStatus: 'declined' }],
          },
          {
            event_id: 'transparent', calendar_id: 'primary', summary: 'Travel time',
            start_at: '2026-09-19T10:00:00-04:00', end_at: '2026-09-19T10:30:00-04:00', transparency: 'transparent',
          },
          { event_id: 'later', calendar_id: 'primary', summary: 'Lunch', start_at: '2026-09-19T12:30:00-04:00', end_at: '2026-09-19T13:30:00-04:00' },
          // An executed request can already be visible in the next calendar
          // sync. It remains the blue proposal, not a fake conflict with itself.
          { event_id: 'created-chess', calendar_id: 'zach@example.test', summary: 'Chess at Example Hall', start_at: '2026-09-19T09:00:00-04:00', end_at: '2026-09-19T11:00:00-04:00' },
          { event_id: 'all-day', calendar_id: 'primary', summary: 'Hack Club retreat', start_date: '2026-09-19', end_date: '2026-09-20', is_all_day: true },
        ],
      },
    },
  };

  assert.equal(isCalendarCreateMutation(mutation), true);
  assert.equal(isCalendarCreateMutation({ provider: 'google_calendar', operation: 'calendar.update_event' }), false);
  const review = calendarMutationReview(mutation);
  assert.equal(review.operation, 'create');
  assert.equal(review.title, 'Chess at Example Hall');
  assert.equal(review.dateLabel, 'Saturday, September 19');
  assert.equal(review.timeLabel, '9:00–11:00 AM EDT');
  assert.equal(review.durationLabel, '2 hr');
  assert.equal(review.otherAttendees.length, 2);
  assert.deepEqual(review.otherAttendees.map((attendee) => attendee.displayName), ['Ada Lovelace', 'Grace Hopper']);
  assert.equal(review.otherAttendees[0].organizer, true);
  assert.equal(review.otherAttendees[1].responseLabel, 'Awaiting reply');
  assert.equal(review.conflicts.length, 2);
  assert.deepEqual(review.conflicts.map((event) => event.title), ['Breakfast with Ada', 'Hack Club retreat']);
  assert.equal(review.availability, 'conflict');
  assert.equal(review.proposed.id, 'created-chess');
  assert.equal(review.proposed.htmlLink, 'https://calendar.google.com/calendar/event?eid=created-chess');
  assert.equal(review.proposed.organizerEmail, 'zach@example.test');
  assert.equal(review.existingEvents.some((event) => event.id === 'created-chess'), false);
  assert.equal(review.allDayEvents[0].title, 'Hack Club retreat');
  assert.deepEqual(review.timedEvents.map((event) => event.title), [
    'Morning run', 'Chess at Example Hall', 'Declined hold', 'Breakfast with Ada', 'Travel time', 'Lunch',
  ]);
  assert.equal(review.sourceSyncedAt, '2026-09-02T20:46:00Z');

  const layout = calendarDayLayout(review);
  assert.equal(layout.startHour, 6);
  assert.equal(layout.endHour, 15);
  const proposed = layout.blocks.find((block) => block.event.proposed);
  const conflict = layout.blocks.find((block) => block.event.id === 'conflict');
  assert.ok(proposed);
  assert.ok(conflict);
  assert.ok(proposed.columnCount > 1, 'overlapping events should occupy calendar lanes');
  assert.equal(conflict.conflict, true);
});

test('a calendar review says when availability could not be loaded instead of claiming the time is clear', () => {
  const mutation = {
    provider: 'google_calendar', operation: 'calendar.create_event', account: 'zach@example.test',
    payload: { event: { summary: 'Focus', start: { dateTime: '2026-09-19T09:00:00Z' }, end: { dateTime: '2026-09-19T10:00:00Z' } } },
    preview: { event: { summary: 'Focus', start: { dateTime: '2026-09-19T09:00:00Z' }, end: { dateTime: '2026-09-19T10:00:00Z' } } },
  };
  const review = calendarMutationReview(mutation);
  assert.equal(review.availability, 'unavailable');
  assert.equal(review.conflicts.length, 0);
  assert.equal(review.otherAttendees.length, 0);

  const loaded = calendarMutationReview({
    ...mutation,
    preview: {
      ...mutation.preview,
      calendar_day: {
        time_zone: 'UTC', day_start: '2026-09-19T00:00:00Z', day_end: '2026-09-20T00:00:00Z',
        proposed_start_at: '2026-09-19T09:00:00Z', proposed_end_at: '2026-09-19T10:00:00Z', events: [],
      },
    },
  });
  assert.equal(loaded.availability, 'clear');
});

test('a multi-day add detects an all-day conflict on any covered date', () => {
  const review = calendarMutationReview({
    provider: 'google_calendar', operation: 'calendar.create_event', account: 'zach@example.test',
    payload: {
      event: {
        summary: 'Offsite',
        start: { date: '2026-09-19' },
        end: { date: '2026-09-21' },
      },
    },
    preview: {
      calendar_day: {
        time_zone: 'America/New_York',
        day_start: '2026-09-19T00:00:00-04:00',
        day_end: '2026-09-21T00:00:00-04:00',
        proposed_start_at: '2026-09-19T00:00:00-04:00',
        proposed_end_at: '2026-09-21T00:00:00-04:00',
        proposed_start_date: '2026-09-19',
        proposed_end_date: '2026-09-21',
        proposed_is_all_day: true,
        events: [
          { event_id: 'sunday', summary: 'Retreat', start_date: '2026-09-20', end_date: '2026-09-21', is_all_day: true },
        ],
      },
    },
  });
  assert.equal(review.durationLabel, '2 days');
  assert.deepEqual(review.conflicts.map((event) => event.title), ['Retreat']);
});

test('Slack mark-read review explains the whole-conversation boundary', () => {
  const review = slackMarkReadReview({
    provider: 'slack',
    operation: 'slack.mark_conversation_read',
    account: 'hackclub',
    payload: { conversation_id: 'D1', message_ts: '1593473566.000200' },
    preview: {},
  });

  assert.equal(review.conversationLabel, 'D1');
  assert.equal(review.effect, 'Everything in this conversation through the highlighted message will be marked read.');
  assert.equal(review.boundaryNote, 'Messages after the boundary stay unread.');
  assert.equal(review.conversationId, 'D1');
  assert.equal(review.messageTs, '1593473566.000200');
});

test('Slack mark-read review exposes Marcus and surrounding messages in order', () => {
  const mutation = {
    provider: 'slack',
    operation: 'slack.mark_conversation_read',
    account: 'hackclub',
    payload: { conversation_id: 'D1', message_ts: '1593473566.000200' },
    preview: {
      slack_read: {
        conversation_name: 'Marcus',
        conversation_type: 'im',
        current_unread_count: 3,
        current_last_read: '1593473500.000100',
        context_kind: 'conversation',
        messages: [
          { message_ts: '1593473500.000100', sent_at: '2026-08-29T14:00:00Z', actor_name: 'You', text: 'Did you see this?', is_from_me: true, position: 'before' },
          { message_ts: '1593473566.000200', sent_at: '2026-08-29T14:01:00Z', actor_name: 'Marcus', text: 'Yep — all handled.', is_target: true, position: 'target' },
          { message_ts: '1593473600.000300', sent_at: '2026-08-29T14:02:00Z', actor_name: 'Marcus', text: 'One more thing.', position: 'after' },
        ],
      },
    },
  };

  assert.equal(isSlackMarkReadMutation(mutation), true);
  const review = slackMarkReadReview(mutation);
  assert.equal(review.conversationLabel, 'Marcus');
  assert.equal(review.currentUnreadCount, 3);
  assert.equal(review.contextLabel, 'Conversation context');
  assert.deepEqual(
    review.messages.map((message) => [message.actorName, message.text, message.position]),
    [
      ['You', 'Did you see this?', 'before'],
      ['Marcus', 'Yep — all handled.', 'target'],
      ['Marcus', 'One more thing.', 'after'],
    ],
  );
  assert.equal(review.messages[1].isTarget, true);
  assert.equal(review.messages[2].isAfterBoundary, true);
  assert.equal(isSlackMarkReadMutation({ provider: 'slack', operation: 'slack.send_message' }), false);
});

test('a Slack review row carries the face and the permalink of its target', () => {
  const review = slackMarkReadReview({
    provider: 'slack',
    operation: 'slack.mark_conversation_read',
    account: 'example',
    payload: { conversation_id: 'D1', message_ts: '1593473566.000200' },
    preview: {
      slack_read: {
        conversation_name: 'Marcus',
        conversation_type: 'im',
        messages: [
          {
            message_ts: '1593473566.000200', sent_at: '2026-08-29T14:01:00Z', actor_name: 'Marcus',
            text: 'Yep — all handled.', is_target: true, position: 'target',
            avatar_url: 'https://avatars.example.test/marcus.png',
            open: { url: 'https://example.slack.com/archives/D1/p1593473566000200', label: 'Slack', app_url: 'slack://channel?team=T1&id=D1&message=1593473566.000200' },
          },
          { message_ts: '1593473600.000300', sent_at: '2026-08-29T14:02:00Z', actor_name: 'Marcus', text: 'One more.', position: 'after' },
        ],
      },
    },
  });

  assert.equal(review.messages[0].avatarUrl, 'https://avatars.example.test/marcus.png');
  assert.equal(review.messages[0].open.app_url, 'slack://channel?team=T1&id=D1&message=1593473566.000200');
  // The row inherits the target's face and link when the preview gives it none.
  assert.equal(review.avatarUrl, 'https://avatars.example.test/marcus.png');
  assert.equal(review.open.url, 'https://example.slack.com/archives/D1/p1593473566000200');
  // A message the warehouse could not link is left unlinked rather than
  // pointed at the conversation, which would open the wrong place.
  assert.equal(review.messages[1].open, null);
  assert.equal(review.messages[1].avatarUrl, '');
});

test('mobile Slack review replaces raw DM and group-DM slugs with readable names', () => {
  assert.equal(slackMarkReadReview({ provider: 'slack', operation: 'slack.mark_conversation_read', preview: { slack_read: {
    conversation_type: 'im', conversation_name: 'U012345', messages: [{ actor_name: 'Grace Hopper', text: 'done', is_target: true }],
  } } }).conversationLabel, 'Grace Hopper');
  assert.equal(slackMarkReadReview({ provider: 'slack', operation: 'slack.mark_conversation_read', preview: { slack_read: {
    conversation_type: 'mpim', conversation_name: 'mpdm-review.owner--ada.lovelace--gracehopper-1',
    messages: [{ actor_name: 'Review Owner', text: 'thanks', is_from_me: true }],
  } } }).conversationLabel, 'ada lovelace, gracehopper');
});

test('mobile review groups Slack batches and keeps the target preview on each compact row', () => {
  const mutation = (id, conversation_type, conversation_name, text) => ({
    id,
    provider: 'slack',
    operation: 'slack.mark_conversation_read',
    preview: { slack_read: {
      conversation_type,
      conversation_name,
      message_ts: id,
      messages: [{ message_ts: id, actor_name: 'Ada', text, is_target: true, position: 'target' }],
    } },
  });
  const groups = slackMarkReadGroups([
    mutation('1', 'private_channel', 'hq', 'noted'),
    mutation('2', 'im', 'Grace', 'done'),
    mutation('3', 'public_channel', 'announcements', 'shipped'),
  ]);
  assert.deepEqual(groups.map((group) => [group.key, group.label, group.items.length]), [
    ['direct', 'Direct messages', 1],
    ['private', 'Private channels', 1],
    ['public', 'Public channels', 1],
  ]);
  assert.equal(groups[0].items[0].review.targetMessage?.text, 'done');
});

test('mobile review context calculates visual batch totals and preserved rules', () => {
  const context = mutationReviewContext({
    snapshot_utc: '2026-08-29T20:48:19Z',
    candidate_counts: { generic_channel: 173, automated_dm: 2, terminal_direct: 15, terminal_group: 8 },
    preserved: ['Newer messages', 'Mentions'],
    selection: ['Only reviewed snapshots'],
  });
  assert.equal(context.total, 198);
  assert.equal(context.counts[0].label, 'Generic channels');
  assert.deepEqual(context.preserved, ['Newer messages', 'Mentions']);
});

// --- gmail thread review ----------------------------------------------------

// One archive mutation per thread, which is the shape the warehouse proposes.
function archiveMutation(id, thread, status = 'pending_review') {
  return {
    id,
    status,
    provider: 'gmail',
    operation: 'gmail.archive_threads',
    account: 'zach@example.test',
    payload: { thread_ids: [thread.thread_id], remove_label_ids: ['INBOX'] },
    preview: { thread_count: 1, threads: [thread] },
  };
}

test('a gmail archive batch reads as an inbox, newest first', () => {
  const mutations = [
    archiveMutation('mut-1', {
      thread_id: 'thread-1',
      subject: 'Re: Sample request',
      latest_from_address: 'marcus@example.test',
      latest_from_name: 'Marcus Bell',
      latest_at: '2026-08-30T16:00:00Z',
      latest_preview: 'Yes, the sample is fine',
      message_count: 2,
      labels: ['Inbox', 'Forums'],
      messages: [
        { message_id: 'm1', from_address: 'zach@example.test', from_name: 'Zach Lata', to_addresses: ['marcus@example.test'], internal_date: '2026-08-30T15:00:00Z', snippet: 'Is the sample fine?' },
        { message_id: 'm2', from_address: 'marcus@example.test', from_name: 'Marcus Bell', to_addresses: ['zach@example.test'], internal_date: '2026-08-30T16:00:00Z', preview_text: 'Yes, the sample is fine' },
      ],
    }),
    archiveMutation('mut-2', {
      thread_id: 'thread-2',
      subject: 'Your order is confirmed',
      latest_from_address: 'no-reply@t.printworks.test',
      latest_from_name: 'Printworks',
      latest_at: '2026-08-31T18:15:00Z',
      latest_preview: 'Order confirmed.',
      message_count: 1,
      labels: ['Inbox', 'Updates', 'Unread'],
      messages: [{ message_id: 'm3', from_address: 'no-reply@t.printworks.test', internal_date: '2026-08-31T18:15:00Z', label_ids: ['INBOX', 'UNREAD'], snippet: 'Order confirmed.' }],
    }),
  ];

  assert.equal(isGmailThreadMutation(mutations[0]), true);
  assert.equal(isGmailThreadMutation({ provider: 'gmail', operation: 'gmail.send_email' }), false);
  assert.equal(isGmailThreadMutation({ provider: 'slack', operation: 'slack.mark_conversation_read' }), false);

  const reviews = gmailThreadReviews(mutations);
  assert.deepEqual(reviews.map((review) => review.subject), ['Your order is confirmed', 'Re: Sample request']);
  const [order, sample] = reviews;
  assert.equal(order.senderName, 'Printworks');
  assert.equal(order.unread, true);
  assert.equal(order.automated, true);
  // Inbox is on every row and unread has its own marker, so neither is a chip.
  assert.deepEqual(order.labels, ['Updates']);
  assert.equal(sample.senderName, 'Marcus Bell');
  assert.equal(sample.unread, false);
  assert.equal(sample.automated, false);
  assert.equal(sample.messageCount, 2);
  assert.equal(sample.messages[1].text, 'Yes, the sample is fine');
  assert.equal(sample.messages[0].senderName, 'Zach Lata');
  assert.equal(sample.mutationId, 'mut-1');
  assert.equal(sample.threadsInMutation, 1);
});

test('a thread with no preview still renders a row, and a removed one is marked kept', () => {
  const bare = { id: 'mut-3', status: 'pending_review', provider: 'gmail', operation: 'gmail.archive_threads', account: 'zach@example.test', payload: { thread_ids: ['thread-9'] }, preview: {} };
  const [review] = gmailThreadReviews([bare]);
  assert.equal(review.threadId, 'thread-9');
  assert.equal(review.subject, '(no subject)');
  assert.equal(review.messages.length, 0);
  assert.equal(review.removed, false);

  const removed = gmailThreadReviews([{ ...bare, status: 'rejected' }]);
  assert.equal(removed[0].removed, true);
});

test('the sender name prefers the real header, then the address, and never a bulk local part', () => {
  assert.equal(gmailSenderName('Parcelco', 'pkginfo@parcelco.test'), 'Parcelco');
  assert.equal(gmailSenderName('', 'Marcus Bell <marcus@example.test>'), 'Marcus Bell');
  assert.equal(gmailSenderName('', 'marcus.bell@example.test'), 'Marcus Bell');
  // "no-reply" says nothing, so the domain answers instead — and the answer is
  // the registrable label, not the bulk-mail subdomain in front of it.
  assert.equal(gmailSenderName('', 'no-reply@t.printworks.test'), 'Printworks');
  assert.equal(gmailSenderName('', 'news@updates.examplebrand.co.uk'), 'Examplebrand');
  assert.equal(gmailSenderName('', '', 'Fallback subject'), 'Fallback subject');
});

test('automated senders are the no-reply shapes, a relay, and anything Gmail calls promotional', () => {
  assert.equal(looksAutomatedSender('no-reply@printworks.test', 'Printworks', []), true);
  assert.equal(looksAutomatedSender('notification@relay.test', 'Marcus Bell via Chat', []), true);
  assert.equal(looksAutomatedSender('marcus@example.test', 'Marcus Bell via Chat', []), true);
  assert.equal(looksAutomatedSender('conf@example.test', 'Example Conf', ['Promotions']), true);
  assert.equal(looksAutomatedSender('noreply.billing@example.test', 'Example', []), true);
  assert.equal(looksAutomatedSender('marcus@example.test', 'Marcus Bell', ['Updates']), false);
});

test('the batch summary counts what will still run and says what approval does', () => {
  const thread = (id, at, extra = {}) => ({ thread_id: id, subject: id, latest_from_address: 'marcus@example.test', latest_at: at, message_count: 1, messages: [], ...extra });
  const mutations = [
    archiveMutation('mut-1', thread('a', '2026-08-31T18:15:00Z')),
    archiveMutation('mut-2', thread('b', '2026-08-31T19:15:00Z', { latest_from_address: 'no-reply@example.test' })),
    archiveMutation('mut-3', thread('c', '2026-08-31T20:15:00Z'), 'rejected'),
  ];
  mutations[1].account = 'zach@other.test';

  const summary = gmailBatchSummary(mutations, gmailThreadReviews(mutations));
  assert.equal(summary.verb, 'Archive');
  assert.equal(summary.effect, 'Takes these threads out of the Inbox. Nothing is deleted, and search still finds them.');
  assert.equal(summary.threadCount, 2);
  assert.equal(summary.keptCount, 1);
  assert.equal(summary.automatedCount, 1);
  assert.deepEqual(summary.accounts, [{ account: 'zach@other.test', count: 1 }, { account: 'zach@example.test', count: 1 }]);

  const unarchive = mutations.slice(0, 1).map((mutation) => ({ ...mutation, operation: 'gmail.unarchive_threads' }));
  assert.equal(gmailBatchSummary(unarchive, gmailThreadReviews(unarchive)).verb, 'Unarchive');
  assert.equal(gmailBatchSummary(unarchive, gmailThreadReviews(unarchive)).effect, 'Puts this thread back in the Inbox.');
});

test('threads group by the day they landed in, in the reader’s own timezone', () => {
  // 00:12 local is still "yesterday evening" reading, and the UTC prefix of
  // that instant is a different date — keying on the string split one day in
  // two and labelled both of them the same.
  const now = new Date(2026, 8, 1, 12, 0, 0);
  const at = (daysAgo, hour) => new Date(2026, 8, 1 - daysAgo, hour, 12).toISOString();
  const reviews = [
    { key: 'a', latestAt: at(0, 9) },
    { key: 'b', latestAt: at(1, 23) },
    { key: 'c', latestAt: at(1, 0) },
    { key: 'd', latestAt: at(9, 8) },
  ];
  const groups = gmailThreadDayGroups(reviews, now);
  assert.deepEqual(groups.map((group) => group.label), ['Today', 'Yesterday', new Date(2026, 7, 23, 8, 12).toLocaleDateString(undefined, { weekday: 'short', month: 'short', day: 'numeric' })]);
  assert.deepEqual(groups.map((group) => group.data.length), [1, 2, 1]);
});

test('gmail labels hide what every row carries and name what Gmail names', () => {
  assert.equal(formatGmailLabel('CATEGORY_PROMOTIONS'), 'Promotions');
  assert.equal(formatGmailLabel('SENT'), 'Sent');
  assert.equal(formatGmailLabel('Label_29'), '');
  assert.equal(formatGmailLabel('INBOX'), '');
  // The warehouse formats labels before the app sees them, so the already
  // formatted spellings have to be hidden too.
  assert.equal(formatGmailLabel('Inbox'), '');
  assert.equal(formatGmailLabel('Unread'), '');
});

test('a thread row links to that thread in Superhuman, in the mailbox it belongs to', () => {
  assert.equal(gmailThreadUrl('zach@example.test', 'thread-1'), 'https://mail.superhuman.com/zach@example.test/thread/thread-1');
  assert.equal(gmailThreadUrl('', 'thread-1'), 'https://mail.superhuman.com/thread/thread-1');
  assert.equal(gmailThreadUrl('zach@example.test', ''), '');
});

test('mixed Gmail and Slack requests keep the inbox review surface', () => {
  const mail = archiveMutation('mail', { thread_id: 't', subject: 'Receipt' });
  const mixed = [mail, { id: 'slack', operation: 'slack.mark_conversation_read' }];
  assert.equal(hasGmailThreadMutations(mixed), true);
  assert.equal(hasGmailThreadMutations([mixed[1]]), false);
  assert.equal(hasGmailThreadMutations([]), false);
  assert.equal(gmailThreadReviews(mixed).length, 1);
});

test('expanded Gmail messages use the entire body, not the inbox snippet', () => {
  const body = 'Hello,\n\n' + 'Full message. '.repeat(200) + '\n\nOn Wed, someone wrote:\nOriginal message';
  const [review] = gmailThreadReviews([archiveMutation('mail', {
    thread_id: 't', messages: [{ message_id: 'm', body_text: body, preview_text: 'Short snippet' }],
  })]);
  assert.equal(review.messages[0].text, body);
  assert.equal(review.messages[0].hasFullBody, true);
  const [legacy] = gmailThreadReviews([archiveMutation('old', {
    thread_id: 't', messages: [{ snippet: 'Only a preview' }],
  })]);
  assert.equal(legacy.messages[0].hasFullBody, false);
});

test('each thread states its own action, including mixed Gmail operations', () => {
  const archive = archiveMutation('a', { thread_id: 'a' });
  const restore = { ...archiveMutation('b', { thread_id: 'b' }), operation: 'gmail.unarchive_threads' };
  const relabel = { ...archiveMutation('c', { thread_id: 'c' }), operation: 'gmail.modify_thread_labels', payload: { thread_ids: ['c'], remove_label_ids: ['INBOX'], add_labels: ['Receipts'] } };
  const reviews = gmailThreadReviews([archive, restore, relabel]);
  assert.equal(reviews[0].action, 'Archive');
  assert.equal(reviews[1].action, 'Move to inbox');
  assert.match(reviews[2].action, /Receipts/);
  assert.match(reviews[2].action, /INBOX/);
  assert.equal(gmailBatchSummary([archive, restore], reviews.slice(0, 2)).verb, 'Review');
});

test('partial thread previews never hide another thread affected by the same action', () => {
  const mutation = archiveMutation('batch', { thread_id: 'known', subject: 'Known mail' });
  mutation.payload.thread_ids = ['known', 'missing'];
  const reviews = gmailThreadReviews([mutation]);
  assert.deepEqual(reviews.map((review) => review.threadId), ['known', 'missing']);
  assert.equal(reviews[1].messages.length, 0);
  assert.equal(reviews[0].threadsInMutation, 2);
});

// --- contacts --------------------------------------------------------------

function contactMutation(operation, preview = {}) {
  return {
    id: 'mut-contact',
    provider: 'google_people',
    operation: 'contacts.batch_mutation',
    account: 'zach@example.test',
    status: 'pending_review',
    title: 'Create contact',
    payload: { operations: [operation] },
    preview: { operations: [{ ...operation, op_index: 0, ...preview }] },
  };
}

test('a create_contact operation reads as a contact card, not a JSON dump', () => {
  const mutation = contactMutation({
    op: 'create_contact',
    client_op_id: 'op-0',
    person: {
      names: [{ givenName: 'Nova', familyName: 'Example' }],
      nicknames: [{ value: 'Nov' }],
      emailAddresses: [{ type: 'work', value: 'nova@example.test' }, { value: 'nova@personal.test' }],
      phoneNumbers: [{ type: 'mobile', value: '+18025550100' }],
      organizations: [{ name: 'Hack Club', title: 'Example Title' }],
      urls: [{ type: 'work', value: 'https://example.test/nova' }],
      addresses: [{ formattedValue: '1 Main St, Springfield' }],
      biographies: [{ value: 'Met at the summit. Runs the events team.', contentType: 'TEXT_PLAIN' }],
    },
  });
  assert.equal(isContactMutation(mutation), true);
  const [review] = contactMutationReview(mutation);
  assert.equal(review.op, 'create_contact');
  assert.equal(review.verb, 'Create');
  assert.equal(review.name, 'Nova Example');
  assert.equal(review.nickname, 'Nov');
  assert.equal(review.role, 'Example Title · Hack Club');
  assert.deepEqual(review.points.map((p) => [p.kind, p.label, p.value]), [
    ['email', 'work', 'nova@example.test'],
    ['email', '', 'nova@personal.test'],
    ['phone', 'mobile', '+18025550100'],
    ['url', 'work', 'https://example.test/nova'],
    ['address', '', '1 Main St, Springfield'],
  ]);
  assert.equal(review.note, 'Met at the summit. Runs the events team.');
  assert.equal(review.effect, 'Creates a new Google Contact.');
  assert.equal(review.warning, '');
  assert.deepEqual(review.changes, []);
});

test('an update_contact operation shows the before → after per masked field and names a cleared field as a wipe', () => {
  const mutation = contactMutation(
    {
      op: 'update_contact',
      client_op_id: 'op-1',
      resource_name: 'people/c123',
      expected_etag: 'etag-old',
      update_person_fields: ['emailAddresses', 'organizations', 'phoneNumbers'],
      clear_person_fields: ['phoneNumbers'],
      person: {
        resourceName: 'people/c123',
        etag: 'etag-old',
        emailAddresses: [{ value: 'new@example.test' }],
        organizations: [{ name: 'Hack Club', title: 'Engineer' }],
      },
    },
    {
      after: { emailAddresses: [{ value: 'new@example.test' }], organizations: [{ name: 'Hack Club', title: 'Engineer' }] },
      before: {
        etag: 'etag-old',
        names: [{ displayName: 'Sam Example' }],
        emailAddresses: [{ value: 'old@example.test' }],
        organizations: [{ name: 'Hack Club', title: 'Engineer' }],
        phoneNumbers: [{ value: '+18025550199' }],
      },
      contact_found: true,
      current_etag: 'etag-old',
      etag_is_current: true,
    },
  );
  const [review] = contactMutationReview(mutation);
  assert.equal(review.verb, 'Update');
  // The name comes from the synced card because the patch does not carry one.
  assert.equal(review.name, 'Sam Example');
  assert.equal(review.resourceName, 'people/c123');
  assert.deepEqual(review.changes, [
    { field: 'emailAddresses', label: 'Email', before: 'old@example.test', after: 'new@example.test', kind: 'changed' },
    { field: 'organizations', label: 'Organization', before: 'Engineer, Hack Club', after: 'Engineer, Hack Club', kind: 'unchanged' },
    { field: 'phoneNumbers', label: 'Phone', before: '+18025550199', after: '', kind: 'cleared' },
  ]);
  assert.match(review.effect, /Replaces Email, Organization/);
  assert.match(review.effect, /Clears Phone/);
  assert.equal(review.warning, '');
});

test('a stale etag or a missing synced card is a warning at review time, not a failed run later', () => {
  const stale = contactMutation(
    { op: 'update_contact', resource_name: 'people/c1', expected_etag: 'a', update_person_fields: ['names'], person: { names: [{ displayName: 'X' }] } },
    { before: { etag: 'b', names: [{ displayName: 'Old' }] }, contact_found: true, current_etag: 'b', etag_is_current: false },
  );
  assert.match(contactMutationReview(stale)[0].warning, /changed since this was proposed/);
  const missing = contactMutation(
    { op: 'delete_contact', resource_name: 'people/c2', expected_etag: 'a' },
    { contact_found: false },
  );
  const [review] = contactMutationReview(missing);
  assert.equal(review.verb, 'Delete');
  assert.equal(review.name, 'people/c2');
  assert.match(review.warning, /not in the synced Google Contacts copy/);
  assert.equal(review.effect, 'Deletes this contact from Google Contacts.');
});

test('a contact batch summary counts what will still run and picks the approve verb', () => {
  const create = (id, status = 'pending_review') => ({ ...contactMutation({ op: 'create_contact', person: { names: [{ givenName: 'A' }] } }), id, status });
  const update = { ...contactMutation({ op: 'update_contact', resource_name: 'people/x', expected_etag: 'e', update_person_fields: ['names'], person: { names: [{ givenName: 'B' }] } }), id: 'u' };
  assert.deepEqual(contactBatchSummary([create('a'), create('b'), create('c', 'rejected')]), { create: 2, update: 0, delete: 0, running: 2, verb: 'Create' });
  assert.deepEqual(contactBatchSummary([create('a'), update]), { create: 1, update: 1, delete: 0, running: 2, verb: 'Approve' });
  assert.deepEqual(contactBatchSummary([{ ...update, payload: { operations: [{ op: 'delete_contact', resource_name: 'people/x', expected_etag: 'e' }] } }]), { create: 0, update: 0, delete: 1, running: 1, verb: 'Delete' });
  assert.equal(isContactMutation({ operation: 'gmail.send_email', provider: 'gmail' }), false);
});

// --- apple contacts --------------------------------------------------------


function appleMutation(operation, payload, preview) {
  return { id: 'mut-apple', provider: 'apple_contacts', operation, account: 'zach@example.test', status: 'pending_review', payload, preview: { contact: preview } };
}

test('an apple merge reads as the kept card first, names the deletions, and warns about a vanished card', () => {
  const mutation = appleMutation('apple_contacts.merge_contacts',
    { keep_card_id: 'K:ABPerson', merge_card_ids: ['M:ABPerson', 'G:ABPerson'], contact: { family_name: 'Lovelace', emails: [{ label: 'work', value: 'ada@example.test' }] } },
    {
      action: 'merge', name: 'Lovelace', keep_card_id: 'K:ABPerson', merge_card_ids: ['M:ABPerson', 'G:ABPerson'],
      contact: { family_name: 'Lovelace', emails: [{ label: 'work', value: 'ada@example.test' }] },
      changes: ['family_name', 'emails (added)', '2 card(s) deleted after merge'],
      cards: [
        { card_id: 'M:ABPerson', display_name: 'Ada L', emails: [{ label: 'home', value: 'ADA@example.test' }], phones: [{ label: 'mobile', value: '(802) 555-0100', canonicalForm: '+18025550100' }] },
        { card_id: 'K:ABPerson', display_name: 'Ada Lovelace', organization: 'Hack Club', job_title: 'Cofounder', emails: [], phones: [], urls: [], note: 'met at summit' },
        { card_id: 'G:ABPerson', missing: true },
      ],
    });
  assert.equal(isAppleContactsMutation(mutation), true);
  const review = appleContactsReview(mutation);
  assert.equal(review.op, 'merge');
  assert.equal(review.verb, 'Merge');
  assert.equal(review.name, 'Lovelace');
  assert.equal(review.role, 'Cofounder · Hack Club');
  assert.deepEqual(review.cards.map((c) => [c.cardId, c.kept, c.missing]), [['K:ABPerson', true, false], ['M:ABPerson', false, false], ['G:ABPerson', false, true]]);
  assert.deepEqual(review.cards[1].points.map((p) => [p.kind, p.label, p.value]), [['email', 'home', 'ADA@example.test'], ['phone', 'mobile', '(802) 555-0100']]);
  assert.equal(review.deletedCount, 2);
  assert.deepEqual(review.destructive, ['2 cards deleted after the merge']);
  assert.match(review.warning, /no longer in the synced address book/);
  assert.deepEqual(review.changes, [{ field: 'family_name', label: 'Last name', before: '', after: 'Lovelace', kind: 'changed' }]);
  // the proposed work email already sits on the merged card as a home email (case-insensitively), so the row says so
  assert.equal(appleContactPointExists(review.points[0], review.cards), true);
  assert.equal(appleContactPointExists({ kind: 'email', label: '', value: 'someone-else@example.test' }, review.cards), false);
  assert.equal(appleContactPointExists({ kind: 'phone', label: '', value: '+1 802-555-0100' }, review.cards), true);
});

test('an apple merge shows what each card shares with the kept card and why the merge will stop', () => {
  const mutation = appleMutation('apple_contacts.merge_contacts',
    { keep_card_id: 'K:ABPerson', merge_card_ids: ['M:ABPerson'] },
    {
      action: 'merge', keep_card_id: 'K:ABPerson', merge_card_ids: ['M:ABPerson'],
      cards: [
        { card_id: 'K:ABPerson', display_name: 'Test Person', emails: [{ value: 'test.person@example.com' }] },
        { card_id: 'M:ABPerson', display_name: 'Test Persona', emails: [{ value: 'test.person@example.com' }], addresses: ['1 Example St, Testville'], has_photo: true },
      ],
      merge_check: { ok: false, problems: ['deleting card M:ABPerson would lose its 1 address and photo'], cards: [
        { card_id: 'M:ABPerson', shared_emails: ['test.person@example.com'], shared_phones: [], conflicts: [{ label: 'last name', kept: 'Person', other: 'Persona' }] },
      ] },
    });
  const review = appleContactsReview(mutation);
  assert.deepEqual(review.mergeProblems, ['deleting card M:ABPerson would lose its 1 address and photo']);
  const merged = review.cards.find((card) => !card.kept);
  assert.deepEqual(merged.shared, ['email test.person@example.com']);
  assert.deepEqual(merged.conflicts, ['last name Persona (the kept card has Person)']);
  assert.deepEqual(merged.addresses, ['1 Example St, Testville']);
  assert.equal(merged.hasPhoto, true);
  assert.match(review.effect, /stops without deleting anything/);
});

test('an apple update shows before → after against the card today and says what is removed', () => {
  const mutation = appleMutation('apple_contacts.update_contact',
    { card_id: 'K:ABPerson', contact: { organization: 'Hack Club', job_title: 'Controller', append_note: 'seen 2026-09', phones: [{ label: 'mobile', value: '+18025550100' }] }, remove: { emails: ['old@example.test'] } },
    {
      action: 'update', card_id: 'K:ABPerson', name: '',
      contact: { organization: 'Hack Club', job_title: 'Controller', append_note: 'seen 2026-09', phones: [{ label: 'mobile', value: '+18025550100' }] },
      remove: { emails: ['old@example.test'] }, changes: ['note (appended)', 'job_title', 'organization', 'phones (added)', 'emails (removed)'],
      cards: [{ card_id: 'K:ABPerson', display_name: 'Sierra Example', organization: 'Hack Club', job_title: '', emails: [{ label: 'work', value: 'old@example.test' }], phones: [], urls: [] }],
    });
  const review = appleContactsReview(mutation);
  assert.equal(review.op, 'update');
  assert.equal(review.name, 'Sierra Example');
  assert.equal(review.role, 'Controller · Hack Club');
  assert.deepEqual(review.changes, [
    { field: 'organization', label: 'Organization', before: 'Hack Club', after: 'Hack Club', kind: 'unchanged' },
    { field: 'job_title', label: 'Title', before: '', after: 'Controller', kind: 'changed' },
  ]);
  assert.equal(review.appendNote, 'seen 2026-09');
  assert.deepEqual(review.removed, [{ kind: 'email', label: '', value: 'old@example.test' }]);
  assert.deepEqual(review.destructive, ['1 value removed from the card']);
  assert.equal(review.warning, '');
  assert.equal(review.deletedCount, 0);
});

test('an apple create reads from the proposed contact alone and the batch verb follows the operations', () => {
  const create = appleMutation('apple_contacts.create_contact',
    { contact: { given_name: 'Ada', family_name: 'Lovelace', organization: 'Hack Club', emails: [{ label: 'work', value: 'ada@example.test' }], note: 'why she is here' } },
    { action: 'create', name: 'Ada Lovelace', contact: { given_name: 'Ada', family_name: 'Lovelace', organization: 'Hack Club', emails: [{ label: 'work', value: 'ada@example.test' }], note: 'why she is here' }, changes: ['emails (added)', 'family_name', 'given_name', 'note (replaced)', 'organization'] });
  const review = appleContactsReview(create);
  assert.equal(review.op, 'create');
  assert.equal(review.name, 'Ada Lovelace');
  assert.equal(review.note, 'why she is here');
  assert.deepEqual(review.destructive, []);
  assert.deepEqual(review.changes, []);
  assert.deepEqual(review.points, [{ kind: 'email', label: 'work', value: 'ada@example.test' }]);
  assert.equal(appleContactsBatchSummary([create, { ...create, id: 'b' }]).verb, 'Create');
  assert.equal(appleContactsBatchSummary([create, appleMutation('apple_contacts.merge_contacts', { keep_card_id: 'K', merge_card_ids: ['M'] }, { action: 'merge' })]).verb, 'Approve');
  assert.equal(appleContactsBatchSummary([{ ...create, status: 'removed' }]).running, 0);
});

// --- gmail.send_email editing ------------------------------------------------

function sendEmailMutation(overrides = {}) {
  return {
    id: 'mut-email',
    provider: 'gmail',
    operation: 'gmail.send_email',
    account: 'zach@example.test',
    status: 'pending_review',
    payload: { delivery_mode: 'send', message: { to: ['vendor@example.test'], subject: 'Re: quote', body_text: 'Sounds good.' } },
    preview: {},
    email: {
      delivery_mode: 'send',
      has_variants: true,
      message: { to: ['vendor@example.test'], cc: [], bcc: [], subject: 'Re: quote', editor_text: 'Sounds good.', editor_html: '<div>Sounds good.</div>', signature_html: '<div class="gmail_signature"><b>Zach</b></div>', signature_text: 'Zach', quoted_html: '<div class="gmail_quote">On Mon, they wrote:<br>hi</div>', quoted_text: 'On Mon, they wrote:\nhi', reply_to_thread_id: 't-9', in_reply_to: '<m1@example.test>', references: ['<m0@example.test>', '<m1@example.test>'] },
      variants: [
        { id: 'variant-1', title: 'Direct', selected: false, from: 'Ada Example <sender@example.test>', to: ['vendor@example.test'], cc: [], bcc: [], subject: 'Re: quote', editor_text: 'Sounds good.', editor_html: '<div>Sounds good.</div>', signature_html: '', signature_text: '', quoted_html: '', quoted_text: '', reply_to_thread_id: 't-9', in_reply_to: '', references: [] },
        { id: 'variant-2', title: 'Softer', selected: true, from: 'Ada Example <sender@example.test>', to: ['vendor@example.test'], cc: ['boss@example.test'], bcc: [], subject: 'Re: quote', editor_text: 'Maybe.', editor_html: '<div>Maybe.</div>', signature_html: '<div class="gmail_signature"><b>Zach</b></div>', signature_text: 'Zach', quoted_html: '<div class="gmail_quote">older</div>', quoted_text: 'older', reply_to_thread_id: 't-9', in_reply_to: '<m1@example.test>', references: ['<m1@example.test>'] },
      ],
      reply_threads: [
        { thread_id: 't-9', subject: 'quote', messages: [{ message_id: 'm1', from_address: 'vendor@example.test', from_name: 'Vendor', to_addresses: ['zach@example.test'], internal_date: '2026-08-30T15:00:00Z', body_text: 'hi there' }] },
      ],
    },
    ...overrides,
  };
}

test('a send_email mutation becomes an editable composer: variants, the selected one marked, parts as text', () => {
  const mutation = sendEmailMutation();
  assert.equal(isGmailSendEmailMutation(mutation), true);
  assert.equal(isGmailSendEmailMutation({ provider: 'gmail', operation: 'gmail.archive_threads' }), false);
  const review = gmailEmailReview(mutation);
  assert.equal(review.deliveryMode, 'send');
  assert.equal(review.variants[0].from, 'Ada Example <sender@example.test>');
  assert.deepEqual(
    gmailEmailEditFields(review.variants[0], { to: '"Doe, Jane" <jane@example.test>, Ada Example <ada@example.test>', cc: '', bcc: '', subject: 'Re: quote', editorHTML: '<p>Hi</p>', bodyEdited: true }, 'send')['message.to'],
    ['"Doe, Jane" <jane@example.test>', 'Ada Example <ada@example.test>'],
  );
  assert.equal(review.hasVariants, true);
  assert.deepEqual(review.variants.map((variant) => variant.id), ['variant-1', 'variant-2']);
  assert.equal(review.selectedVariantId, 'variant-2');
  const softer = review.variants[1];
  assert.equal(softer.title, 'Softer');
  assert.equal(softer.editorHTML, '<div>Maybe.</div>');
  // The body is edited as HTML; the server's legacy editor_text is for old builds only.
  assert.equal('editorText' in softer, false);
  assert.equal(softer.signatureText, 'Zach');
  assert.equal(softer.quotedText, 'older');
  assert.deepEqual(softer.cc, ['boss@example.test']);
  assert.equal(softer.replyToThreadId, 't-9');
  assert.equal(review.replyThreads.length, 1);
  assert.equal(review.replyThreads[0].subject, 'quote');
  assert.equal(review.replyThreads[0].messages[0].senderName, 'Vendor');
  assert.equal(review.replyThreads[0].messages[0].text, 'hi there');
});

test('a forward names the original and the files that go with it; a plain email names none', () => {
  assert.equal(gmailEmailReview(sendEmailMutation()).forward, null);
  const mutation = sendEmailMutation();
  mutation.email = {
    ...mutation.email,
    forward: {
      message_id: 'orig-1', subject: 'Invoice 4831', from: 'Vendor <billing@vendor.test>',
      attachments: [{ filename: 'invoice-4831.pdf', content_type: 'application/pdf', size: 48213 }],
    },
  };
  assert.deepEqual(gmailEmailReview(mutation).forward, {
    heading: 'Forwarding \u201cInvoice 4831\u201d from Vendor <billing@vendor.test>',
    filesText: "Also sends the original's 1 attachment: invoice-4831.pdf",
    quoteLabel: 'forwarded message',
  });
});

test('a send_email mutation without variants offers its one message as the only variant', () => {
  const mutation = sendEmailMutation();
  mutation.email = { ...mutation.email, has_variants: false, variants: [] };
  const review = gmailEmailReview(mutation);
  assert.equal(review.hasVariants, false);
  assert.equal(review.variants.length, 1);
  assert.equal(review.variants[0].id, '');
  assert.equal(review.variants[0].editorHTML, '<div>Sounds good.</div>');
  assert.equal(review.selectedVariantId, '');
});

test('a send_email mutation with no server view falls back to the payload message', () => {
  const mutation = sendEmailMutation({ email: undefined });
  const review = gmailEmailReview(mutation);
  assert.equal(review.variants.length, 1);
  assert.equal(review.variants[0].editorHTML, '<div>Sounds good.</div>');
  assert.deepEqual(review.variants[0].to, ['vendor@example.test']);
});

test('the edited rich HTML is assembled into the body the server splits again: editor, signature, quote', () => {
  const body = assembleEmailBody({
    editorHTML: '<p>Hi there,</p><ol><li><strong>First:</strong> See <a href="https://example.org">https://example.org</a></li><li>Second</li></ol><p>Thanks</p>',
    signatureHTML: '<div class="gmail_signature"><b>Zach</b></div>',
    signatureText: 'Zach',
    quotedHTML: '<div class="gmail_quote">older</div>',
    quotedText: '> older',
  });
  assert.equal(
    body.body_html,
    '<p>Hi there,</p><ol><li><strong>First:</strong> See <a href="https://example.org">https://example.org</a></li><li>Second</li></ol><p>Thanks</p><div><br></div><div class="gmail_signature"><b>Zach</b></div><div><br></div><div class="gmail_quote">older</div>',
  );
  assert.equal(body.body_text, 'Hi there,\n\n1. First: See https://example.org\n2. Second\n\nThanks\n\nZach\n\n> older\n');
  const bare = assembleEmailBody({ editorHTML: '<p>Just this.</p>', signatureHTML: '', signatureText: '', quotedHTML: '', quotedText: '' });
  assert.equal(bare.body_html, '<p>Just this.</p>');
  assert.equal(bare.body_text, 'Just this.\n');
});

test('an email edit names only what changed, by path, as the web composer does', () => {
  const softer = gmailEmailReview(sendEmailMutation()).variants[1];
  const shown = gmailEmailEditsFor(softer);
  assert.deepEqual(
    gmailEmailEditFields(softer, { to: 'a@example.test, b@example.test\nc@example.test', cc: '', bcc: ' d@example.test ', subject: '  Re: price  ', editorHTML: '<p>Maybe <strong>not</strong>.</p>', bodyEdited: true }, 'draft'),
    {
      delivery_mode: 'draft',
      selected_variant_id: 'variant-2',
      'message.to': ['a@example.test', 'b@example.test', 'c@example.test'],
      'message.cc': [],
      'message.bcc': ['d@example.test'],
      'message.subject': 'Re: price',
      'message.body_html': '<p>Maybe <strong>not</strong>.</p><div><br></div><div class="gmail_signature"><b>Zach</b></div><div><br></div><div class="gmail_quote">older</div>',
      'message.body_text': 'Maybe not.\n\nZach\n\nolder\n',
      editor_format: 'html',
      body_edited: true,
    },
  );
  // The body, the thread and the files stay the server's when only the subject changed.
  assert.deepEqual(gmailEmailEditFields(softer, { ...shown, subject: 'New subject' }, 'send'),
    { delivery_mode: 'send', selected_variant_id: 'variant-2', 'message.subject': 'New subject' });
  // An email with one version has no version to name.
  const only = sendEmailMutation();
  only.email = { ...only.email, has_variants: false, variants: [] };
  const variant = gmailEmailReview(only).variants[0];
  assert.deepEqual(gmailEmailEditFields(variant, gmailEmailEditsFor(variant), 'draft'), { delivery_mode: 'draft' });
});

test('a row kept under a newer header is still edited at the revision it was read at', () => {
  const loaded = mergeMutationPage(pagedArchiveRequest(0, 50, 120, { revision: 3 }), pagedArchiveRequest(50, 50, 120, { revision: 3 }));
  assert.equal(shownRevision(loaded, 'm0'), 3);
  assert.equal(shownRevision(loaded, 'm60'), 3);
  // Someone else changed the request, and only the first page was read again.
  const fresh = mergeMutationPage(loaded, pagedArchiveRequest(0, 50, 120, { revision: 5 }));
  assert.equal(shownRevision(fresh, 'm0'), 5);
  assert.equal(shownRevision(fresh, 'm60'), 3);
  // Or a later page was read after the change: what was on screen is the older one.
  const later = mergeMutationPage(loaded, pagedArchiveRequest(100, 20, 120, { revision: 5 }));
  assert.equal(shownRevision(later, 'm0'), 3);
  assert.equal(shownRevision(later, 'm110'), 5);
  // Reading a row again brings it up to date.
  assert.equal(shownRevision(mergeMutationPage(fresh, pagedArchiveRequest(50, 50, 120, { revision: 5 })), 'm60'), 5);
});

test('the phone follows its own changes to a request, and never takes over another one', () => {
  const request = pagedArchiveRequest(0, 3, 3, { revision: 4 });
  assert.equal(shownRevision(withOwnChange(request), 'm0'), 5);
  const saved = (revision) => withSavedEdit(request, { mutation: { ...request.mutations[1], title: 'Edited' }, revision });
  assert.equal(saved(5).mutations[1].title, 'Edited');
  assert.equal(saved(5).mutations[0], request.mutations[0]);
  assert.equal(saved(5).revision, 5);
  assert.equal(saved(4).revision, 4, 'an edit that changed nothing raises nothing');
  assert.equal(saved(6).revision, 5, 'the other step is someone else\u2019s');
});

test('requestLifecycle reports an agent withdrawal with its reason and replacement', () => {
  const life = requestLifecycle({ status: 'withdrawn', withdrawn_by: 'codex', error: 'sent by hand', superseded_by: 'req_2', replaces: '', withdrawn_at: '2026-09-24T10:00:00Z' });
  assert.deepEqual(life, { withdrawn: { by: 'codex', reason: 'sent by hand', at: '2026-09-24T10:00:00Z' }, supersededBy: 'req_2', replaces: '' });
  assert.equal(requestLifecycle({ status: 'pending_review', error: 'x' }).withdrawn, null);
  assert.equal(requestLifecycle({ status: 'withdrawn' }).withdrawn.by, 'an agent');
  assert.equal(requestLifecycleNote({ status: 'withdrawn', withdrawn_by: 'codex', error: 'sent by hand' }), 'Withdrawn by codex: sent by hand');
  assert.equal(requestLifecycleNote({ status: 'withdrawn' }), 'Withdrawn by an agent.');
  assert.equal(requestLifecycleNote({ status: 'rejected', error: 'no' }), '');
});

test('a Slack send is reviewed as a message to a named recipient, with its thread and warnings', () => {
  const mutation = {
    id: 'mut-send', provider: 'slack', operation: 'slack.send_message', account: 'zrl', status: 'pending_review',
    payload: { conversation_id: 'C1', user_id: '', text: 'Deploy is fixed.', thread_ts: '1593473600.000300', reply_broadcast: true },
    preview: { slack_message: {
      conversation_id: 'C1', thread_ts: '1593473600.000300', delivery: 'thread_reply', reply_broadcast: true, text: 'Draft.',
      team_id: 'T1', conversation_type: 'public_channel', conversation_name: 'ops', recipient_label: '#ops',
      conversation_found: true, thread_found: true, is_member: false,
      warnings: ['You are not a member of this channel; Slack will reject the post (not_in_channel).'],
      messages: [
        { message_ts: '1593473600.000300', user_id: 'UMARCUS', actor_name: 'Marcus', text: 'Can someone look?', is_thread_parent: true, open: { url: 'https://example.slack.com/archives/C1/p1593473600000300', app_url: 'slack://channel?team=T1&id=C1' } },
        { message_ts: '1593473660.000400', user_id: 'UME', actor_name: 'Zach', is_from_me: true, text: 'Looking.' },
      ],
      open: { url: 'https://example.slack.com/archives/C1/p1593473600000300' },
    } },
  };
  assert.equal(isSlackSendMessageMutation(mutation), true);
  assert.equal(isSlackMarkReadMutation(mutation), false);
  const review = slackSendMessageReview(mutation);
  assert.equal(review.heading, 'Reply in Slack thread');
  assert.equal(review.deliveryLabel, 'Thread reply');
  assert.equal(review.recipientLabel, '#ops');
  assert.equal(review.text, 'Deploy is fixed.');
  assert.equal(review.replyBroadcast, true);
  assert.equal(review.verified, true);
  assert.equal(review.warnings.length, 1);
  assert.equal(review.contextLabel, 'The thread');
  assert.equal(review.messages[0].isThreadParent, true);
  assert.equal(review.messages[0].open.app_url, 'slack://channel?team=T1&id=C1');
  assert.equal(review.messages[1].actorName, 'You');
  assert.equal(review.sent, null);
});

test('a Slack DM names the person, and an unresolved send warns instead of looking verified', () => {
  const dm = slackSendMessageReview({
    provider: 'slack', operation: 'slack.send_message', account: 'zrl',
    payload: { conversation_id: '', user_id: 'UMARCUS', text: 'Hi.' },
    preview: { slack_message: { user_id: 'UMARCUS', delivery: 'dm', team_id: 'T1', conversation_type: 'im', recipient_label: 'Marcus', recipient_found: true, resolved_conversation_id: 'D1', avatar_url: 'https://avatars.example.test/m.png', warnings: [] } },
    result: { message_ts: '1700000000.000100', already_sent: true },
  });
  assert.equal(dm.heading, 'Send Slack DM');
  assert.equal(dm.recipientLabel, 'Marcus');
  assert.equal(dm.conversationId, 'D1');
  assert.equal(dm.avatarUrl, 'https://avatars.example.test/m.png');
  assert.deepEqual(dm.sent, { messageTs: '1700000000.000100', alreadySent: true });
  const unresolved = slackSendMessageReview({ provider: 'slack', operation: 'slack.send_message', account: 'zrl', payload: { conversation_id: 'C9', text: 'hi' }, preview: {} });
  assert.equal(unresolved.resolved, false);
  assert.equal(unresolved.verified, false);
  assert.equal(unresolved.recipientLabel, 'C9');
  assert.match(unresolved.warnings[0], /not checked against the warehouse/);
});

test('email review exposes attachments without losing them on a body edit', () => {
  const attachment = { filename: 'hello.txt', content_type: 'text/plain', data_base64: 'aGVsbG8=' };
  const review = gmailEmailReview({ provider: 'gmail', operation: 'gmail.send_email',
    email: { message: { to: ['a@example.test'], subject: 'Files', body_text: 'Attached', attachments: [attachment] } } });
  assert.deepEqual(review.variants[0].attachments, [attachment]);
  const { data_base64: _, ...named } = attachment;
  const lean = gmailEmailReview({ provider: 'gmail', operation: 'gmail.send_email', email: { message: { attachments: [{ ...named, size_bytes: 5 }] } } });
  assert.deepEqual(lean.variants[0].attachments, [{ ...named, size_bytes: 5 }]);
  const fields = gmailEmailEditFields(review.variants[0], { to: 'a@example.test', cc: '', bcc: '', subject: 'Edited', editorHTML: '<p>Edited</p>', bodyEdited: true }, 'draft');
  // Omit attachment edits on mobile: the server preserves the selected variant's bytes.
  assert.equal(Object.hasOwn(fields, 'message.attachments'), false);
});

// --- the decision a request asks for -----------------------------------------

function emailRequest(mutationOverrides = {}, requestOverrides = {}) {
  const mutation = sendEmailMutation(mutationOverrides);
  mutation.email = { ...mutation.email, has_variants: false, variants: [] };
  return { id: 'req-email', status: 'pending_review', title: 'Reply to vendor', mutation_count: 1, mutations: [mutation], ...requestOverrides };
}

test('one email is decided as Send / Don\u2019t send, and the note left to undo names who it went to', () => {
  const decision = requestDecision(emailRequest());
  assert.equal(decision.approveLabel, 'Send');
  assert.equal(decision.denyLabel, 'Don\u2019t send');
  assert.equal(decision.doneLabel, 'Sent to vendor@example.test');
  assert.equal(decision.deniedLabel, 'Not sent');
  assert.equal(decision.running, 1);
});

test('an email the reviewer set to draft is decided as a draft', () => {
  const request = emailRequest();
  request.mutations[0].email = { ...request.mutations[0].email, delivery_mode: 'draft' };
  const decision = requestDecision(request);
  assert.equal(decision.approveLabel, 'Save draft');
  assert.equal(decision.doneLabel, 'Draft for vendor@example.test saved');
});

test('several emails count, and an email dropped from the request is not counted', () => {
  const request = emailRequest();
  const second = { ...sendEmailMutation(), id: 'mut-email-2' };
  second.email = { ...second.email, has_variants: false, variants: [], message: { ...second.email.message, to: ['other@example.test'] } };
  const dropped = { ...sendEmailMutation(), id: 'mut-email-3', status: 'rejected' };
  request.mutations.push(second, dropped);
  const decision = requestDecision(request);
  assert.equal(decision.running, 2);
  assert.equal(decision.approveLabel, 'Send 2');
  assert.equal(decision.denyLabel, 'Deny all');
  assert.equal(decision.doneLabel, '2 sent to vendor@example.test, other@example.test');
});

test('one archived thread is Archive / Keep; a batch keeps its count', () => {
  const thread = { thread_id: 'thread-1', subject: 'Dinner', latest_from_name: 'Pat', latest_at: '2026-08-30T16:00:00Z', messages: [] };
  const one = requestDecision({ id: 'r', status: 'pending_review', mutation_count: 1, mutations: [archiveMutation('m1', thread)] });
  assert.equal(one.approveLabel, 'Archive');
  assert.equal(one.denyLabel, 'Keep in inbox');
  assert.equal(one.doneLabel, 'Archived');
  assert.equal(one.deniedLabel, 'Kept in inbox');
  const many = requestDecision({ id: 'r', status: 'pending_review', mutation_count: 2, mutations: [archiveMutation('m1', thread), archiveMutation('m2', { ...thread, thread_id: 'thread-2' })] });
  assert.equal(many.approveLabel, 'Archive 2');
  assert.equal(many.denyLabel, 'Deny all');
  assert.equal(many.doneLabel, 'Archived 2 threads');
});

test('a Slack message names its recipient', () => {
  const mutation = { id: 'm', status: 'pending_review', provider: 'slack', operation: 'slack.send_message', account: 'zrl', payload: { conversation_id: 'C1', text: 'Deploy is fixed.' }, preview: { slack_message: { recipient_label: '#ops', delivery: 'conversation', recipient_found: true } } };
  const decision = requestDecision({ id: 'r', status: 'pending_review', mutation_count: 1, mutations: [mutation] });
  assert.equal(decision.approveLabel, 'Send');
  assert.equal(decision.doneLabel, 'Sent to #ops');
});

test('anything else falls back to Approve, and a header-only copy counts from mutation_count', () => {
  const one = requestDecision({ id: 'r', status: 'pending_review', mutation_count: 1, mutations: [{ id: 'm', status: 'pending_review', provider: 'x', operation: 'x.do', title: 'Do the thing' }] });
  assert.equal(one.approveLabel, 'Approve');
  assert.equal(one.denyLabel, 'Deny');
  assert.equal(one.doneLabel, 'Approved');
  assert.equal(one.deniedLabel, 'Denied');
  const partial = requestDecision({ id: 'r', status: 'pending_review', mutation_count: 4, partial: true });
  assert.equal(partial.running, 4);
  assert.equal(partial.approveLabel, 'Approve 4');
  assert.equal(partial.doneLabel, '4 approved');
});

test('a contact batch names how many contacts it changed', () => {
  const create = (id) => ({ ...contactMutation({ op: 'create_contact', person: { names: [{ givenName: 'A' }] } }), id });
  const decision = requestDecision({ id: 'r', status: 'pending_review', mutation_count: 2, mutations: [create('a'), create('b')] });
  assert.equal(decision.approveLabel, 'Create 2');
  assert.equal(decision.doneLabel, 'Created 2 contacts');
});

test('a request is labelled by what it does, not as a mutation', () => {
  assert.equal(requestKindLabel(emailRequest().mutations), 'Email reply');
  const fresh = emailRequest().mutations;
  fresh[0].email.message = { ...fresh[0].email.message, reply_to_thread_id: '', in_reply_to: '' };
  fresh[0].email.reply_threads = [];
  assert.equal(requestKindLabel(fresh), 'New email');
  const draft = emailRequest().mutations;
  draft[0].email = { ...draft[0].email, delivery_mode: 'draft' };
  assert.equal(requestKindLabel(draft), 'Draft reply');
  assert.equal(requestKindLabel([{ provider: 'slack', operation: 'slack.send_message' }]), 'Slack message');
  assert.equal(requestKindLabel([{ provider: 'google_calendar', operation: 'calendar.create_event' }]), 'Calendar event');
  assert.equal(requestKindLabel([]), 'Request');
});

test('a finished request is titled in words', () => {
  assert.equal(requestStatusTitle('pending_review'), 'Review');
  assert.equal(requestStatusTitle('approved'), 'Approved');
  assert.equal(requestStatusTitle('rejected'), 'Denied');
  assert.equal(requestStatusTitle('executing'), 'Running');
  assert.equal(requestStatusTitle('executed'), 'Done');
  assert.equal(requestStatusTitle('withdrawn'), 'Withdrawn');
});

test('a signature folds to its first real line', () => {
  assert.equal(emailSignatureSummary('--\nZach Latta\nFounder + Executive Director, Hack Club'), 'Zach Latta');
  assert.equal(emailSignatureSummary('-- \n\n  Zach  '), 'Zach');
  assert.equal(emailSignatureSummary(''), '');
});

// --- paragraphs --------------------------------------------------------------
//
// On 2026-09-29 two replies edited on the phone went out as one run-on block:
// the editor text had lost its blank lines, and the rebuild joined every line
// with <br> inside one <div>. These mirror the Go tests of the same names.

test('text is written the way Gmail\u2019s composer writes it', () => {
  assert.equal(emailPlainTextToHTML('Hey Sam,\n\nI hope the sample week went well & on time.\n\nBest,\nZach'),
    '<div>Hey Sam,</div><div><br></div><div>I hope the sample week went well &amp; on time.</div><div><br></div><div>Best,</div><div>Zach</div>');
  assert.equal(emailPlainTextToHTML('\n\nOne\n\n\nTwo\n\n'), '<div>One</div><div><br></div><div><br></div><div>Two</div>');
  assert.equal(emailPlainTextToHTML('  '), '<div><br></div>');
});

test('the editor text keeps the paragraphs of every body shape', () => {
  const cases = [
    ['<div dir="ltr"><div>Hey Sam,<br></div><div><br></div><div>I hope the sample week went well.</div><div><br></div><div>Zach</div></div>', 'Hey Sam,\n\nI hope the sample week went well.\n\nZach'],
    ['<p>Hey Sam,</p><p>Awesome, that sounds great.</p><p>Best,<br>Zach</p>', 'Hey Sam,\n\nAwesome, that sounds great.\n\nBest,\nZach'],
    ['<div>A<br>B</div><div><br></div><div>C</div>', 'A\nB\n\nC'],
    ['<p>It&#x27;s\n  fine</p>\n<p>ok &amp; done</p>', "It's fine\n\nok & done"],
    ['<div>Intro<div>Inner</div></div>', 'Intro\nInner'],
    ['', ''],
  ];
  for (const [html, want] of cases) assert.equal(htmlEmailText(html), want, html);
  for (const text of ['Hey,\n\nPara one.\nSame para.\n\nBest,\nZach', 'One line', 'A\n\n\nB']) {
    assert.equal(htmlEmailText(emailPlainTextToHTML(text)), text);
  }
});

test('a body with no server editor text is edited as its server editor HTML', () => {
  const review = gmailEmailReview({ provider: 'gmail', operation: 'gmail.send_email',
    email: { message: { to: ['a@example.test'], subject: 's', editor_html: '<p>One.</p><p>Two.</p>' } } });
  assert.equal(review.variants[0].editorHTML, '<p>One.</p><p>Two.</p>');
});

// --- saving on the way to sending --------------------------------------------

test('with edits on screen the primary button saves them on the way', () => {
  const one = requestDecision(emailRequest());
  assert.equal(pendingApproveLabel(one, { count: 0, draft: false }), 'Send');
  assert.equal(pendingApproveLabel(one, { count: 1, draft: false }), 'Save & send');
  assert.equal(pendingApproveLabel(one, { count: 1, draft: true }), 'Save draft');
  const generic = requestDecision({ id: 'r', status: 'pending_review', mutation_count: 3, partial: true });
  assert.equal(pendingApproveLabel(generic, { count: 1, draft: false }), 'Save & approve 3');
});

// --- the message being replied to ----------------------------------------------

test('the quoted history under an incoming message folds away', () => {
  const text = 'Hi Zach, here is the sample note.\n\nThanks,\n- Jordan\n\nOn Sat, Oct 3, 2026 at 9:00 AM Jordan Example\n<jordan@example.test> wrote:\n\n> Hi Casey,\n> older';
  const split = splitIncomingEmailText(text);
  assert.equal(split.body, 'Hi Zach, here is the sample note.\n\nThanks,\n- Jordan');
  assert.match(split.quoted, /^On Sat, Oct 3/);
  const oneLine = splitIncomingEmailText('Sure!\n\nOn Mon, Sep 28, 2026 at 6:00 PM Zach <z@example.test> wrote:\n> hi');
  assert.equal(oneLine.body, 'Sure!');
  const bare = splitIncomingEmailText('Just a note.\n> a quoted line\n> another');
  assert.equal(bare.body, 'Just a note.');
  assert.equal(bare.quoted, '> a quoted line\n> another');
  assert.deepEqual(splitIncomingEmailText('Nothing quoted here.'), { body: 'Nothing quoted here.', quoted: '' });
});

test('a forwarded message stays in the body; only its quoted history folds', () => {
  const text = 'FYI\n\n---------- Forwarded message ---------\nFrom: Pat <pat@example.test>\n\nThe real question.\n\nOn Fri, Sep 25, 2026 at 1:00 PM Sam <s@example.test> wrote:\n> earlier';
  const split = splitIncomingEmailText(text);
  assert.match(split.body, /Forwarded message/);
  assert.match(split.body, /The real question\./);
  assert.match(split.quoted, /^On Fri/);
});

test('a phone number Gmail turned into a tel link reads as the number', () => {
  const split = splitIncomingEmailText('Pat Doe\n6175550123 <(617)%20555-0123>');
  assert.equal(split.body, 'Pat Doe\n6175550123');
});

// --- paging -------------------------------------------------------------------

function pagedArchiveRequest(from, count, total, extra = {}) {
  const thread = (i) => ({ thread_id: `thread-${i}`, subject: `Subject ${i}`, latest_from_name: 'Pat', latest_at: '2026-08-30T16:00:00Z', messages: [] });
  const mutations = Array.from({ length: count }, (_, i) => archiveMutation(`m${from + i}`, thread(from + i)));
  const next = from + count < total ? from + count : null;
  return {
    id: 'r', status: 'pending_review', mutation_count: total, pending_mutation_count: total,
    mutations, mutations_page: { offset: from, limit: 50, total, next_offset: next }, ...extra,
  };
}

test('the next page appends, and the merged request says where to read from next', () => {
  const merged = mergeMutationPage(pagedArchiveRequest(0, 50, 120), pagedArchiveRequest(50, 50, 120));
  assert.equal(merged.mutations.length, 100);
  assert.equal(merged.mutations[50].id, 'm50');
  assert.deepEqual(merged.mutations_page, { offset: 0, limit: 100, total: 120, next_offset: 100 });
  const done = mergeMutationPage(merged, pagedArchiveRequest(100, 20, 120));
  assert.equal(done.mutations.length, 120);
  assert.equal(done.mutations_page.next_offset, null);
});

test('a refreshed first page updates the header and its rows without dropping later pages', () => {
  const loaded = mergeMutationPage(pagedArchiveRequest(0, 50, 120), pagedArchiveRequest(50, 50, 120));
  const fresh = pagedArchiveRequest(0, 50, 120, { pending_mutation_count: 118, revision: 3 });
  fresh.mutations[0] = { ...fresh.mutations[0], status: 'rejected' };
  const merged = mergeMutationPage(loaded, fresh);
  assert.equal(merged.mutations.length, 100);
  assert.equal(merged.mutations[0].status, 'rejected');
  assert.equal(merged.pending_mutation_count, 118);
  assert.equal(merged.revision, 3);
  assert.equal(merged.mutations_page.next_offset, 100);
});

test('a page of another request, or onto a header-only copy, is taken as is', () => {
  const page = pagedArchiveRequest(0, 50, 120);
  assert.equal(mergeMutationPage({ ...page, id: 'other' }, page), page);
  const header = { id: 'r', status: 'pending_review', mutation_count: 120, partial: true };
  assert.equal(mergeMutationPage(header, page).mutations.length, 50);
  assert.equal(mergeMutationPage(header, page).partial, undefined);
});

test('a dropped thread changes status in place and keeps its enriched preview', () => {
  const request = pagedArchiveRequest(0, 3, 3);
  const before = request.mutations[1];
  const after = withMutationStatus(request, { id: 'm1', status: 'rejected', revision: 2, preview: {} });
  assert.equal(after.mutations[1].status, 'rejected');
  assert.equal(after.mutations[1].revision, 2);
  assert.deepEqual(after.mutations[1].preview, before.preview);
  assert.equal(request.mutations[1].status, 'pending_review');
});

test('a request read a page at a time is labelled by the whole request, not the page', () => {
  const request = pagedArchiveRequest(0, 50, 1053, { pending_mutation_count: 1050 });
  const decision = requestDecision(request);
  assert.equal(decision.running, 1050);
  assert.equal(decision.approveLabel, 'Archive 1050');
  assert.equal(decision.doneLabel, 'Archived 1050 threads');
  const summary = gmailRequestSummary(request, gmailThreadReviews(request.mutations));
  assert.equal(summary.threadCount, 1050);
  assert.equal(summary.keptCount, 3);
  // Read whole, the page's own count still stands.
  const whole = pagedArchiveRequest(0, 2, 2);
  assert.equal(gmailRequestSummary(whole, gmailThreadReviews(whole.mutations)).threadCount, 2);
});

test('each message carries its HTML part and a one-line preview that is never source', () => {
  const [review] = gmailThreadReviews([archiveMutation('mut-h', {
    thread_id: 'thread-h',
    subject: 'Hotel message',
    latest_from_name: 'Reservations',
    latest_at: '2026-10-10T18:54:00Z',
    messages: [{
      message_id: 'h1', from_address: 'reservations@example.test', internal_date: '2026-10-10T18:54:00Z',
      snippet: 'Booking Identifier: 1234',
      preview_text: 'Booking Identifier: 1234 | |',
      body_text: '<!DOCTYPE html><html><head><style>body{margin:0}</style></head><body>Booking</body></html>',
      body_html: '<html><body><p>Booking</p></body></html>',
    }],
  })]);
  const [message] = review.messages;
  assert.equal(message.bodyHtml, '<html><body><p>Booking</p></body></html>');
  assert.equal(message.hasFullBody, true);
  // The collapsed message line reads the snippet, not the first 100 characters
  // of a DOCTYPE.
  assert.equal(message.preview, 'Booking Identifier: 1234');
});

test('a thread in the batch toggles between archive and keep in one tap, and back', () => {
  const live = gmailThreadReviews([archiveMutation('mut-t', { thread_id: 't1', subject: 'S', messages: [] })])[0];
  assert.deepEqual(gmailThreadToggle(live, true), {
    state: 'included', label: 'Archive', accessibilityLabel: 'Will archive. Tap to keep in inbox.', confirm: null,
  });
  const kept = gmailThreadReviews([{ ...archiveMutation('mut-t', { thread_id: 't1', subject: 'S', messages: [] }), status: 'rejected', error: 'removed during review' }])[0];
  assert.deepEqual(gmailThreadToggle(kept, true), {
    state: 'kept', label: 'Keep in inbox', accessibilityLabel: 'Kept in inbox. Tap to archive with the rest.', confirm: null,
  });
  // A thread denied some other way, or a request already decided, is a label
  // and not a control.
  const denied = gmailThreadReviews([{ ...archiveMutation('mut-t', { thread_id: 't1', subject: 'S', messages: [] }), status: 'rejected', error: 'upstream refused' }])[0];
  assert.equal(gmailThreadToggle(denied, true).state, 'static');
  assert.equal(gmailThreadToggle(live, false).state, 'static');
  // One mutation archiving several threads keeps all of them, so it says so first.
  const pair = gmailThreadReviews([{ ...archiveMutation('mut-p', { thread_id: 'a', messages: [] }), payload: { thread_ids: ['a', 'b'] } }])[0];
  assert.equal(gmailThreadToggle(pair, true).confirm, 'Keep 2 threads in the inbox? They archive together in this request.');
});

test('keeping a thread lowers the count the approve button names, and restoring raises it', () => {
  const request = pagedArchiveRequest(0, 3, 3);
  assert.equal(requestDecision(request).approveLabel, 'Archive 3');
  const kept = withMutationStatus(request, { id: 'm1', status: 'rejected', error: 'removed during review' });
  assert.equal(kept.pending_mutation_count, 2);
  assert.equal(kept.mutations[1].error, 'removed during review');
  assert.equal(requestDecision(kept).approveLabel, 'Archive 2');
  const restored = withMutationStatus(kept, { id: 'm1', status: 'pending_review', error: '' });
  assert.equal(restored.pending_mutation_count, 3);
  assert.equal(requestDecision(restored).approveLabel, 'Archive 3');
  // Re-applying what is already held changes nothing.
  assert.equal(withMutationStatus(restored, { id: 'm1', status: 'pending_review' }).pending_mutation_count, 3);
});

test('a kept thread stays in place under All, so the same tap can put it back', () => {
  const reviews = gmailThreadReviews([
    archiveMutation('m-a', { thread_id: 'a', subject: 'Alpha', latest_from_name: 'Pat', latest_at: '2026-10-10T10:00:00Z', labels: ['Unread'], messages: [] }),
    { ...archiveMutation('m-b', { thread_id: 'b', subject: 'Beta', latest_from_name: 'Lee', latest_at: '2026-10-10T09:00:00Z', labels: ['Unread'], messages: [] }), status: 'rejected', error: 'removed during review' },
  ]);
  assert.deepEqual(gmailVisibleThreads(reviews, 'all', '').map((r) => r.subject), ['Alpha', 'Beta']);
  assert.deepEqual(gmailVisibleThreads(reviews, 'kept', '').map((r) => r.subject), ['Beta']);
  assert.deepEqual(gmailVisibleThreads(reviews, 'unread', '').map((r) => r.subject), ['Alpha']);
  assert.deepEqual(gmailVisibleThreads(reviews, 'all', 'lee').map((r) => r.subject), ['Beta']);
});

test('gmailSettingsReview reads a filter as its rule with an honest match preview', () => {
  const mutation = {
    provider: 'gmail', operation: 'gmail.replace_filter', status: 'pending_review', account: 'you@example.com',
    payload: { filter_id: 'F1' },
    preview: { gmail_filter: {
      kind: 'replace',
      rule: { text: 'From news@x.com → skip inbox, mark read' },
      previous_rule: { text: 'From news@x.com → skip inbox' },
      match: { status: 'approximate', thread_count: 1, message_count: 2, window_days: 90,
        examples: [{ thread_id: 't1', from_name: '', from_address: 'news@x.com', subject: 'Issue', date: '2026-10-10T00:00:00Z' }] },
      warnings: ['Broad rule'],
    } },
  };
  assert.equal(isGmailSettingsMutation(mutation), true);
  assert.equal(isGmailThreadMutation(mutation), false);
  const review = gmailSettingsReview(mutation);
  assert.equal(review.heading, 'Change Gmail filter');
  assert.equal(review.before, 'From news@x.com → skip inbox');
  assert.equal(review.after, 'From news@x.com → skip inbox, mark read');
  assert.equal(review.matchText, 'Matched ~1 thread (2 messages) in the last 90 days');
  assert.equal(review.examples[0].sender, 'news@x.com');
  assert.deepEqual(review.warnings, ['Broad rule']);
  assert.equal(requestKindLabel([mutation]), 'Gmail rules');

  const unknown = gmailSettingsReview({ provider: 'gmail', operation: 'gmail.create_filter', payload: {},
    preview: { gmail_filter: { rule: { text: 'x' }, match: { status: 'unknown' } } } });
  assert.equal(unknown.matchText, 'Match preview unknown');
  assert.match(unknown.warnings[0], /could not be checked/);
});

test('gmailSettingsReview reads label changes', () => {
  const remove = gmailSettingsReview({ provider: 'gmail', operation: 'gmail.delete_label', payload: { label: 'Old' },
    preview: { gmail_label: { current: { name: 'Old' }, message_count: 1, thread_count: 1, warnings: [] } } });
  assert.equal(remove.heading, 'Delete Gmail label "Old"');
  assert.equal(remove.labelFacts, 'On 1 message in 1 thread');
  const create = gmailSettingsReview({ provider: 'gmail', operation: 'gmail.create_label',
    payload: { name: 'pdw-test', color: { background_color: '#16a766', text_color: '#ffffff' } }, preview: { gmail_label: { warnings: [] } } });
  assert.equal(create.heading, 'New Gmail label "pdw-test"');
  assert.deepEqual(create.color, { background: '#16a766', text: '#ffffff' });
});

test('a Pixel text is reviewed as a message: the number, the person, the words that run', () => {
  const mutation = {
    id: 'm1', provider: 'android_messages', operation: 'android_messages.send_message', status: 'pending_review',
    payload: { recipient: '+13105550123', text: 'edited words' },
    preview: { text_message: {
      recipient: '+13105550123', text: 'original words', recipient_names: ['Ada Lovelace'], warnings: [], edited: true,
      recent_messages: [
        { message_at: '2026-10-24T12:00:00Z', is_from_me: false, text: 'newest' },
        { message_at: '2026-10-23T12:00:00Z', is_from_me: true, text: 'older' },
      ],
    } },
  };
  assert.equal(isTextMessageSendMutation(mutation), true);
  const review = textMessageReview(mutation);
  assert.equal(review.heading, 'Text Ada Lovelace');
  assert.equal(review.text, 'edited words');
  assert.equal(review.edited, true);
  assert.deepEqual(review.recent.map((m) => m.text), ['older', 'newest']);
  assert.equal(review.recent[1].actor, 'Ada Lovelace');
  assert.deepEqual(review.warnings, []);
  assert.equal(review.sent, null);
  assert.equal(requestKindLabel([mutation]), 'Text message');
  const decision = requestDecision({ status: 'pending_review', mutation_count: 1, mutations: [mutation] });
  assert.equal(decision.approveLabel, 'Send');
  assert.equal(decision.doneLabel, 'Sent to Ada Lovelace');
});

test('an unchecked Pixel text warns, and a sent one names its protocol', () => {
  const review = textMessageReview({ provider: 'android_messages', operation: 'android_messages.send_message', status: 'succeeded',
    payload: { recipient: '+13105550199', text: 'hi' }, preview: {}, result: { bugle_id: 7, protocol: 'rcs', state: 'delivered' } });
  assert.equal(review.warnings.length, 1);
  assert.deepEqual(review.sent, { protocol: 'RCS', alreadySent: false, state: 'delivered' });
  assert.equal(isTextMessageSendMutation({ provider: 'apple_messages', operation: 'apple_messages.send_message' }), false);
});

test('a Pixel group text is reviewed as one message to every member', () => {
  const mutation = {
    id: 'mut-group', request_id: 'req-group', provider: 'android_messages', operation: 'android_messages.send_message', status: 'pending_review',
    payload: { recipients: ['+13105550123', '+13105550199'], text: 'Meet each other' },
    preview: { text_message: {
      group: true, recipients: ['+13105550123', '+13105550199'], recipient_names: ['Ada Lovelace'],
      members: [
        { recipient: '+13105550123', recipient_name: 'Ada Lovelace', recipient_names: ['Ada Lovelace'], has_history: true },
        { recipient: '+13105550199', recipient_names: [], has_history: false },
      ],
      warnings: ['+13105550199 is not on any contact card.'],
      effect: 'Sends this text as Zach from Google Messages on his Pixel to one group conversation with every number listed.',
      recent_messages: [
        { message_at: '2026-10-10T12:00:00Z', is_from_me: false, sender: '+13105550123', text: 'newest' },
        { message_at: '2026-10-09T12:00:00Z', is_from_me: true, text: 'older' },
      ],
    } },
  };
  const review = textMessageReview(mutation);
  assert.equal(review.group, true);
  assert.equal(review.heading, 'Group text Ada Lovelace, +13105550199');
  assert.deepEqual(review.members.map((m) => [m.recipient, m.name]), [['+13105550123', 'Ada Lovelace'], ['+13105550199', '']]);
  assert.equal(review.recipient, '+13105550123, +13105550199');
  assert.equal(review.recipientName, 'Ada Lovelace, +13105550199');
  assert.deepEqual(review.recent.map((m) => m.actor), ['You', 'Ada Lovelace']);
  assert.deepEqual(review.warnings, ['+13105550199 is not on any contact card.']);
  const decision = requestDecision({ status: 'pending_review', mutation_count: 1, mutations: [mutation] });
  assert.equal(decision.approveLabel, 'Send');
  assert.equal(decision.doneLabel, 'Sent to Ada Lovelace, +13105550199');
});

test('an unchecked Pixel group text warns and still names it a group', () => {
  const review = textMessageReview({ provider: 'android_messages', operation: 'android_messages.send_message',
    payload: { recipients: ['+13105550123', '+13105550199'], text: 'hi' }, preview: {} });
  assert.equal(review.group, true);
  assert.match(review.effect, /group/);
  assert.equal(review.warnings.length, 1);
});

test('textMessageReview exposes attachments and rejects unsafe attachment URLs', () => {
  const review = textMessageReview({
    provider: 'android_messages', operation: 'android_messages.send_message',
    payload: { recipient: '+15550100100', text: '' },
    preview: { text_message: {
      recipient: '+15550100100', warnings: [],
      attachments: [
        { filename: 'clip.mp4', content_type: 'video/mp4', size_bytes: 4096, sha256: 'abc', url: 'https://pdw.example/mutation-review/inline/requests/r1/mutations/m1/attachments/0?exp=1&sig=s' },
        { filename: 'evil.jpg', content_type: 'image/jpeg', size_bytes: 10, sha256: 'def', url: 'javascript:alert(1)' },
      ],
    } },
  });
  assert.equal(review.attachments.length, 2);
  assert.equal(review.attachments[0].filename, 'clip.mp4');
  assert.equal(review.attachments[0].contentType, 'video/mp4');
  assert.equal(review.attachments[0].url, 'https://pdw.example/mutation-review/inline/requests/r1/mutations/m1/attachments/0?exp=1&sig=s');
  assert.equal(review.attachments[1].url, '');
});

test('policyBadge shows a dry run as would auto-approve and says why a policy did not cover a request', async () => {
  const { policyBadge } = await import('./mutation-review.ts');
  assert.equal(policyBadge({}), null);
  assert.equal(policyBadge(null), null);
  const would = policyBadge({ policy: { decision: 'would_approve', label: 'Would auto-approve (policy heating-winter v1, dry run)', reasons: ['inside'] } });
  assert.equal(would.tone, 'info');
  assert.match(would.label, /Would auto-approve/);
  const review = policyBadge({ policy: { decision: 'review', reasons: ['heat_setpoint 74 is above this policy\'s 72', 7] } });
  assert.equal(review.tone, 'muted');
  assert.deepEqual(review.reasons, ['heat_setpoint 74 is above this policy\'s 72']);
});

test('requestSchedule reads a scheduled request runs-at and deadline', async () => {
  const { requestSchedule } = await import('./mutation-review.ts');
  assert.deepEqual(requestSchedule({ not_before: '2026-12-04T12:30:00Z', not_after: null }), { runsAt: '2026-12-04T12:30:00Z', deadline: '' });
  assert.deepEqual(requestSchedule(null), { runsAt: '', deadline: '' });
});

test('mutationSchedule shows each step its own runs-at, deadline and precondition', async () => {
  const { mutationSchedule } = await import('./mutation-review.ts');
  const step = mutationSchedule({ not_before: '2026-12-04T12:30:00Z', not_after: null, precondition: { kind: 'not_home', within_minutes: 120 } });
  assert.equal(step.runsAt, '2026-12-04T12:30:00Z');
  assert.equal(step.deadline, '');
  assert.match(step.precondition, /at home .*120 minutes/);
  assert.deepEqual(mutationSchedule({}), { runsAt: '', deadline: '', precondition: '' });
});

test('policyChangeReview shows the verdict and the diff of a policy change', async () => {
  const { policyChangeReview } = await import('./mutation-review.ts');
  assert.equal(policyChangeReview({ operation: 'gmail.send_email' }), null);
  const review = policyChangeReview({ operation: 'pdw.mutation_policy', preview: { policy_change: {
    narrowing: false, widens: ['match.heat_setpoint: a lower or removed minimum'],
    diff: [{ field: 'match.heat_setpoint', before: 'min 55, max 72', after: 'min 50, max 72', verdict: 'widens' }],
  } } });
  assert.equal(review.narrowing, false);
  assert.equal(review.diff[0].verdict, 'widens');
});

test('a request is decided only once its mutations are on the screen', () => {
  const header = { id: 'r', status: 'pending_review', mutation_count: 1, partial: true };
  assert.equal(canDecideRequest(header), false, 'an alert that carried the header alone');
  assert.equal(canDecideRequest({ ...header, partial: undefined }), false, 'a list row');
  const whole = { ...header, partial: undefined, mutations: [{ id: 'm', status: 'pending_review' }] };
  assert.equal(canDecideRequest(whole), true);
  assert.equal(canDecideRequest({ ...whole, status: 'approved' }), false);
});
