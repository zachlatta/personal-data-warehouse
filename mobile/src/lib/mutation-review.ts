import type { TimelineDeepLink } from './api';

export function mutationDisplayPayload(mutation: MutationLike): Record<string, unknown> {
  if (mutation.provider !== 'google_drive') return mutation.payload ?? {};
  const preview = mutation.preview?.google_drive;
  const fields = { ...mutation.payload, ...(preview && typeof preview === 'object' && !Array.isArray(preview) ? preview : {}) };
  delete fields.staging_key;
  delete fields.data_base64;
  return fields;
}

type MutationLike = {
  id?: string;
  provider?: string;
  operation?: string;
  account?: string;
  status?: string;
  title?: string;
  payload?: Record<string, unknown>;
  preview?: Record<string, unknown>;
  result?: Record<string, unknown>;
  // The request's revision this row was read at, when the header is newer.
  shown_revision?: number;
  // The server's reviewer model of a gmail.send_email mutation (email_view.go).
  email?: unknown;
};

export type SlackReviewMessage = {
  messageTs: string;
  sentAt: string;
  actorName: string;
  text: string;
  position: 'before' | 'target' | 'after';
  isTarget: boolean;
  isAfterBoundary: boolean;
  isFromMe: boolean;
  avatarUrl: string;
  // Where this exact message lives in Slack. Same shape as a timeline row's
  // `open`, so the app opens it with the helper it already has.
  open: TimelineDeepLink | null;
};

export type SlackMarkReadReview = {
  conversationLabel: string;
  conversationId: string;
  messageTs: string;
  account: string;
  effect: string;
  boundaryNote: string;
  currentUnreadCount: number;
  currentLastRead: string;
  contextLabel: string;
  conversationType: string;
  threadTs: string;
  avatarUrl: string;
  open: TimelineDeepLink | null;
  messages: SlackReviewMessage[];
  targetMessage: SlackReviewMessage | null;
};

export type SlackReviewGroup = {
  key: string;
  label: string;
  description: string;
  icon: string;
  types: string[];
  items: { mutation: MutationLike; review: SlackMarkReadReview }[];
};

function asRecord(value: unknown): Record<string, unknown> {
  return value && typeof value === 'object' && !Array.isArray(value) ? (value as Record<string, unknown>) : {};
}

function text(value: unknown): string {
  if (typeof value === 'string') return value.trim();
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  return '';
}

function count(value: unknown): number {
  const parsed = typeof value === 'number' ? value : Number.parseInt(text(value), 10);
  return Number.isFinite(parsed) && parsed > 0 ? Math.trunc(parsed) : 0;
}

// A link is only usable when it carries an https url; app_url alone would
// leave a phone without Slack installed with nothing to fall back to.
function deepLink(value: unknown): TimelineDeepLink | null {
  const link = asRecord(value);
  const url = text(link.url);
  if (!url) return null;
  const appURL = text(link.app_url);
  return { url, label: text(link.label) || 'Slack', ...(appURL ? { app_url: appURL } : {}) };
}

export function isSlackMarkReadMutation(mutation: MutationLike): boolean {
  return mutation.provider === 'slack' && mutation.operation === 'slack.mark_conversation_read';
}

export function isSlackSendMessageMutation(mutation: MutationLike): boolean {
  return mutation.provider === 'slack' && mutation.operation === 'slack.send_message';
}

// A text from the Pixel (android_messages.send_message). Old
// apple_messages.send_message rows fall through to the generic card.
export function isTextMessageSendMutation(mutation: MutationLike): boolean {
  return mutation.provider === 'android_messages' && mutation.operation === 'android_messages.send_message';
}

export type TextMessageRecent = { at: string; isFromMe: boolean; actor: string; service: string; text: string };

export type TextMessageMember = { recipient: string; name: string; hasHistory: boolean };

export type TextMessageAttachment = {
  filename: string;
  contentType: string;
  sizeBytes: number;
  sha256: string;
  url: string;
};

export type TextMessageReview = {
  heading: string;
  // A group text goes to one conversation with every member.
  group: boolean;
  members: TextMessageMember[];
  // One number, or a group's numbers comma-separated.
  recipient: string;
  // The contact name, or a group's members by name (number when unnamed).
  recipientName: string;
  text: string;
  attachments: TextMessageAttachment[];
  edited: boolean;
  effect: string;
  recent: TextMessageRecent[];
  warnings: string[];
  sent: { protocol: string; alreadySent: boolean; state: string } | null;
};

function textList(value: unknown): string[] {
  return Array.isArray(value) ? value.map((item) => text(item)).filter(Boolean) : [];
}

// textMessageReview is a text as a reviewer must read it: the exact number
// (or every group member's number and card), who the contact book says that
// is, the words from the payload (what runs), the latest messages with that
// number (or in that group) oldest first, and the warnings for a stranger, a
// first text, a new group, or a preview the server could not check.
export function textMessageReview(mutation: MutationLike): TextMessageReview {
  const payload = asRecord(mutation.payload);
  const preview = asRecord(asRecord(mutation.preview).text_message);
  const result = asRecord(mutation.result);
  const groupNumbers = textList(payload.recipients).length ? textList(payload.recipients) : textList(preview.recipients);
  const group = groupNumbers.length > 0;
  const memberInfo = new Map((Array.isArray(preview.members) ? preview.members : []).map((item) => {
    const member = asRecord(item);
    return [text(member.recipient), member] as const;
  }));
  const members: TextMessageMember[] = groupNumbers.map((number) => {
    const info = asRecord(memberInfo.get(number));
    return { recipient: number, name: text(info.recipient_name) || textList(info.recipient_names).join(' / '), hasHistory: info.has_history === true };
  });
  const recipient = group ? groupNumbers.join(', ') : text(payload.recipient) || text(preview.recipient);
  const names = group ? [] : textList(preview.recipient_names);
  const warnings = textList(preview.warnings);
  if (!('warnings' in preview)) {
    warnings.push(group
      ? 'The numbers were not checked against the warehouse. Verify each one before approving.'
      : 'The number was not checked against the warehouse. Verify it before approving.');
  }
  const senderName = (address: string) => members.find((member) => member.recipient === address)?.name || address || 'A member';
  const recent = (Array.isArray(preview.recent_messages) ? preview.recent_messages : []).map((item) => {
    const message = asRecord(item);
    const fromMe = message.is_from_me === true;
    const actor = fromMe ? 'You' : group ? senderName(text(message.sender)) : (names[0] || recipient);
    return { at: text(message.message_at), isFromMe: fromMe, actor, service: text(message.service), text: text(message.text) };
  }).reverse();
  const sent = Number(result.bugle_id) > 0 || result.already_sent === true
    ? { protocol: text(result.protocol).toUpperCase(), alreadySent: result.already_sent === true, state: text(result.state) }
    : null;
  const rawAttachments = Array.isArray(preview.attachments) && preview.attachments.length
    ? preview.attachments
    : (Array.isArray(payload.attachments) ? payload.attachments : []);
  const attachments: TextMessageAttachment[] = rawAttachments.map((item) => {
    const att = asRecord(item);
    const rawUrl = text(att.url);
    const url = (rawUrl.startsWith('/') && !rawUrl.startsWith('//')) || rawUrl.startsWith('https://') || rawUrl.startsWith('http://') ? rawUrl : '';
    return {
      filename: text(att.filename),
      contentType: text(att.content_type),
      sizeBytes: Number(att.size_bytes) || 0,
      sha256: text(att.sha256),
      url,
    };
  }).filter((att) => att.filename || att.contentType);
  const memberNames = members.map((member) => member.name || member.recipient).join(', ');
  return {
    heading: group ? `Group text ${memberNames}` : names.length ? `Text ${names.join(' / ')}` : `Text ${recipient}`,
    group,
    members,
    recipient,
    recipientName: group ? memberNames : names.join(' / '),
    text: text(payload.text) || text(preview.text),
    attachments,
    edited: preview.edited === true,
    effect: text(preview.effect) || (group
      ? `Sends this text as Zach from Google Messages on his Pixel to one group conversation with ${recipient}, starting the group if it does not exist yet. Everyone in it sees every member's number and every reply. It cannot be unsent once delivered.`
      : `Sends this text as Zach from Google Messages on his Pixel to ${recipient}. It cannot be unsent once delivered.`),
    recent,
    warnings,
    sent,
  };
}

export type SlackSendContextMessage = {
  messageTs: string;
  sentAt: string;
  actorName: string;
  text: string;
  isFromMe: boolean;
  isThreadParent: boolean;
  avatarUrl: string;
  open: TimelineDeepLink | null;
};

export type SlackSendMessageReview = {
  heading: string;
  delivery: 'dm' | 'conversation' | 'thread_reply';
  deliveryLabel: string;
  recipientLabel: string;
  conversationId: string;
  userId: string;
  threadTs: string;
  replyBroadcast: boolean;
  conversationType: string;
  account: string;
  text: string;
  effect: string;
  // resolved: the proposer checked the recipient against the warehouse at all;
  // verified: it found them. An unresolved send is its own warning.
  resolved: boolean;
  verified: boolean;
  warnings: string[];
  edited: boolean;
  contextLabel: string;
  messages: SlackSendContextMessage[];
  avatarUrl: string;
  open: TimelineDeepLink | null;
  sent: { messageTs: string; alreadySent: boolean } | null;
};

// A Slack send as the reviewer reads it. The payload's text is authoritative:
// a web edit rewrites both, but the preview is the snapshot and the payload is
// what the executor posts.
export function slackSendMessageReview(mutation: MutationLike): SlackSendMessageReview {
  const payload = asRecord(mutation.payload);
  const preview = asRecord(asRecord(mutation.preview).slack_message);
  const result = asRecord(mutation.result);
  const proposedConversationId = text(preview.conversation_id) || text(payload.conversation_id);
  const conversationId = text(preview.resolved_conversation_id) || proposedConversationId;
  const userId = text(preview.user_id) || text(payload.user_id);
  const threadTs = text(preview.thread_ts) || text(payload.thread_ts);
  const rawDelivery = text(preview.delivery);
  const delivery: SlackSendMessageReview['delivery'] = rawDelivery === 'dm' || rawDelivery === 'thread_reply' || rawDelivery === 'conversation'
    ? rawDelivery
    : threadTs ? 'thread_reply' : userId && !proposedConversationId ? 'dm' : 'conversation';
  const conversationType = text(preview.conversation_type) || (delivery === 'dm' ? 'im' : '');
  const resolved = 'team_id' in preview;
  let recipientLabel = text(preview.recipient_label) || text(preview.recipient_name) || text(preview.conversation_name) || (delivery === 'dm' ? userId : conversationId);
  if ((conversationType === 'public_channel' || conversationType === 'private_channel') && recipientLabel && !recipientLabel.startsWith('#')) {
    recipientLabel = `#${recipientLabel}`;
  }
  const messages: SlackSendContextMessage[] = Array.isArray(preview.messages)
    ? preview.messages.map((raw) => {
        const message = asRecord(raw);
        return {
          messageTs: text(message.message_ts),
          sentAt: text(message.sent_at),
          actorName: message.is_from_me === true ? 'You' : text(message.actor_name) || 'Unknown',
          text: text(message.text) || '(no text)',
          isFromMe: message.is_from_me === true,
          isThreadParent: message.is_thread_parent === true,
          avatarUrl: text(message.avatar_url),
          open: deepLink(message.open),
        };
      })
    : [];
  const warnings = stringList(preview.warnings);
  if (!resolved) warnings.push('The recipient was not checked against the warehouse when this was proposed. Verify the exact ids below before approving.');
  const verified = resolved && (delivery === 'dm' ? preview.recipient_found === true : preview.conversation_found === true);
  const sentMessageTs = text(result.message_ts);
  return {
    heading: delivery === 'dm' ? 'Send Slack DM' : delivery === 'thread_reply' ? 'Reply in Slack thread' : 'Send Slack message',
    delivery,
    deliveryLabel: delivery === 'dm' ? 'Direct message' : delivery === 'thread_reply' ? 'Thread reply' : 'Message',
    recipientLabel,
    conversationId,
    userId,
    threadTs,
    replyBroadcast: preview.reply_broadcast === true || payload.reply_broadcast === true,
    conversationType,
    account: text(mutation.account),
    text: typeof payload.text === 'string' && payload.text.trim() ? payload.text : text(preview.text),
    effect: text(preview.effect) || 'Posts this message as you. Once approved it is posted and cannot be unsent by the warehouse.',
    resolved,
    verified,
    warnings,
    edited: preview.edited === true,
    contextLabel: delivery === 'thread_reply' ? 'The thread' : 'Recent messages',
    messages,
    avatarUrl: text(preview.avatar_url),
    open: deepLink(preview.open),
    sent: sentMessageTs ? { messageTs: sentMessageTs, alreadySent: result.already_sent === true } : null,
  };
}

export function slackMarkReadReview(mutation: MutationLike): SlackMarkReadReview {
  const payload = asRecord(mutation.payload);
  const preview = asRecord(asRecord(mutation.preview).slack_read);
  const conversationId = text(preview.conversation_id) || text(payload.conversation_id);
  const messageTs = text(preview.message_ts) || text(payload.message_ts);
  const contextKind = text(preview.context_kind) || 'conversation';
  const conversationType = text(preview.conversation_type);
  let conversationLabel = text(preview.conversation_name) || conversationId;
  if ((conversationType === 'public_channel' || conversationType === 'private_channel') && conversationLabel && !conversationLabel.startsWith('#')) {
    conversationLabel = `#${conversationLabel}`;
  }
  const messages = Array.isArray(preview.messages)
    ? preview.messages.map((raw): SlackReviewMessage => {
        const message = asRecord(raw);
        const rawPosition = text(message.position);
        const isTarget = message.is_target === true || rawPosition === 'target' || text(message.message_ts) === messageTs;
        const isAfterBoundary = !isTarget && rawPosition === 'after';
        return {
          messageTs: text(message.message_ts),
          sentAt: text(message.sent_at),
          actorName: message.is_from_me === true ? 'You' : text(message.actor_name) || 'Unknown',
          text: text(message.text) || '(no text)',
          position: isTarget ? 'target' : isAfterBoundary ? 'after' : 'before',
          isTarget,
          isAfterBoundary,
          isFromMe: message.is_from_me === true,
          avatarUrl: text(message.avatar_url),
          open: deepLink(message.open),
        };
      })
    : [];
  const targetMessage = messages.find((message) => message.isTarget) ?? null;
  if (conversationType === 'im' && /^U[A-Z0-9]+$/i.test(conversationLabel) && targetMessage && !targetMessage.isFromMe && targetMessage.actorName !== 'Unknown') {
    conversationLabel = targetMessage.actorName;
  } else if (conversationType === 'mpim' && conversationLabel.startsWith('mpdm-')) {
    const rawMessages = Array.isArray(preview.messages) ? preview.messages.map(asRecord) : [];
    const selfNames = new Set(rawMessages.filter((message) => message.is_from_me === true).flatMap((message) => {
      const name = text(message.actor_name).trim().replace(/\s+/g, ' ').toLowerCase();
      return name ? [name, name.replaceAll(' ', '.'), name.replaceAll(' ', '')] : [];
    }));
    const participants = conversationLabel.slice(5).replace(/-\d+$/, '').split('--')
      .filter((name) => name && !selfNames.has(name.toLowerCase()))
      .map((name) => name.replaceAll('.', ' '));
    if (participants.length) conversationLabel = participants.join(', ');
  }

  return {
    conversationLabel,
    conversationId,
    messageTs,
    account: text(mutation.account),
    effect: text(preview.effect) || 'Everything in this conversation through the highlighted message will be marked read.',
    boundaryNote: 'Messages after the boundary stay unread.',
    currentUnreadCount: count(preview.current_unread_count),
    currentLastRead: text(preview.current_last_read),
    contextLabel: contextKind === 'thread' ? 'Thread context' : 'Conversation context',
    conversationType,
    threadTs: text(preview.thread_ts),
    avatarUrl: text(preview.avatar_url) || targetMessage?.avatarUrl || '',
    open: deepLink(preview.open) ?? targetMessage?.open ?? null,
    messages,
    targetMessage,
  };
}

const SLACK_REVIEW_GROUPS = [
  { key: 'direct', label: 'Direct messages', description: 'One-to-one conversations', icon: '@', types: ['im'] },
  { key: 'group', label: 'Group DMs', description: 'Small-group conversations', icon: '◎', types: ['mpim'] },
  { key: 'private', label: 'Private channels', description: 'Private workspace channels', icon: '◈', types: ['private_channel'] },
  { key: 'public', label: 'Public channels', description: 'Public workspace channels', icon: '#', types: ['public_channel'] },
  { key: 'other', label: 'Other conversations', description: 'Slack conversations', icon: '•', types: [] as string[] },
];

export function slackMarkReadGroups(mutations: MutationLike[]): SlackReviewGroup[] {
  const groups: SlackReviewGroup[] = SLACK_REVIEW_GROUPS.map((definition) => ({ ...definition, items: [] }));
  for (const mutation of mutations ?? []) {
    if (!isSlackMarkReadMutation(mutation)) continue;
    const review = slackMarkReadReview(mutation);
    const group = groups.find((candidate) => candidate.types.includes(review.conversationType)) ?? groups[groups.length - 1];
    group.items.push({ mutation, review });
  }
  return groups.filter((group) => group.items.length > 0);
}

const REVIEW_COUNT_DEFINITIONS = [
  ['generic_channel', 'Generic channels', '#'],
  ['automated_dm', 'Automated DMs', '⚙'],
  ['terminal_direct', 'Direct acknowledgements', '@'],
  ['terminal_group', 'Group acknowledgements', '◎'],
] as const;

export type MutationReviewContext = {
  total: number;
  source: string;
  snapshotAt: string;
  counts: { key: string; label: string; icon: string; count: number }[];
  preserved: string[];
  selection: string[];
};

function stringList(value: unknown): string[] {
  return Array.isArray(value) ? value.map(text).filter(Boolean) : [];
}

export function mutationReviewContext(value: unknown): MutationReviewContext {
  const context = asRecord(value);
  const rawCounts = asRecord(context.candidate_counts);
  const claimed = new Set<string>();
  const counts: MutationReviewContext['counts'] = [];
  for (const [key, label, icon] of REVIEW_COUNT_DEFINITIONS) {
    if (!(key in rawCounts)) continue;
    claimed.add(key);
    counts.push({ key, label, icon, count: count(rawCounts[key]) });
  }
  for (const key of Object.keys(rawCounts).sort()) {
    if (claimed.has(key)) continue;
    const label = key.replaceAll('_', ' ').replace(/^./, (character) => character.toUpperCase());
    counts.push({ key, label, icon: '•', count: count(rawCounts[key]) });
  }
  return {
    total: counts.reduce((sum, item) => sum + item.count, 0),
    source: text(context.source),
    snapshotAt: text(context.snapshot_utc),
    counts,
    preserved: stringList(context.preserved),
    selection: stringList(context.selection),
  };
}

// --- calendar review -------------------------------------------------------
//
// A calendar mutation is a scheduling decision, not a JSON-inspection task.
// The server resolves the proposal's timezone and places the owner's synced
// events for that day in preview.calendar_day. These helpers turn that stable
// snapshot into the calendar, conflict summary, and guest list the phone
// renders. Keeping the calculations pure makes the difficult parts — timezone
// display, declined events, overlap lanes — testable without a simulator.

export function isCalendarCreateMutation(mutation: MutationLike): boolean {
  return mutation.provider === 'google_calendar' && mutation.operation === 'calendar.create_event';
}

export type CalendarReviewAttendee = {
  email: string;
  displayName: string;
  responseStatus: string;
  responseLabel: string;
  organizer: boolean;
  optional: boolean;
  self: boolean;
  resource: boolean;
  comment: string;
  additionalGuests: number;
};

export type CalendarReviewEvent = {
  id: string;
  calendarId: string;
  title: string;
  description: string;
  location: string;
  startAt: string;
  endAt: string;
  startDate: string;
  endDate: string;
  allDay: boolean;
  status: string;
  transparency: string;
  visibility: string;
  eventType: string;
  colorId: string;
  creatorEmail: string;
  organizerEmail: string;
  htmlLink: string;
  conferenceLink: string;
  attendees: CalendarReviewAttendee[];
  recurrence: string[];
  reminders: Record<string, unknown>;
  proposed: boolean;
  raw: Record<string, unknown>;
};

export type CalendarMutationReview = {
  operation: 'create';
  account: string;
  calendarId: string;
  sendUpdates: string;
  title: string;
  timeZone: string;
  dateLabel: string;
  timeLabel: string;
  durationLabel: string;
  dayStart: string;
  dayEnd: string;
  sourceSyncedAt: string;
  availability: 'clear' | 'conflict' | 'unavailable';
  proposed: CalendarReviewEvent;
  attendees: CalendarReviewAttendee[];
  otherAttendees: CalendarReviewAttendee[];
  conflicts: CalendarReviewEvent[];
  existingEvents: CalendarReviewEvent[];
  timedEvents: CalendarReviewEvent[];
  allDayEvents: CalendarReviewEvent[];
};

export type CalendarLayoutBlock = {
  event: CalendarReviewEvent;
  top: number;
  height: number;
  column: number;
  columnCount: number;
  conflict: boolean;
};

export type CalendarDayLayout = {
  startHour: number;
  endHour: number;
  height: number;
  hourHeight: number;
  hours: { hour: number; label: string; top: number }[];
  blocks: CalendarLayoutBlock[];
};

function calendarAttendees(value: unknown, account: string): CalendarReviewAttendee[] {
  return records(value).map((item) => {
    const email = text(item.email);
    const displayName = text(item.displayName) || text(item.display_name);
    const responseStatus = text(item.responseStatus) || text(item.response_status);
    return {
      email,
      displayName,
      responseStatus,
      responseLabel: calendarResponseLabel(responseStatus),
      organizer: item.organizer === true,
      optional: item.optional === true,
      self: item.self === true || (!!email && email.toLowerCase() === account.toLowerCase()),
      resource: item.resource === true,
      comment: text(item.comment),
      additionalGuests: count(item.additionalGuests ?? item.additional_guests),
    };
  }).filter((attendee) => attendee.email || attendee.displayName);
}

function calendarResponseLabel(status: string): string {
  switch (status) {
    case 'accepted': return 'Accepted';
    case 'declined': return 'Declined';
    case 'tentative': return 'Maybe';
    case 'needsAction': return 'Awaiting reply';
    default: return status;
  }
}

function calendarConferenceLink(event: Record<string, unknown>): string {
  const direct = text(event.conference_link) || text(event.hangoutLink);
  if (direct) return direct;
  const entries = records(asRecord(event.conferenceData).entryPoints);
  return text(entries.find((entry) => text(entry.uri))?.uri);
}

function calendarEventFromRecord(rawValue: unknown, account: string, proposed = false): CalendarReviewEvent {
  const raw = asRecord(rawValue);
  const start = asRecord(raw.start);
  const end = asRecord(raw.end);
  const allDay = raw.is_all_day === true || raw.is_all_day === 1 || !!text(raw.start_date) || !!text(start.date);
  return {
    id: text(raw.event_id) || (proposed ? 'proposed' : ''),
    calendarId: text(raw.calendar_id) || 'primary',
    title: text(raw.summary) || '(untitled event)',
    description: text(raw.description),
    location: text(raw.location),
    startAt: text(raw.start_at) || text(start.dateTime),
    endAt: text(raw.end_at) || text(end.dateTime),
    startDate: text(raw.start_date) || text(start.date),
    endDate: text(raw.end_date) || text(end.date),
    allDay,
    status: text(raw.status) || 'confirmed',
    transparency: text(raw.transparency) || 'opaque',
    visibility: text(raw.visibility) || 'default',
    eventType: text(raw.event_type) || text(raw.eventType) || 'default',
    colorId: text(raw.color_id) || text(raw.colorId),
    creatorEmail: text(raw.creator_email) || text(asRecord(raw.creator).email),
    organizerEmail: text(raw.organizer_email) || text(asRecord(raw.organizer).email),
    htmlLink: text(raw.html_link) || text(raw.htmlLink),
    conferenceLink: calendarConferenceLink(raw),
    attendees: calendarAttendees(raw.attendees, account),
    recurrence: stringList(raw.recurrence),
    reminders: asRecord(raw.reminders),
    proposed,
    raw,
  };
}

function proposalEventRecord(mutation: MutationLike): Record<string, unknown> {
  const payload = asRecord(mutation.payload);
  const preview = asRecord(mutation.preview);
  const previewEvent = asRecord(preview.event);
  const payloadEvent = mutation.operation === 'calendar.update_event' ? asRecord(payload.patch) : asRecord(payload.event);
  const merged = { ...payloadEvent, ...previewEvent };
  // The stored preview historically retained fewer attendee flags than the
  // executable payload. Prefer the payload's full invite when it exists.
  if (Array.isArray(payloadEvent.attendees)) merged.attendees = payloadEvent.attendees;
  return merged;
}

function validDate(value: string): Date | null {
  if (!value) return null;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

function formatCalendarDate(instant: Date | null, dateValue: string, timeZone: string): string {
  if (instant) return new Intl.DateTimeFormat('en-US', { timeZone: timeZone || undefined, weekday: 'long', month: 'long', day: 'numeric' }).format(instant);
  if (dateValue) {
    const date = new Date(`${dateValue}T12:00:00Z`);
    if (!Number.isNaN(date.getTime())) return new Intl.DateTimeFormat('en-US', { timeZone: 'UTC', weekday: 'long', month: 'long', day: 'numeric' }).format(date);
  }
  return 'Date unavailable';
}

function timeParts(instant: Date, timeZone: string): { clock: string; period: string; zone: string } {
  const formatter = new Intl.DateTimeFormat('en-US', {
    timeZone: timeZone || undefined,
    hour: 'numeric',
    minute: '2-digit',
    hour12: true,
    timeZoneName: 'short',
  });
  const parts: Record<string, string> = {};
  for (const part of formatter.formatToParts(instant)) parts[part.type] = part.value;
  return {
    clock: `${parts.hour ?? ''}:${parts.minute ?? '00'}`,
    period: parts.dayPeriod ?? '',
    zone: parts.timeZoneName ?? '',
  };
}

function calendarTimeRange(start: Date | null, end: Date | null, allDay: boolean, timeZone: string): string {
  if (allDay) return 'All day';
  if (!start) return 'Time unavailable';
  const first = timeParts(start, timeZone);
  if (!end) return `${first.clock} ${first.period} ${first.zone}`.trim();
  const last = timeParts(end, timeZone);
  const startPeriod = first.period === last.period ? '' : ` ${first.period}`;
  const zone = first.zone === last.zone ? first.zone : `${first.zone}/${last.zone}`;
  return `${first.clock}${startPeriod}–${last.clock} ${last.period}${zone ? ` ${zone}` : ''}`.trim();
}

function calendarDuration(start: Date | null, end: Date | null, allDay: boolean, startDate: string, endDate: string): string {
  let minutes = start && end ? Math.round((end.getTime() - start.getTime()) / 60000) : 0;
  if (allDay && startDate && endDate) minutes = Math.round((Date.parse(`${endDate}T00:00:00Z`) - Date.parse(`${startDate}T00:00:00Z`)) / 60000);
  if (!Number.isFinite(minutes) || minutes <= 0) return '';
  if (allDay) {
    const days = Math.max(1, Math.round(minutes / 1440));
    return days === 1 ? '1 day' : `${days} days`;
  }
  const hours = Math.floor(minutes / 60);
  const remainder = minutes % 60;
  if (!hours) return `${remainder} min`;
  if (!remainder) return `${hours} hr`;
  return `${hours} hr ${remainder} min`;
}

function eventDeclinedByOwner(event: CalendarReviewEvent): boolean {
  return event.attendees.some((attendee) => attendee.self && attendee.responseStatus === 'declined');
}

function calendarEventsOverlap(proposed: CalendarReviewEvent, existing: CalendarReviewEvent, dayStart: string, dayEnd: string): boolean {
  if (existing.status === 'cancelled' || existing.transparency === 'transparent' || eventDeclinedByOwner(existing)) return false;
  if (proposed.id && proposed.id !== 'proposed' && proposed.id === existing.id) return false;
  if (existing.allDay) {
    const proposalStartDate = (proposed.startDate || dayStart || proposed.startAt).slice(0, 10);
    const proposalEndDate = (proposed.endDate || dayEnd).slice(0, 10);
    return !!proposalStartDate
      && (!existing.startDate || !proposalEndDate || existing.startDate < proposalEndDate)
      && (!existing.endDate || existing.endDate > proposalStartDate);
  }
  const proposedStart = validDate(proposed.startAt);
  const proposedEnd = validDate(proposed.endAt);
  const existingStart = validDate(existing.startAt);
  const existingEnd = validDate(existing.endAt);
  if (!proposedStart || !proposedEnd || !existingStart || !existingEnd) return false;
  return existingStart < proposedEnd && existingEnd > proposedStart;
}

export function calendarMutationReview(mutation: MutationLike): CalendarMutationReview {
  const payload = asRecord(mutation.payload);
  const result = asRecord(mutation.result);
  const preview = asRecord(mutation.preview);
  const day = asRecord(preview.calendar_day);
  const proposedInput = proposalEventRecord(mutation);
  // Once execution has returned, Google's response is the most complete form
  // of the event (real id/link, organizer, conference data and RSVP state).
  // Pending reviews still use the exact executable payload.
  const executedEvent = asRecord(result.response);
  const proposedRaw = { ...proposedInput, ...executedEvent };
  const account = text(mutation.account);
  const proposed = calendarEventFromRecord({
    ...proposedRaw,
    start_at: text(day.proposed_start_at) || text(proposedRaw.start_at),
    end_at: text(day.proposed_end_at) || text(proposedRaw.end_at),
    start_date: text(day.proposed_start_date) || text(proposedRaw.start_date),
    end_date: text(day.proposed_end_date) || text(proposedRaw.end_date),
    is_all_day: day.proposed_is_all_day === true || proposedRaw.is_all_day,
  }, account, true);
  proposed.id = text(proposedRaw.event_id) || text(payload.event_id) || text(result.event_id) || text(executedEvent.id) || proposed.id;
  proposed.calendarId = text(proposedRaw.calendar_id) || text(payload.calendar_id) || text(result.calendar_id) || proposed.calendarId;

  const existingEvents = records(day.events)
    .map((event) => calendarEventFromRecord(event, account))
    // The mutation calls the target calendar "primary" while the sync may
    // store that same calendar by its email address. Google's event id is the
    // stable identity across those aliases, so an executed add must not draw
    // or conflict with itself a second time.
    .filter((event) => proposed.id === 'proposed' || event.id !== proposed.id);
  const conflicts = existingEvents.filter((event) => calendarEventsOverlap(proposed, event, text(day.day_start), text(day.day_end)));
  const timedEvents = [...existingEvents.filter((event) => !event.allDay), ...(proposed.allDay ? [] : [proposed])]
    .sort((a, b) => {
      const start = (validDate(a.startAt)?.getTime() ?? Number.MAX_SAFE_INTEGER) - (validDate(b.startAt)?.getTime() ?? Number.MAX_SAFE_INTEGER);
      if (start) return start;
      if (a.proposed !== b.proposed) return a.proposed ? -1 : 1;
      return a.title.localeCompare(b.title);
    });
  const allDayEvents = [...existingEvents.filter((event) => event.allDay), ...(proposed.allDay ? [proposed] : [])];
  const start = validDate(proposed.startAt);
  const end = validDate(proposed.endAt);
  const timeZone = text(day.time_zone) || text(asRecord(proposedRaw.start).timeZone) || 'America/New_York';
  const attendees = proposed.attendees;
  const otherAttendees = attendees.filter((attendee) => !attendee.self && !attendee.resource);
  return {
    operation: 'create',
    account,
    calendarId: proposed.calendarId,
    sendUpdates: text(proposedRaw.send_updates) || text(payload.send_updates) || 'all',
    title: proposed.title,
    timeZone,
    dateLabel: formatCalendarDate(start, proposed.startDate, timeZone),
    timeLabel: calendarTimeRange(start, end, proposed.allDay, timeZone),
    durationLabel: calendarDuration(start, end, proposed.allDay, proposed.startDate, proposed.endDate),
    dayStart: text(day.day_start),
    dayEnd: text(day.day_end),
    sourceSyncedAt: text(day.source_synced_at),
    availability: Object.keys(day).length === 0 ? 'unavailable' : conflicts.length ? 'conflict' : 'clear',
    proposed,
    attendees,
    otherAttendees,
    conflicts,
    existingEvents,
    timedEvents,
    allDayEvents,
  };
}

function layoutMinute(iso: string, dayStartMs: number): number | null {
  const value = validDate(iso);
  if (!value) return null;
  return Math.max(0, Math.min(1440, (value.getTime() - dayStartMs) / 60000));
}

function hourLabel(hour: number): string {
  if (hour === 0 || hour === 24) return '12 AM';
  if (hour === 12) return '12 PM';
  return hour < 12 ? `${hour} AM` : `${hour - 12} PM`;
}

export function calendarDayLayout(review: CalendarMutationReview, hourHeight = 72): CalendarDayLayout {
  let dayStartMs = validDate(review.dayStart)?.getTime();
  if (!Number.isFinite(dayStartMs)) {
    const proposedStart = validDate(review.proposed.startAt) ?? new Date();
    const localStart = new Date(proposedStart.getFullYear(), proposedStart.getMonth(), proposedStart.getDate());
    dayStartMs = localStart.getTime();
  }
  const conflictIDs = new Set(review.conflicts.map((event) => `${event.calendarId}\0${event.id}`));
  const rawBlocks = review.timedEvents.flatMap((event) => {
    const start = layoutMinute(event.startAt, dayStartMs as number);
    const end = layoutMinute(event.endAt, dayStartMs as number);
    if (start === null || end === null || end <= start) return [];
    return [{ event, start, end, column: 0, columnCount: 1 }];
  }).sort((a, b) => a.start - b.start || a.end - b.end || (a.event.proposed ? -1 : 1));

  let cluster: typeof rawBlocks = [];
  let clusterEnd = -1;
  const flushCluster = () => {
    if (!cluster.length) return;
    const laneEnds: number[] = [];
    for (const block of cluster) {
      let lane = laneEnds.findIndex((end) => end <= block.start);
      if (lane < 0) lane = laneEnds.length;
      block.column = lane;
      laneEnds[lane] = block.end;
    }
    const columns = Math.max(1, laneEnds.length);
    for (const block of cluster) block.columnCount = columns;
    cluster = [];
  };
  for (const block of rawBlocks) {
    if (cluster.length && block.start >= clusterEnd) flushCluster();
    cluster.push(block);
    clusterEnd = Math.max(clusterEnd, block.end);
  }
  flushCluster();

  const minimum = rawBlocks.length ? Math.min(...rawBlocks.map((block) => block.start)) : 8 * 60;
  const maximum = rawBlocks.length ? Math.max(...rawBlocks.map((block) => block.end)) : 12 * 60;
  let startHour = Math.max(0, Math.floor(minimum / 60) - 1);
  let endHour = Math.min(24, Math.ceil(maximum / 60) + 1);
  if (endHour - startHour < 4) {
    const missing = 4 - (endHour - startHour);
    startHour = Math.max(0, startHour - Math.floor(missing / 2));
    endHour = Math.min(24, startHour + 4);
    startHour = Math.max(0, endHour - 4);
  }
  const height = (endHour - startHour) * hourHeight;
  const hours = Array.from({ length: endHour - startHour + 1 }, (_, index) => {
    const hour = startHour + index;
    return { hour, label: hourLabel(hour), top: index * hourHeight };
  });
  const blocks: CalendarLayoutBlock[] = rawBlocks.map((block) => ({
    event: block.event,
    top: Math.max(0, ((block.start - startHour * 60) / 60) * hourHeight),
    height: Math.max(42, ((block.end - block.start) / 60) * hourHeight),
    column: block.column,
    columnCount: block.columnCount,
    conflict: conflictIDs.has(`${block.event.calendarId}\0${block.event.id}`),
  }));
  return { startHour, endHour, height, hourHeight, hours, blocks };
}

// --- gmail thread review ----------------------------------------------------
//
// A Gmail archive/label request is a batch of threads, and the phone used to
// render each one as its raw payload — a thread id and a label id, in pretty
// JSON. Nothing about "archive 43 threads" is reviewable that way: the whole
// question is which mail is in the batch. The app's own API already carries
// the answer in `preview.threads` (subject, sender, snippet, per-message
// bodies), so this turns that into rows an inbox reader recognizes.

export const GMAIL_THREAD_OPERATIONS = ['gmail.archive_threads', 'gmail.unarchive_threads', 'gmail.modify_thread_labels'];

export function isGmailThreadMutation(mutation: MutationLike): boolean {
  return GMAIL_THREAD_OPERATIONS.includes(text(mutation.operation));
}

// Gmail must stay reviewable even when another provider shares the request.
export function hasGmailThreadMutations(mutations: MutationLike[]): boolean {
  return mutations.some(isGmailThreadMutation);
}

export type GmailReviewMessage = {
  // The HTML part, rendered by the review; text is the fallback when a
  // message has none (see lib/email-html.ts).
  bodyHtml: string;
  hasFullBody: boolean;
  // One clean line for the collapsed message: the snippet, never the body,
  // because the body of bulk mail starts with a DOCTYPE.
  preview: string;
  messageId: string;
  senderName: string;
  senderAddress: string;
  to: string[];
  cc: string[];
  sentAt: string;
  text: string;
  unread: boolean;
};

export type GmailThreadReview = {
  action: string;
  error: string;
  key: string;
  mutationId: string;
  mutationStatus: string;
  threadsInMutation: number;
  account: string;
  threadId: string;
  subject: string;
  senderName: string;
  senderAddress: string;
  preview: string;
  latestAt: string;
  messageCount: number;
  labels: string[];
  unread: boolean;
  automated: boolean;
  removed: boolean;
  // Dropped by the reviewer during review (not denied or failed), so one tap
  // can put it back.
  restorable: boolean;
  open: TimelineDeepLink | null;
  messages: GmailReviewMessage[];
};

function list(value: unknown): string[] {
  return Array.isArray(value) ? value.map(text).filter(Boolean) : [];
}

function records(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value) ? value.map(asRecord) : [];
}

// Every thread in an archive batch carries Inbox, the row draws its own unread
// marker, and the rest are Gmail's private bookkeeping: a chip repeating any of
// them on all 43 rows is noise. The comparison is case-insensitive because the
// app hands back labels the warehouse has already formatted ("Unread") beside
// ones it has not ("UNREAD").
const HIDDEN_GMAIL_LABELS = new Set(['INBOX', 'TRASH', 'SPAM', 'CATEGORY_PERSONAL', 'UNREAD']);
const NAMED_GMAIL_LABELS: Record<string, string> = {
  IMPORTANT: 'Important',
  STARRED: 'Starred',
  SENT: 'Sent',
  CATEGORY_UPDATES: 'Updates',
  CATEGORY_PROMOTIONS: 'Promotions',
  CATEGORY_SOCIAL: 'Social',
  CATEGORY_FORUMS: 'Forums',
};

export function formatGmailLabel(value: unknown): string {
  const label = text(value);
  // Label_29 is a user label's opaque id, which says nothing to a reader.
  if (!label || label.startsWith('Label_') || HIDDEN_GMAIL_LABELS.has(label.toUpperCase())) return '';
  return NAMED_GMAIL_LABELS[label.toUpperCase()] ?? label.replace(/^CATEGORY_/, '').replace(/_/g, ' ');
}

function hasUnreadLabel(labels: string[]): boolean {
  return labels.some((label) => label.trim().replace(/ /g, '_').toUpperCase() === 'UNREAD');
}

// A local part that no person answers from. The list is deliberately short and
// literal: it feeds a count and an opt-in filter chip, never a hidden regroup,
// so a miss costs a wrong number rather than a buried email.
const AUTOMATED_LOCALS = new Set([
  'no-reply', 'noreply', 'no_reply', 'donotreply', 'do-not-reply', 'notification', 'notifications', 'notify',
  'alert', 'alerts', 'news', 'newsletter', 'mail', 'mailer', 'mailer-daemon', 'postmaster', 'bounce', 'bounces',
  'info', 'support', 'help', 'billing', 'invoice', 'invoices', 'receipt', 'receipts', 'updates', 'update',
  'hello', 'team', 'marketing', 'automated', 'auto', 'robot', 'bot', 'system', 'service', 'admin', 'root',
]);

function addressLocalPart(address: string): string {
  const at = address.indexOf('@');
  return (at >= 0 ? address.slice(0, at) : address).toLowerCase();
}

export function looksAutomatedSender(address: string, senderName: string, labels: string[]): boolean {
  if (labels.includes('Promotions')) return true;
  // "someone via Slack", "… via Google Docs": a relay, not the person.
  if (/\bvia\s+\S+$/i.test(senderName)) return true;
  const local = addressLocalPart(address);
  if (AUTOMATED_LOCALS.has(local)) return true;
  return /^(no-?reply|do-?not-?reply|notifications?|mailer|bounce|auto)[._-]/.test(local);
}

function titleCase(value: string): string {
  return value.split(/[._-]+/).filter(Boolean).map((part) => part[0].toUpperCase() + part.slice(1).toLowerCase()).join(' ');
}

// The name to show for a sender: Gmail's own display name when the warehouse
// carried it, then a "Name <address>" header, then the address, made readable.
export function gmailSenderName(fromName: unknown, fromAddress: unknown, subject = ''): string {
  const name = text(fromName);
  if (name) return name;
  const from = text(fromAddress);
  const angle = from.indexOf('<');
  if (angle >= 0) {
    const inline = from.slice(0, angle).trim().replace(/^"+|"+$/g, '');
    if (inline) return inline;
  }
  const address = from.replace(/^[<>]+|[<>]+$/g, '');
  const at = address.indexOf('@');
  if (at < 0) return address || subject || 'Unknown sender';
  const local = address.slice(0, at);
  const domain = address.slice(at + 1);
  if (!AUTOMATED_LOCALS.has(local.toLowerCase())) return titleCase(local);
  // A bulk sender's local part says nothing, so fall back to the registrable
  // part of the domain — "updates.brand.co.uk" reads as Brand, not Updates.
  const parts = domain.split('.').filter(Boolean);
  const registrable = parts.length > 2 && parts[parts.length - 2].length <= 3 ? parts[parts.length - 3] : parts[parts.length - 2];
  return titleCase(registrable || domain || local);
}

function gmailReviewMessage(raw: unknown): GmailReviewMessage {
  const message = asRecord(raw);
  const labels = list(message.label_ids);
  const address = text(message.from_address);
  return {
    messageId: text(message.message_id),
    senderName: gmailSenderName(message.from_name, address),
    senderAddress: address,
    to: list(message.to_addresses),
    cc: list(message.cc_addresses),
    sentAt: text(message.internal_date),
    text: text(message.body_text) || text(message.preview_text) || text(message.snippet),
    bodyHtml: text(message.body_html),
    hasFullBody: Boolean(text(message.body_text) || text(message.body_html)),
    preview: text(message.snippet) || text(message.preview_text),
    unread: hasUnreadLabel(labels),
  };
}

function gmailThreadAction(mutation: MutationLike): string {
  if (mutation.operation === 'gmail.archive_threads') return 'Archive';
  if (mutation.operation === 'gmail.unarchive_threads') return 'Move to inbox';
  const payload = asRecord(mutation.payload);
  const add = [...list(payload.add_label_ids), ...list(payload.add_labels)];
  const remove = [...list(payload.remove_label_ids), ...list(payload.remove_labels)];
  return [add.length ? `Add labels: ${add.join(', ')}` : '', remove.length ? `Remove labels: ${remove.join(', ')}` : ''].filter(Boolean).join(' · ') || 'Change labels';
}

export function gmailThreadReviews(mutations: MutationLike[]): GmailThreadReview[] {
  const reviews: GmailThreadReview[] = [];
  for (const mutation of mutations ?? []) {
    if (!isGmailThreadMutation(mutation)) continue;
    const preview = asRecord(mutation.preview);
    const payloadThreadIDs = list(asRecord(mutation.payload).thread_ids);
    const previews = records(preview.threads);
    // The payload is the action boundary. Missing previews must not hide any
    // affected thread, or make a multi-thread skip look like a single-thread one.
    const threads = payloadThreadIDs.length
      ? [...new Set(payloadThreadIDs)].map((thread_id) => previews.find((thread) => text(thread.thread_id) === thread_id) ?? { thread_id })
      : previews;
    for (const thread of threads) {
      const rawLabels = list(thread.labels);
      const labels = rawLabels.map(formatGmailLabel).filter(Boolean);
      const messages = records(thread.messages);
      const messageLabels = messages.flatMap((message) => list(message.label_ids));
      const address = text(thread.latest_from_address);
      const senderName = gmailSenderName(thread.latest_from_name, address, text(thread.subject));
      const threadId = text(thread.thread_id);
      const url = gmailThreadUrl(text(mutation.account), threadId);
      reviews.push({
        key: `${text(mutation.id)}:${threadId}`,
        mutationId: text(mutation.id),
        action: gmailThreadAction(mutation),
        error: text(asRecord(mutation).error),
        mutationStatus: text(mutation.status) || 'pending_review',
        threadsInMutation: Math.max(threads.length, 1),
        account: text(mutation.account),
        threadId,
        subject: text(thread.subject) || '(no subject)',
        senderName,
        senderAddress: address,
        preview: text(thread.latest_preview),
        latestAt: text(thread.latest_at),
        messageCount: count(thread.message_count) || messages.length || 1,
        labels,
        unread: hasUnreadLabel(rawLabels) || hasUnreadLabel(messageLabels),
        automated: looksAutomatedSender(address, senderName, labels),
        removed: text(mutation.status) === 'rejected' || text(mutation.status) === 'removed' || text(mutation.status) === 'skipped',
        restorable: text(mutation.status) === 'rejected' && text(asRecord(mutation).error) === REMOVED_DURING_REVIEW,
        open: url ? { url, label: 'Superhuman' } : null,
        messages: messages.map(gmailReviewMessage),
      });
    }
  }
  return reviews.sort((a, b) => (a.latestAt < b.latestAt ? 1 : a.latestAt > b.latestAt ? -1 : 0));
}

// The server's error on a mutation the reviewer dropped (RemoveMutation); the
// only kind of rejection RestoreMutation takes back.
export const REMOVED_DURING_REVIEW = 'removed during review';

export type GmailThreadToggle = {
  state: 'included' | 'kept' | 'static';
  label: string;
  accessibilityLabel: string;
  // Asked first only when one tap would keep several threads.
  confirm: string | null;
};

// The row's action is the control: in a pending batch it reads "Archive" while
// the thread is in the batch and "Keep in inbox" once it is out, and a tap
// flips it. Measured from the 2026-10-11 screen recording, keeping one thread
// took a tap to expand, a scroll past its body to find the button, and a
// confirm; a mistaken keep could not be taken back at all.
export function gmailThreadToggle(review: GmailThreadReview, pending: boolean): GmailThreadToggle {
  const archive = review.action === 'Archive';
  const live = review.mutationStatus === 'pending_review' && !review.removed;
  if (pending && live) {
    const count = review.threadsInMutation;
    return {
      state: 'included',
      label: review.action,
      accessibilityLabel: archive ? 'Will archive. Tap to keep in inbox.' : `Will apply: ${review.action}. Tap to skip.`,
      confirm: count > 1
        ? (archive ? `Keep ${count} threads in the inbox? They archive together in this request.` : `Skip this action on ${count} threads? They change together in this request.`)
        : null,
    };
  }
  if (pending && review.restorable) {
    return {
      state: 'kept',
      label: archive ? 'Keep in inbox' : 'Skipped',
      accessibilityLabel: archive ? 'Kept in inbox. Tap to archive with the rest.' : `Skipped. Tap to apply: ${review.action}.`,
      confirm: null,
    };
  }
  return { state: 'static', label: review.removed ? (archive ? 'Kept in inbox' : 'Skipped') : review.action, accessibilityLabel: '', confirm: null };
}

// Which threads a scope shows. "All" is every thread in the request, the kept
// ones included and marked in place: hiding a thread the moment it is kept
// would take away the control that puts it back. The narrower chips are about
// what will run, so they leave kept threads to "Skipped".
export function gmailVisibleThreads(reviews: GmailThreadReview[], scope: 'all' | 'unread' | 'automated' | 'kept', query: string): GmailThreadReview[] {
  const needle = query.trim().toLowerCase();
  return reviews.filter((review) => {
    if (scope === 'kept' && !review.removed) return false;
    if ((scope === 'unread' || scope === 'automated') && review.removed) return false;
    if (scope === 'unread' && !review.unread) return false;
    if (scope === 'automated' && !review.automated) return false;
    if (!needle) return true;
    return [review.senderName, review.senderAddress, review.subject, review.preview, review.account]
      .filter(Boolean).join(' ').toLowerCase().includes(needle);
  });
}

export type GmailBatchSummary = {
  verb: string;
  effect: string;
  threadCount: number;
  keptCount: number;
  automatedCount: number;
  unreadCount: number;
  accounts: { account: string; count: number }[];
};

export function gmailBatchSummary(mutations: MutationLike[], reviews: GmailThreadReview[]): GmailBatchSummary {
  const operations = new Set((mutations ?? []).filter(isGmailThreadMutation).map((mutation) => mutation.operation));
  const mixed = operations.size > 1;
  const operation = text((mutations ?? []).find(isGmailThreadMutation)?.operation);
  const live = reviews.filter((review) => !review.removed);
  const accounts: { account: string; count: number }[] = [];
  for (const review of live) {
    const found = accounts.find((entry) => entry.account === review.account);
    if (found) found.count += 1;
    else accounts.push({ account: review.account, count: 1 });
  }
  const noun = live.length === 1 ? 'this thread' : 'these threads';
  const verb = mixed ? 'Review' : operation === 'gmail.unarchive_threads' ? 'Unarchive' : operation === 'gmail.modify_thread_labels' ? 'Relabel' : 'Archive';
  const effect = mixed ? 'Applies the action shown on each thread.' : operation === 'gmail.unarchive_threads'
    ? `Puts ${noun} back in the Inbox.`
    : operation === 'gmail.modify_thread_labels'
      ? `Changes the labels on ${noun}. Review the additions and removals on each thread.`
      : `Takes ${noun} out of the Inbox. Nothing is deleted, and search still finds them.`;
  return {
    verb,
    effect,
    threadCount: live.length,
    keptCount: reviews.length - live.length,
    automatedCount: live.filter((review) => review.automated).length,
    unreadCount: live.filter((review) => review.unread).length,
    accounts,
  };
}

// A request is read a page at a time, so a summary of the threads on screen
// is not a summary of the request: the headline counts come from the server's
// whole-request counts until every page is loaded.
export function gmailRequestSummary(request: RequestLike, reviews: GmailThreadReview[]): GmailBatchSummary {
  const mutations = request.mutations ?? [];
  const summary = gmailBatchSummary(mutations, reviews);
  if (!requestIsPartial(request) || typeof request.pending_mutation_count !== 'number') return summary;
  const total = request.mutation_count ?? mutations.length;
  return { ...summary, threadCount: request.pending_mutation_count, keptCount: Math.max(0, total - request.pending_mutation_count) };
}

// Threads group by the day they last moved, newest first — the order mail is
// read in, and the one grouping that invents nothing.
export function gmailThreadDayGroups(reviews: GmailThreadReview[], now = new Date()): { key: string; label: string; data: GmailThreadReview[] }[] {
  const groups: { key: string; label: string; data: GmailThreadReview[] }[] = [];
  for (const review of reviews) {
    // Keyed by the LOCAL day, not the UTC prefix of the timestamp: an 02:12Z
    // message is the previous evening in New York, and keying on the string
    // splits one day into two sections that then carry the same label.
    const key = localDayKey(review.latestAt);
    let group = groups.find((candidate) => candidate.key === key);
    if (!group) {
      group = { key, label: reviewDayLabel(review.latestAt, now), data: [] };
      groups.push(group);
    }
    group.data.push(review);
  }
  return groups;
}

export function reviewDayLabel(iso: string, now = new Date()): string {
  const date = new Date(iso);
  if (!iso || Number.isNaN(date.getTime())) return 'Unknown date';
  const days = Math.round((startOfDay(now).getTime() - startOfDay(date).getTime()) / 86400000);
  if (days === 0) return 'Today';
  if (days === 1) return 'Yesterday';
  if (days > 1 && days < 7) return date.toLocaleDateString(undefined, { weekday: 'long' });
  return date.toLocaleDateString(undefined, { weekday: 'short', month: 'short', day: 'numeric' });
}

function startOfDay(date: Date): Date {
  return new Date(date.getFullYear(), date.getMonth(), date.getDate());
}

function localDayKey(iso: string): string {
  const date = new Date(iso);
  if (!iso || Number.isNaN(date.getTime())) return 'unknown';
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, '0')}-${String(date.getDate()).padStart(2, '0')}`;
}

// The Gmail thread the row is about, opened in Superhuman (where Zach reads
// mail) in the account it belongs to. Superhuman's /<account>/thread/<id>
// form addresses the mailbox by address, which is what makes a link correct
// when several accounts are signed in; its thread id is Gmail's.
export function gmailThreadUrl(account: string, threadId: string): string {
  const id = text(threadId);
  if (!id) return '';
  const mailbox = text(account);
  const prefix = mailbox ? `https://mail.superhuman.com/${encodeURIComponent(mailbox).replace(/%40/g, '@')}` : 'https://mail.superhuman.com';
  return `${prefix}/thread/${encodeURIComponent(id)}`;
}

// --- contacts review -------------------------------------------------------
//
// A contact mutation is a Google People `Person` body. Rendered as JSON it
// is forty lines per card, and a batch of twelve was approved by scrolling
// past the first one. These helpers turn one operation into the card a
// reviewer actually judges — the name, who they are, how to reach them, the
// note that says why the agent thinks they belong in the address book — and,
// for an update, the before → after of exactly the fields the mask touches.
// A masked field with no incoming value is a WIPE, which is the one thing the
// raw payload never says out loud.

export const CONTACT_OPERATIONS = ['contacts.batch_mutation', 'google_people.contacts'];

export function isContactMutation(mutation: MutationLike): boolean {
  return mutation.provider === 'google_people' || CONTACT_OPERATIONS.includes(mutation.operation ?? '');
}

export type ContactOp = 'create_contact' | 'update_contact' | 'delete_contact';

export type ContactReviewPoint = {
  kind: 'email' | 'phone' | 'url' | 'address';
  label: string;
  value: string;
};

export type ContactFieldChange = {
  field: string;
  label: string;
  before: string;
  after: string;
  kind: 'changed' | 'unchanged' | 'cleared';
};

export type ContactOperationReview = {
  op: ContactOp;
  verb: 'Create' | 'Update' | 'Delete';
  name: string;
  nickname: string;
  role: string;
  points: ContactReviewPoint[];
  note: string;
  resourceName: string;
  effect: string;
  warning: string;
  changes: ContactFieldChange[];
  raw: Record<string, unknown>;
};

const CONTACT_FIELD_LABELS: Record<string, string> = {
  names: 'Name',
  nicknames: 'Nickname',
  emailAddresses: 'Email',
  phoneNumbers: 'Phone',
  organizations: 'Organization',
  biographies: 'Note',
  urls: 'Website',
  addresses: 'Address',
  birthdays: 'Birthday',
  events: 'Event',
  relations: 'Relation',
  occupations: 'Occupation',
  locations: 'Location',
  interests: 'Interest',
  memberships: 'Group',
  userDefined: 'Custom field',
  imClients: 'IM',
  genders: 'Gender',
  locales: 'Locale',
  externalIds: 'External id',
  clientData: 'Client data',
  miscKeywords: 'Keyword',
  calendarUrls: 'Calendar',
  sipAddresses: 'SIP',
};

export function contactFieldLabel(field: string): string {
  return CONTACT_FIELD_LABELS[field] ?? field;
}

function canonicalContactOp(value: string): ContactOp | '' {
  switch (value) {
    case 'create':
    case 'create_contact':
      return 'create_contact';
    case 'update':
    case 'update_contact':
      return 'update_contact';
    case 'delete':
    case 'delete_contact':
      return 'delete_contact';
    default:
      return '';
  }
}

function recordList(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value) ? value.map(asRecord).filter((item) => Object.keys(item).length > 0) : [];
}

function personName(person: Record<string, unknown>): string {
  for (const name of recordList(person.names)) {
    const display = text(name.displayName) || text(name.unstructuredName);
    if (display) return display;
    const parts = [text(name.honorificPrefix), text(name.givenName), text(name.middleName), text(name.familyName), text(name.honorificSuffix)].filter(Boolean);
    if (parts.length) return parts.join(' ');
  }
  return '';
}

function organizationSummary(org: Record<string, unknown>): string {
  const title = text(org.title);
  const name = text(org.name);
  const department = text(org.department);
  const where = [name, department].filter(Boolean).join(', ');
  return [title, where].filter(Boolean).join(', ');
}

function personRole(person: Record<string, unknown>): string {
  for (const org of recordList(person.organizations)) {
    const title = text(org.title);
    const name = text(org.name);
    if (title || name) return [title, name].filter(Boolean).join(' · ');
  }
  return '';
}

function contactPoints(person: Record<string, unknown>): ContactReviewPoint[] {
  const points: ContactReviewPoint[] = [];
  const push = (kind: ContactReviewPoint['kind'], items: Record<string, unknown>[], ...valueKeys: string[]) => {
    for (const item of items) {
      let value = '';
      for (const key of valueKeys) {
        value = text(item[key]);
        if (value) break;
      }
      if (!value) continue;
      points.push({ kind, label: text(item.formattedType) || text(item.type), value });
    }
  };
  push('email', recordList(person.emailAddresses), 'value');
  push('phone', recordList(person.phoneNumbers), 'value', 'canonicalForm');
  push('url', recordList(person.urls), 'value');
  push('address', recordList(person.addresses), 'formattedValue', 'streetAddress', 'city');
  return points;
}

// Summarise one Person field for a diff row. Every People field is a list of
// typed entries, so the row reads as "a; b" when there is more than one.
export function contactFieldSummary(value: unknown): string {
  if (value === null || value === undefined) return '';
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') return String(value).trim();
  const items = Array.isArray(value) ? value : [value];
  return items
    .map((item) => {
      if (typeof item !== 'object' || item === null) return text(item);
      const record = asRecord(item);
      if ('title' in record || 'department' in record || ('name' in record && !('value' in record))) {
        const org = organizationSummary(record);
        if (org) return org;
      }
      const name = personName({ names: [record] });
      if (name) return name;
      for (const key of ['value', 'canonicalForm', 'formattedValue', 'text', 'name', 'date']) {
        const found = key === 'date' ? dateSummary(record[key]) : text(record[key]);
        if (found) return found;
      }
      return JSON.stringify(record);
    })
    .filter(Boolean)
    .join('; ');
}

function dateSummary(value: unknown): string {
  const date = asRecord(value);
  const parts = [date.year, date.month, date.day].map((part) => (typeof part === 'number' ? String(part).padStart(2, '0') : ''));
  return parts.some(Boolean) ? parts.filter(Boolean).join('-') : '';
}

function contactWarning(op: ContactOp, preview: Record<string, unknown>): string {
  if (op === 'create_contact') return '';
  if (preview.contact_found === false) return 'This contact is not in the synced Google Contacts copy, so the change cannot be previewed.';
  if (preview.etag_is_current === false) return 'This contact changed since this was proposed, so the change will be refused. Re-propose it against the current contact.';
  return '';
}

function contactOperations(mutation: MutationLike): { operation: Record<string, unknown>; preview: Record<string, unknown> }[] {
  const operations = recordList(asRecord(mutation.payload).operations);
  const previews = recordList(asRecord(mutation.preview).operations);
  if (operations.length === 0 && previews.length === 0) return [];
  const source = operations.length ? operations : previews;
  return source.map((operation, index) => {
    const byIndex = previews.find((preview) => preview.op_index === index);
    return { operation, preview: byIndex ?? previews[index] ?? {} };
  });
}

export function contactMutationReview(mutation: MutationLike): ContactOperationReview[] {
  return contactOperations(mutation).map(({ operation, preview }) => {
    const op = canonicalContactOp(text(operation.op) || text(preview.op)) || 'create_contact';
    const person = asRecord(operation.person ?? operation.after ?? preview.person ?? preview.after);
    const before = asRecord(preview.before);
    const resourceName = text(operation.resource_name) || text(preview.resource_name) || text(person.resourceName);
    const subject = op === 'delete_contact' ? before : person;
    const name = personName(subject) || personName(before);
    const points = contactPoints(subject);
    const note = recordList(subject.biographies).map((bio) => text(bio.value)).filter(Boolean).join('\n\n');
    const nickname = recordList(subject.nicknames).map((nick) => text(nick.value)).filter(Boolean)[0] ?? '';

    const changes: ContactFieldChange[] = [];
    let effect = '';
    if (op === 'update_contact') {
      const cleared = new Set(stringList(operation.clear_person_fields ?? preview.clear_person_fields));
      const after = asRecord(preview.after ?? operation.person);
      const fields = stringList(operation.update_person_fields ?? preview.update_person_fields);
      for (const field of fields) {
        const beforeValue = contactFieldSummary(before[field]);
        const afterValue = contactFieldSummary(after[field]);
        const kind: ContactFieldChange['kind'] = cleared.has(field) ? 'cleared' : beforeValue === afterValue ? 'unchanged' : 'changed';
        changes.push({ field, label: contactFieldLabel(field), before: beforeValue, after: kind === 'cleared' ? '' : afterValue, kind });
      }
      const replaced = changes.filter((change) => change.kind !== 'cleared').map((change) => change.label);
      const wiped = changes.filter((change) => change.kind === 'cleared').map((change) => change.label);
      const sentences = [];
      if (replaced.length) sentences.push(`Replaces ${replaced.join(', ')}.`);
      if (wiped.length) sentences.push(`Clears ${wiped.join(', ')} — the current value is deleted.`);
      effect = sentences.join(' ') || 'Updates the selected fields.';
    } else if (op === 'delete_contact') {
      effect = 'Deletes this contact from Google Contacts.';
    } else {
      effect = 'Creates a new Google Contact.';
    }

    return {
      op,
      verb: op === 'create_contact' ? 'Create' : op === 'update_contact' ? 'Update' : 'Delete',
      name: name || points[0]?.value || resourceName || 'Unnamed contact',
      nickname,
      role: personRole(subject) || (op !== 'create_contact' ? personRole(before) : ''),
      points,
      note,
      resourceName,
      effect,
      warning: contactWarning(op, preview),
      changes,
      raw: operation,
    };
  });
}

export type ContactBatchSummary = {
  create: number;
  update: number;
  delete: number;
  running: number;
  verb: 'Create' | 'Update' | 'Delete' | 'Approve';
};

// The approve button says what approving does. A batch that is all creates
// reads "Create 12"; a mixed one falls back to "Approve".
export function contactBatchSummary(mutations: MutationLike[]): ContactBatchSummary {
  const summary: ContactBatchSummary = { create: 0, update: 0, delete: 0, running: 0, verb: 'Approve' };
  for (const mutation of mutations) {
    if (mutation.status !== 'pending_review') continue;
    for (const review of contactMutationReview(mutation)) {
      summary.running += 1;
      if (review.op === 'create_contact') summary.create += 1;
      else if (review.op === 'update_contact') summary.update += 1;
      else summary.delete += 1;
    }
  }
  const kinds = (['create', 'update', 'delete'] as const).filter((kind) => summary[kind] > 0);
  if (kinds.length === 1) summary.verb = kinds[0] === 'create' ? 'Create' : kinds[0] === 'update' ? 'Update' : 'Delete';
  return summary;
}

// --- apple contacts review -------------------------------------------------
//
// An Apple Contacts mutation names cards by id and carries only the fields it
// touches; the app's read path adds every named card's current row under
// preview.contact.cards. These helpers reuse the Google contact card's
// vocabulary — points to reach the person, before → after rows per field —
// so both address books review the same way, and they say the destructive
// things out loud: a merge deletes cards, `remove` drops values, `note`
// replaces the note.

export const APPLE_CONTACT_OPERATIONS = ['apple_contacts.create_contact', 'apple_contacts.update_contact', 'apple_contacts.merge_contacts'];

export function isAppleContactsMutation(mutation: MutationLike): boolean {
  return mutation.provider === 'apple_contacts' || APPLE_CONTACT_OPERATIONS.includes(mutation.operation ?? '');
}

export type AppleContactOp = 'create' | 'update' | 'merge';

export type AppleContactCard = {
  cardId: string;
  missing: boolean;
  kept: boolean;
  name: string;
  role: string;
  points: ContactReviewPoint[];
  note: string;
  addresses: string[];
  hasPhoto: boolean;
  // From preview.merge_check, for a card a merge would delete: what it shares
  // with the kept card, and the fields it spells differently, which the merge
  // keeps in the kept card's note.
  shared: string[];
  conflicts: string[];
};

export type AppleContactsReview = {
  op: AppleContactOp;
  verb: 'Create' | 'Update' | 'Merge';
  name: string;
  nickname: string;
  role: string;
  points: ContactReviewPoint[];
  note: string;
  appendNote: string;
  removed: ContactReviewPoint[];
  changes: ContactFieldChange[];
  cards: AppleContactCard[];
  deletedCount: number;
  effect: string;
  warning: string;
  // Why the merge will stop without deleting anything (the merge rule,
  // re-applied when the request was read); empty when it will run.
  mergeProblems: string[];
  destructive: string[];
  raw: Record<string, unknown>;
};

const APPLE_SCALAR_FIELDS: [string, string][] = [
  ['given_name', 'First name'],
  ['family_name', 'Last name'],
  ['middle_name', 'Middle name'],
  ['nickname', 'Nickname'],
  ['organization', 'Organization'],
  ['job_title', 'Title'],
  ['department', 'Department'],
];

function appleEntryPoints(kind: ContactReviewPoint['kind'], value: unknown): ContactReviewPoint[] {
  return recordList(value)
    .map((entry) => ({ kind, label: text(entry.label), value: text(entry.value) || text(entry.canonicalForm) }))
    .filter((point) => point.value);
}

function appleContactPoints(contact: Record<string, unknown>): ContactReviewPoint[] {
  return [...appleEntryPoints('email', contact.emails), ...appleEntryPoints('phone', contact.phones), ...appleEntryPoints('url', contact.urls)];
}

function appleContactName(contact: Record<string, unknown>, allowOrganization: boolean): string {
  const personal = [text(contact.given_name), text(contact.middle_name), text(contact.family_name)].filter(Boolean).join(' ');
  // A company card has no personal name; only a CREATE may fall back to the
  // organization, or an update that merely tags someone "Hack Club" would be
  // titled Hack Club.
  return personal || (allowOrganization ? text(contact.organization) : '');
}

function appleContactRole(contact: Record<string, unknown>): string {
  return [text(contact.job_title), text(contact.organization)].filter(Boolean).join(' · ');
}

function appleCard(row: Record<string, unknown>, keepCardId: string, rule: Record<string, unknown>): AppleContactCard {
  const cardId = text(row.card_id);
  return {
    cardId,
    missing: row.missing === true,
    kept: Boolean(keepCardId) && cardId === keepCardId,
    name: text(row.display_name),
    role: appleContactRole(row),
    points: appleContactPoints(row),
    note: text(row.note),
    addresses: stringList(row.addresses),
    hasPhoto: row.has_photo === true,
    shared: [...stringList(rule.shared_emails).map((value) => `email ${value}`), ...stringList(rule.shared_phones).map((value) => `phone ${value}`)],
    conflicts: recordList(rule.conflicts).map((conflict) => `${text(conflict.label)} ${text(conflict.other)} (the kept card has ${text(conflict.kept)})`),
  };
}

function pointKey(point: ContactReviewPoint): string {
  if (point.kind === 'phone') return point.value.replace(/\D/g, '').slice(-10);
  return point.value.toLowerCase();
}

export function appleContactsReview(mutation: MutationLike): AppleContactsReview {
  const preview = asRecord(asRecord(mutation.preview).contact);
  const payload = asRecord(mutation.payload);
  const contact = asRecord(preview.contact ?? payload.contact);
  const opText = text(preview.action) || (mutation.operation ?? '').replace('apple_contacts.', '').replace('_contact', '').replace('_contacts', '');
  const op: AppleContactOp = opText === 'create' ? 'create' : opText === 'merge' ? 'merge' : 'update';
  const keepCardId = text(preview.keep_card_id ?? payload.keep_card_id);
  const cardId = text(preview.card_id ?? payload.card_id);
  const check = asRecord(preview.merge_check);
  const rules = new Map(recordList(check.cards).map((rule) => [text(rule.card_id), rule]));
  const cards = recordList(preview.cards).map((row) => appleCard(row, keepCardId, rules.get(text(row.card_id)) ?? {}));
  const mergeProblems = op === 'merge' ? stringList(check.problems) : [];
  // A merge shows the kept card first whatever order the server sent.
  cards.sort((a, b) => Number(b.kept) - Number(a.kept));
  const current = op === 'create' ? undefined : cards.find((card) => (op === 'merge' ? card.kept : card.cardId === cardId)) ?? cards[0];
  const currentRow = current && !current.missing ? recordList(preview.cards).find((row) => text(row.card_id) === current.cardId) ?? {} : {};

  const points = appleContactPoints(contact);
  const removeSpec = asRecord(preview.remove ?? payload.remove);
  const removed: ContactReviewPoint[] = [
    ...stringList(removeSpec.emails).map((value) => ({ kind: 'email' as const, label: '', value })),
    ...stringList(removeSpec.phones).map((value) => ({ kind: 'phone' as const, label: '', value })),
    ...stringList(removeSpec.urls).map((value) => ({ kind: 'url' as const, label: '', value })),
  ];

  const changes: ContactFieldChange[] = [];
  if (op !== 'create') {
    for (const [field, label] of APPLE_SCALAR_FIELDS) {
      const after = text(contact[field]);
      if (!after) continue;
      const before = text(currentRow[field]) || (field === 'given_name' || field === 'family_name' ? '' : text(currentRow[field]));
      changes.push({ field, label, before, after, kind: before === after ? 'unchanged' : 'changed' });
    }
    if (text(contact.note)) {
      changes.push({ field: 'note', label: 'Note', before: text(currentRow.note), after: text(contact.note), kind: 'changed' });
    }
  }

  const noteReplaced = op !== 'create' && Boolean(text(contact.note));
  const destructive: string[] = [];
  if (removed.length) destructive.push(`${removed.length} value${removed.length === 1 ? '' : 's'} removed from the card`);
  if (noteReplaced) destructive.push('the note is replaced, not appended');
  const deletedCount = op === 'merge' ? Math.max(stringList(preview.merge_card_ids ?? payload.merge_card_ids).length, cards.filter((card) => !card.kept).length) : 0;
  if (deletedCount) destructive.push(`${deletedCount} card${deletedCount === 1 ? '' : 's'} deleted after the merge`);

  let warning = '';
  const missing = cards.filter((card) => card.missing);
  if (missing.length) {
    warning = op === 'merge'
      ? `${missing.length} of the cards to merge ${missing.length === 1 ? 'is' : 'are'} no longer in the synced address book; the merge will fail on that card.`
      : 'This card is not in the synced Apple Contacts copy, so the change cannot be previewed.';
  }

  const proposedName = appleContactName(contact, op === 'create');
  const name = proposedName || current?.name || (op === 'create' ? points[0]?.value : '') || cardId || keepCardId || 'Unnamed contact';
  const role = appleContactRole(contact) || current?.role || '';
  const effect = op === 'create'
    ? 'Creates a new card in Apple Contacts on the Mac; iCloud syncs it everywhere.'
    : op === 'merge'
      ? `Copies every email, phone and website onto the kept card, fills its empty fields, keeps any name or job field that differs in its note, then deletes the other ${deletedCount === 1 ? 'card' : `${deletedCount} cards`}. It stops without deleting anything if a card shares no email or phone with the kept card, or holds an address, date or photo it cannot copy.`
      : 'Sets the listed fields and adds the listed emails, phones and websites. Everything else on the card stays as it is.';

  return {
    op,
    verb: op === 'create' ? 'Create' : op === 'merge' ? 'Merge' : 'Update',
    name,
    nickname: text(contact.nickname),
    role,
    points,
    note: text(contact.note),
    appendNote: text(contact.append_note),
    removed,
    changes,
    cards,
    deletedCount,
    effect,
    warning,
    mergeProblems,
    destructive,
    raw: payload,
  };
}

// Whether a proposed point is already on the card, so the row can say "already
// there" instead of implying a duplicate will be added.
export function appleContactPointExists(point: ContactReviewPoint, cards: AppleContactCard[]): boolean {
  const key = pointKey(point);
  return cards.some((card) => card.points.some((existing) => existing.kind === point.kind && pointKey(existing) === key));
}

export type AppleContactsBatchSummary = {
  create: number;
  update: number;
  merge: number;
  running: number;
  verb: 'Create' | 'Update' | 'Merge' | 'Approve';
};

export function appleContactsBatchSummary(mutations: MutationLike[]): AppleContactsBatchSummary {
  const summary: AppleContactsBatchSummary = { create: 0, update: 0, merge: 0, running: 0, verb: 'Approve' };
  for (const mutation of mutations) {
    if (mutation.status !== 'pending_review' || !isAppleContactsMutation(mutation)) continue;
    summary.running += 1;
    summary[appleContactsReview(mutation).op] += 1;
  }
  const kinds = (['create', 'update', 'merge'] as const).filter((kind) => summary[kind] > 0);
  if (kinds.length === 1) summary.verb = kinds[0] === 'create' ? 'Create' : kinds[0] === 'update' ? 'Update' : 'Merge';
  return summary;
}

// --- gmail.send_email: the composer -----------------------------------------
//
// The server computes the reviewer's model of an email once (api "email":
// delivery mode, every variant with the selected one marked, each body split
// into editable part / signature / quoted thread, the thread replied to). The
// phone edits the editable part as plain text, so it reads the *_text halves
// and assembles the body back the same way the web editor does.

export function isGmailSendEmailMutation(mutation: MutationLike): boolean {
  return text(mutation.provider) === 'gmail' && text(mutation.operation) === 'gmail.send_email';
}

// data_base64 comes with the file itself (getEmailAttachment), or from a server
// that does not leave it out of the review.
export type GmailEmailAttachment = { filename: string; content_type: string; size_bytes?: number; data_base64?: string };

export type GmailEmailVariant = {
  attachments: GmailEmailAttachment[];
  id: string;
  title: string;
  selected: boolean;
  from: string;
  to: string[];
  cc: string[];
  bcc: string[];
  subject: string;
  editorHTML: string;
  signatureHTML: string;
  signatureText: string;
  quotedHTML: string;
  quotedText: string;
  replyToThreadId: string;
  inReplyTo: string;
};

export type GmailEmailReplyThread = { threadId: string; subject: string; messages: GmailReviewMessage[] };

// A forward (email.forward, email_view.go) names the original and the files
// the executor re-sends from Gmail with it; the forwarded text itself is the
// body's quoted part, and the files are not editable in review.
export type GmailEmailForward = { heading: string; filesText: string; quoteLabel: string };

export type GmailEmailReview = {
  deliveryMode: 'send' | 'draft';
  hasVariants: boolean;
  selectedVariantId: string;
  variants: GmailEmailVariant[];
  replyThreads: GmailEmailReplyThread[];
  forward: GmailEmailForward | null;
};

function gmailEmailForward(raw: unknown): GmailEmailForward | null {
  const forward = asRecord(raw);
  if (!text(forward.message_id)) return null;
  const subject = text(forward.subject);
  const from = text(forward.from);
  const files = records(forward.attachments).map((file) => text(file.filename)).filter(Boolean);
  return {
    heading: `Forwarding ${subject ? `\u201c${subject}\u201d` : 'a message'}${from ? ` from ${from}` : ''}`,
    filesText: files.length
      ? `Also sends the original's ${files.length} attachment${files.length === 1 ? '' : 's'}: ${files.join(', ')}`
      : 'The original has no attachments.',
    quoteLabel: 'forwarded message',
  };
}

// A plain-text rendering of an HTML fragment, the same reduction the server's
// htmlFragmentText makes: block and line-break tags become newlines, every
// other tag is dropped, entities are decoded, blank lines are removed.
function htmlFragmentText(value: string): string {
  const withBreaks = value.replace(/\r\n/g, '\n').replace(/<(br\b[^>]*|\/div\s*|\/p\s*)>/gi, '\n').replace(/<[^>]*>/g, '');
  return decodeHTMLEntities(withBreaks).split('\n').map((line) => line.trim()).filter(Boolean).join('\n');
}

function decodeHTMLEntities(value: string): string {
  const named: Record<string, string> = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: '\u00a0' };
  return value.replace(/&(#x[0-9a-f]+|#\d+|[a-z]+);/gi, (match, code: string) => {
    if (code[0] === '#') {
      const point = code[1] === 'x' || code[1] === 'X' ? Number.parseInt(code.slice(2), 16) : Number.parseInt(code.slice(1), 10);
      return Number.isFinite(point) ? String.fromCodePoint(point) : match;
    }
    return named[code.toLowerCase()] ?? match;
  });
}

function gmailEmailVariant(raw: Record<string, unknown>, fallback: { id: string; title: string; selected: boolean }): GmailEmailVariant {
  const rawBodyText = text(raw.body_text);
  const editorHTML = text(raw.editor_html) || (rawBodyText ? emailPlainTextToHTML(rawBodyText) : '');
  const signatureHTML = text(raw.signature_html);
  return {
    id: text(raw.id) || fallback.id,
    title: text(raw.title) || fallback.title,
    selected: typeof raw.selected === 'boolean' ? raw.selected : fallback.selected,
    attachments: records(raw.attachments).map((a) => ({ filename: text(a.filename), content_type: text(a.content_type), ...(typeof a.data_base64 === 'string' ? { data_base64: a.data_base64 } : { size_bytes: Number(a.size_bytes) || 0 }) })),
    from: text(raw.from),
    to: list(raw.to),
    cc: list(raw.cc),
    bcc: list(raw.bcc),
    subject: text(raw.subject),
    editorHTML,
    signatureHTML,
    signatureText: typeof raw.signature_text === 'string' ? raw.signature_text.trim() : htmlFragmentText(signatureHTML),
    quotedHTML: text(raw.quoted_html),
    quotedText: text(raw.quoted_text),
    replyToThreadId: text(raw.reply_to_thread_id),
    inReplyTo: text(raw.in_reply_to),
  };
}

export function gmailEmailReview(mutation: MutationLike): GmailEmailReview {
  const email = asRecord(mutation.email);
  const payload = asRecord(mutation.payload);
  // A row that arrived without the server view (an older server, a list
  // page) still has its stored message; the split parts are simply empty.
  const message = Object.keys(email).length ? asRecord(email.message) : { ...asRecord(payload.message), editor_html: '' };
  const rawVariants = records(email.variants);
  const hasVariants = email.has_variants === true && rawVariants.length > 1;
  const variants = hasVariants
    ? rawVariants.map((variant, index) => gmailEmailVariant(variant, { id: `variant_${index + 1}`, title: `Version ${index + 1}`, selected: false }))
    : [gmailEmailVariant(message, { id: '', title: '', selected: true })];
  const mode = text(email.delivery_mode) || text(payload.delivery_mode);
  return {
    deliveryMode: mode === 'draft' ? 'draft' : 'send',
    hasVariants,
    selectedVariantId: hasVariants ? (variants.find((variant) => variant.selected) ?? variants[0]).id : '',
    variants,
    replyThreads: records(email.reply_threads).map((thread) => ({
      threadId: text(thread.thread_id),
      subject: text(thread.subject),
      messages: records(thread.messages).map(gmailReviewMessage),
    })),
    forward: gmailEmailForward(email.forward),
  };
}

function escapeHTML(value: string): string {
  return value.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&#34;').replace(/'/g, '&#39;');
}

// The server's emailPlainTextToHTML, so text typed on the phone is stored in
// Gmail's composer shape (a <div> per line, <div><br></div> per blank line),
// the same shape the server produces from body_text.
export function emailPlainTextToHTML(value: string): string {
  const lines = value.replace(/\r\n/g, '\n').split('\n');
  while (lines.length && !lines[0].trim()) lines.shift();
  while (lines.length && !lines[lines.length - 1].trim()) lines.pop();
  if (!lines.length) return '<div><br></div>';
  return lines.map((line) => {
    const trimmed = line.replace(/[ \t]+$/, '');
    return trimmed.trim() ? `<div>${escapeHTML(trimmed)}</div>` : '<div><br></div>';
  }).join('');
}

const EMAIL_TEXT_BLOCKS = new Set(['div', 'li', 'tr', 'blockquote', 'ul', 'ol', 'table', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6']);

function htmlTagName(tag: string): { name: string; closing: boolean } {
  let body = tag.replace(/^</, '').replace(/>$/, '');
  const closing = body.startsWith('/');
  if (closing) body = body.slice(1);
  const end = body.search(/[ \t\n/]/);
  return { name: (end >= 0 ? body.slice(0, end) : body).toLowerCase(), closing };
}

// The server's htmlEmailText (email_html.go): the text a reader sees, with its
// paragraphs, numbered/bulleted lists, headings, and table rows.
export function htmlEmailText(value: string): string {
  const source = value.replace(/\r\n/g, '\n');
  const lower = source.toLowerCase();
  const lines: string[] = [];
  let current = '';
  let emptyLine = false;
  let softBlank = false;
  const listStack: { ordered: boolean; count: number }[] = [];
  const emit = (line: string) => {
    if (softBlank && lines.length && line !== '') lines.push('');
    softBlank = false;
    lines.push(line);
  };
  const pending = () => decodeHTMLEntities(current.split(/[ \n\t]+/).filter(Boolean).join(' ')).trim();
  const flush = (keepEmpty: boolean) => {
    const line = pending();
    current = '';
    if (line || keepEmpty) emit(line);
  };
  const nextClosesBlock = (from: number) => {
    const rest = lower.slice(from).replace(/^[ \t\n]+/, '');
    if (!rest.startsWith('</')) return false;
    const end = rest.indexOf('>');
    if (end < 0) return false;
    const { name } = htmlTagName(rest.slice(0, end + 1));
    return name === 'p' || EMAIL_TEXT_BLOCKS.has(name);
  };
  for (let index = 0; index < source.length;) {
    if (source[index] !== '<') {
      current += source[index];
      index += 1;
      continue;
    }
    const end = source.indexOf('>', index);
    if (end < 0) {
      current += source.slice(index);
      break;
    }
    const { name, closing } = htmlTagName(lower.slice(index, end + 1));
    index = end + 1;
    if (name === 'script' || name === 'style') {
      if (!closing) {
        const closeIdx = lower.indexOf(`</${name}`, index);
        if (closeIdx >= 0) {
          const closeEnd = source.indexOf('>', closeIdx);
          index = closeEnd >= 0 ? closeEnd + 1 : source.length;
        }
      }
      continue;
    }
    if (name === 'br') {
      if (nextClosesBlock(index)) {
        if (!pending()) emptyLine = true;
        continue;
      }
      flush(true);
    } else if (name === 'p' || /^h[1-6]$/.test(name) || name === 'blockquote') {
      if (!closing) {
        flush(false);
      } else {
        flush(emptyLine);
        emptyLine = false;
        softBlank = true;
      }
    } else if (name === 'ol' || name === 'ul') {
      flush(false);
      if (!closing) {
        if (listStack.length === 0 && lines.length) softBlank = true;
        listStack.push({ ordered: name === 'ol', count: 0 });
      } else {
        listStack.pop();
        if (listStack.length === 0) softBlank = true;
      }
    } else if (name === 'li') {
      if (!closing) {
        flush(false);
        if (listStack.length > 0) {
          const top = listStack[listStack.length - 1];
          top.count += 1;
          const indent = '  '.repeat(listStack.length - 1);
          current += top.ordered ? `${indent}${top.count}. ` : `${indent}- `;
        }
      } else {
        flush(emptyLine);
        emptyLine = false;
      }
    } else if ((name === 'td' || name === 'th') && closing) {
      if (pending()) current += '\t';
    } else if (EMAIL_TEXT_BLOCKS.has(name) && !closing) {
      flush(false);
    } else if (EMAIL_TEXT_BLOCKS.has(name)) {
      flush(emptyLine);
      emptyLine = false;
    }
  }
  flush(false);
  while (lines.length && lines[0] === '') lines.shift();
  while (lines.length && lines[lines.length - 1] === '') lines.pop();
  return lines.join('\n');
}

function normalizeEmailText(value: string): string {
  const lines = value.replace(/\r\n/g, '\n').split('\n').map((line) => line.replace(/\s+$/, ''));
  return lines.filter((line, index) => line.trim() !== '' || (index > 0 && index < lines.length - 1)).join('\n').trim();
}

// assembleEmailBody is the web editor's assembly (mutation_view.js): editor
// HTML, then signature, then the quoted thread, separated by an empty div
// (HTML) or a blank line (text). The server splits the stored body on exactly
// those seams the next time it builds the view, so the order is load-bearing.
export function assembleEmailBody(parts: { editorHTML: string; signatureHTML: string; signatureText: string; quotedHTML: string; quotedText: string }): { body_html: string; body_text: string } {
  const editorHTML = parts.editorHTML.trim();
  const editorText = htmlEmailText(editorHTML).replace(/\s+$/, '');
  const body_html = [editorHTML, parts.signatureHTML.trim(), parts.quotedHTML.trim()].filter(Boolean).join('<div><br></div>');
  const body_text = `${[editorText, normalizeEmailText(parts.signatureText), normalizeEmailText(parts.quotedText)].filter(Boolean).join('\n\n')}\n`;
  return { body_html, body_text };
}

export function splitEmailAddressList(value: string): string[] {
  const fields: string[] = [];
  let current = '';
  let inQuotes = false;
  let escaped = false;
  const flush = () => {
    const entry = current.trim();
    if (entry) fields.push(entry);
    current = '';
    inQuotes = false;
    escaped = false;
  };
  for (const ch of value) {
    if (ch === '\n' || ch === '\r') { flush(); continue; }
    if (escaped) { current += ch; escaped = false; continue; }
    if (ch === '\\' && inQuotes) { current += ch; escaped = true; continue; }
    if (ch === '"') { inQuotes = !inQuotes; current += ch; continue; }
    if (ch === ',' && !inQuotes) { flush(); continue; }
    current += ch;
  }
  flush();
  return fields;
}

export type GmailEmailEdits = { to: string; cc: string; bcc: string; subject: string; editorHTML: string; bodyEdited: boolean };

// An edit's fields, by their path in the stored payload.
export type EmailEditFields = {
  delivery_mode: 'send' | 'draft';
  selected_variant_id?: string;
  'message.to'?: string[];
  'message.cc'?: string[];
  'message.bcc'?: string[];
  'message.subject'?: string;
  'message.body_html'?: string;
  'message.body_text'?: string;
  editor_format?: 'html';
  body_edited?: boolean;
};
export type MessageEditFields = { text: string };
export type MutationEditFields = EmailEditFields | MessageEditFields;

// What an email edit sends, as the web composer does (mutation_messages.js):
// only what changed, over the version it was typed in. PDW keeps the rest, the
// files and the thread it answers among it.
export function gmailEmailEditFields(variant: GmailEmailVariant, edits: GmailEmailEdits, deliveryMode: 'send' | 'draft'): EmailEditFields {
  const shown = gmailEmailEditsFor(variant);
  const fields: EmailEditFields = { delivery_mode: deliveryMode };
  if (variant.id) fields.selected_variant_id = variant.id;
  if (edits.to !== shown.to) fields['message.to'] = splitEmailAddressList(edits.to);
  if (edits.cc !== shown.cc) fields['message.cc'] = splitEmailAddressList(edits.cc);
  if (edits.bcc !== shown.bcc) fields['message.bcc'] = splitEmailAddressList(edits.bcc);
  if (edits.subject !== shown.subject) fields['message.subject'] = edits.subject.trim();
  if (edits.bodyEdited) {
    const body = assembleEmailBody({
      editorHTML: edits.editorHTML,
      signatureHTML: variant.signatureHTML,
      signatureText: variant.signatureText,
      quotedHTML: variant.quotedHTML,
      quotedText: variant.quotedText,
    });
    fields['message.body_html'] = body.body_html;
    fields['message.body_text'] = body.body_text;
    fields.editor_format = 'html';
    fields.body_edited = true;
  }
  return fields;
}

export function gmailEmailEditsFor(variant: GmailEmailVariant): GmailEmailEdits {
  return {
    to: variant.to.join(', '),
    cc: variant.cc.join(', '),
    bcc: variant.bcc.join(', '),
    subject: variant.subject,
    editorHTML: variant.editorHTML,
    bodyEdited: false,
  };
}

// --- request lifecycle ------------------------------------------------------

export type RequestLifecycle = {
  // Present only when an agent withdrew the request: who, why (the row's
  // error, where a reviewer's denial reason also lives), and when.
  withdrawn: { by: string; reason: string; at: string | null } | null;
  // The request that stands in for this one (agent withdrawal or a human's
  // supersede link), and the request this one replaces.
  supersededBy: string;
  replaces: string;
};

type RequestLifecycleLike = {
  status?: string;
  error?: string;
  superseded_by?: string;
  replaces?: string;
  withdrawn_by?: string;
  withdrawn_at?: string | null;
};

export function requestLifecycle(request: RequestLifecycleLike): RequestLifecycle {
  const supersededBy = (request.superseded_by ?? '').trim();
  const replaces = (request.replaces ?? '').trim();
  const withdrawn = request.status === 'withdrawn'
    ? { by: (request.withdrawn_by ?? '').trim() || 'an agent', reason: (request.error ?? '').trim(), at: request.withdrawn_at ?? null }
    : null;
  return { withdrawn, supersededBy, replaces };
}

// The one-line status note under a request header. A withdrawn request says
// who took it back and why; a denial says denied; nothing else gets a line.
export function requestLifecycleNote(request: RequestLifecycleLike): string {
  const life = requestLifecycle(request);
  if (!life.withdrawn) return '';
  return `Withdrawn by ${life.withdrawn.by}${life.withdrawn.reason ? `: ${life.withdrawn.reason}` : '.'}`;
}

// --- the decision a request asks for -----------------------------------------
//
// The buttons and the note left behind all say what approving does to THIS
// request. A reviewer tapped "Approve 1" and "1 mutation will run upstream"
// three times running on 2026-09-29 without either line saying that an email
// was about to go to an outside business. There is no confirm dialog: a
// decision is held for ten seconds with an Undo (undo-decision.ts), and the
// note on that Undo bar is what names the recipient.

export type RequestDecision = {
  running: number;
  approveLabel: string;
  denyLabel: string;
  // Past tense for the note on the Undo bar, naming where it went where
  // there is a where: "Sent to vendor@…", "Archived 2 threads"; and after a
  // denial: "Not sent", "Kept in inbox".
  doneLabel: string;
  deniedLabel: string;
};

type RequestLike = { status?: string; partial?: boolean; mutations?: MutationLike[]; mutation_count?: number; pending_mutation_count?: number };

// True while only some of a request's mutations have been read.
function requestIsPartial(request: RequestLike): boolean {
  return (request.mutations ?? []).length < (request.mutation_count ?? 0);
}

function plural(count: number, noun: string): string {
  return `${count} ${noun}${count === 1 ? '' : 's'}`;
}

function selectedEmailVariant(mutation: MutationLike): { review: GmailEmailReview; variant: GmailEmailVariant } {
  const review = gmailEmailReview(mutation);
  const variant = review.variants.find((item) => item.id === review.selectedVariantId) ?? review.variants[0];
  return { review, variant };
}

function recipientList(addresses: string[], limit = 3): string {
  if (addresses.length <= limit) return addresses.join(', ');
  return `${addresses.slice(0, limit).join(', ')} and ${addresses.length - limit} more`;
}

function emailDecision(live: MutationLike[]): RequestDecision {
  const emails = live.map(selectedEmailVariant);
  const drafts = emails.every(({ review }) => review.deliveryMode === 'draft');
  if (emails.length === 1) {
    const { variant } = emails[0];
    const to = recipientList(variant.to) || 'no recipient';
    return drafts
      ? { running: 1, approveLabel: 'Save draft', denyLabel: 'Don\u2019t save', doneLabel: `Draft for ${to} saved`, deniedLabel: 'Not saved' }
      : { running: 1, approveLabel: 'Send', denyLabel: 'Don\u2019t send', doneLabel: `Sent to ${to}`, deniedLabel: 'Not sent' };
  }
  const count = emails.length;
  const recipients = recipientList([...new Set(emails.flatMap(({ variant }) => variant.to))], 4);
  return {
    running: count,
    approveLabel: drafts ? `Save ${count} drafts` : `Send ${count}`,
    denyLabel: 'Deny all',
    doneLabel: drafts ? `${count} drafts saved` : `${count} sent to ${recipients}`,
    deniedLabel: drafts ? 'Not saved' : 'Not sent',
  };
}

const GMAIL_DONE: Record<string, string> = { Archive: 'Archived', Unarchive: 'Unarchived', Relabel: 'Relabeled' };

// Whether the screen may offer the decision: only over the mutations
// themselves. An alert too big to carry them brings the header alone, and on a
// poor connection that header can stand there for a while.
export function canDecideRequest(request: RequestLike): boolean {
  return request.status === 'pending_review' && !request.partial && Array.isArray(request.mutations);
}

export function requestDecision(request: RequestLike): RequestDecision {
  const mutations = request.mutations ?? [];
  const live = mutations.filter((mutation) => mutation.status === 'pending_review');
  // What approval runs is the whole request's count, which a page of it
  // cannot give; the server's count is the answer whenever it is there.
  const running = typeof request.pending_mutation_count === 'number'
    ? request.pending_mutation_count
    : mutations.length ? live.length : Math.max(0, request.mutation_count ?? 0);
  const partial = requestIsPartial(request);
  const generic = (): RequestDecision => {
    const single = running === 1;
    return {
      running,
      approveLabel: single ? 'Approve' : `Approve ${running}`,
      denyLabel: single ? 'Deny' : 'Deny all',
      doneLabel: single ? 'Approved' : `${running} approved`,
      deniedLabel: 'Denied',
    };
  };
  if (!live.length) return generic();
  if (!partial && live.every(isGmailSendEmailMutation)) return emailDecision(live);
  if (!partial && live.length === 1 && isSlackSendMessageMutation(live[0])) {
    const review = slackSendMessageReview(live[0]);
    return {
      running,
      approveLabel: 'Send',
      denyLabel: 'Don\u2019t send',
      doneLabel: `Sent to ${review.recipientLabel || 'Slack'}`,
      deniedLabel: 'Not sent',
    };
  }
  if (!partial && live.length === 1 && isTextMessageSendMutation(live[0])) {
    const review = textMessageReview(live[0]);
    return {
      running,
      approveLabel: 'Send',
      denyLabel: 'Don\u2019t send',
      doneLabel: `Sent to ${review.recipientName || review.recipient}`,
      deniedLabel: 'Not sent',
    };
  }
  if (mutations.every(isGmailThreadMutation)) {
    const summary = gmailBatchSummary(mutations, gmailThreadReviews(mutations));
    if (summary.verb === 'Review') return generic();
    const threads = partial ? running : summary.threadCount;
    const single = threads === 1;
    return {
      running,
      approveLabel: single ? summary.verb : `${summary.verb} ${threads}`,
      denyLabel: single ? (summary.verb === 'Archive' ? 'Keep in inbox' : `Don\u2019t ${summary.verb.toLowerCase()}`) : 'Deny all',
      doneLabel: single ? (GMAIL_DONE[summary.verb] ?? 'Approved') : `${GMAIL_DONE[summary.verb] ?? 'Approved'} ${plural(threads, 'thread')}`,
      deniedLabel: single && summary.verb === 'Archive' ? 'Kept in inbox' : 'Denied',
    };
  }
  const contacts = mutations.every(isContactMutation) ? contactBatchSummary(mutations)
    : mutations.every(isAppleContactsMutation) ? appleContactsBatchSummary(mutations) : null;
  if (contacts && contacts.verb !== 'Approve') {
    const count = partial ? running : contacts.running;
    return {
      running,
      approveLabel: `${contacts.verb} ${count}`,
      denyLabel: 'Deny all',
      doneLabel: `${contacts.verb === 'Merge' ? 'Merged' : `${contacts.verb}d`} ${plural(count, 'contact')}`,
      deniedLabel: 'Denied',
    };
  }
  return generic();
}

// What a request is, in the words a reviewer would use, for the header
// eyebrow in place of "MUTATION REQUEST".
export function requestKindLabel(mutations: MutationLike[] | undefined): string {
  const all = mutations ?? [];
  if (!all.length) return 'Request';
  if (all.every(isGmailSendEmailMutation)) {
    const { review, variant } = selectedEmailVariant(all[0]);
    const reply = Boolean(variant.replyToThreadId || variant.inReplyTo || review.replyThreads.length);
    if (review.deliveryMode === 'draft') return reply ? 'Draft reply' : 'Gmail draft';
    if (all.length > 1) return 'Emails';
    return reply ? 'Email reply' : 'New email';
  }
  if (all.every(isSlackSendMessageMutation)) return 'Slack message';
  if (all.every(isTextMessageSendMutation)) return all.length > 1 ? 'Text messages' : 'Text message';
  if (all.every(isSlackMarkReadMutation)) return 'Slack mark read';
  if (all.every(isCalendarCreateMutation)) return 'Calendar event';
  if (all.every(isGmailThreadMutation)) return 'Gmail';
  if (all.every(isGmailSettingsMutation)) return 'Gmail rules';
  if (all.every(isContactMutation) || all.every(isAppleContactsMutation)) return 'Contacts';
  return 'Request';
}

const STATUS_TITLES: Record<string, string> = {
  pending_review: 'Review',
  approved: 'Approved',
  rejected: 'Denied',
  executing: 'Running',
  outcome_unknown: 'Outcome unknown',
  executed: 'Done',
  failed: 'Failed',
  superseded: 'Superseded',
  withdrawn: 'Withdrawn',
};

// What the request screen says above Close, or null when there is nothing to close.
export function staleClaimNotice(request: { stale_claim_count?: number } | null | undefined): string | null {
  const count = request?.stale_claim_count ?? 0;
  if (count <= 0) return null;
  const actions = count === 1 ? '1 action' : `${count} actions`;
  return `${actions} started over 15 minutes ago and never reported back. It may have been sent or applied, so check the account. Closing only records that: nothing is sent or tried again.`;
}

export function requestStatusTitle(status: string): string {
  return STATUS_TITLES[status] ?? (status.replace(/_/g, ' ').replace(/^./, (c) => c.toUpperCase()) || 'Request');
}

// The signature is the same on every email; folded, it is one line naming who
// it signs as, with the rest a tap away.
export function emailSignatureSummary(signature: string): string {
  return signature.split('\n').map((line) => line.trim()).find((line) => line && line !== '--') ?? '';
}

// With edits on screen, the primary button saves them on the way: approval
// runs the stored version, and asking the reviewer to find a Save button
// first (under the keyboard, below the body) cost five taps on 2026-09-29.
export function pendingApproveLabel(decision: RequestDecision, pending: { count: number; draft: boolean }): string {
  if (!pending.count) return decision.approveLabel;
  if (pending.draft && decision.running === 1) return 'Save draft';
  const label = decision.approveLabel;
  if (label.startsWith('Save')) return label;
  return `Save & ${label.charAt(0).toLowerCase()}${label.slice(1)}`;
}

// --- the message being replied to ---------------------------------------------
//
// An incoming message's text carries its whole quoted history ("On … wrote:"
// and every "> " line under it), which on a forwarded thread was most of the
// screen. The body is what the sender wrote; a forwarded message stays in it,
// since it is usually the point.

// Gmail's plain-text part renders a tapped phone number as "617… <(617)%20…>".
const PHONE_LINK = /[ \t]*<\(\d{3}\)(?:%20|\s)?\d{3}-\d{4}>/g;

export function splitIncomingEmailText(value: string): { body: string; quoted: string } {
  const lines = value.replace(/\r\n/g, '\n').split('\n').map((line) => line.replace(PHONE_LINK, ''));
  let cut = -1;
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index].trim();
    if (line.startsWith('>')) { cut = index; break; }
    if (/^On\b.*\bwrote:$/.test(line)) { cut = index; break; }
    const next = (lines[index + 1] ?? '').trim();
    if (/^On\b/.test(line) && line.length < 200 && /\bwrote:$/.test(next)) { cut = index; break; }
  }
  const body = (cut < 0 ? lines : lines.slice(0, cut)).join('\n').trim();
  const quoted = cut < 0 ? '' : lines.slice(cut).join('\n').trim();
  // A message that is nothing but a quote still has to say something.
  if (!body) return { body: quoted, quoted: '' };
  return { body, quoted };
}

// --- paging ---------------------------------------------------------------------

// A request's review is read a page of mutations at a time; the screen grows
// its list as the reader scrolls.
export const MUTATION_PAGE_SIZE = 50;

export type MutationsPage = { offset: number; limit: number; total: number; next_offset: number | null };

type PagedRequest = RequestLike & { id: string; revision?: number; mutations_page?: MutationsPage; partial?: boolean };

// mergeMutationPage folds one page read from the API into what the screen
// already holds: the header (status, counts, revision) is the page's, a row
// the page carries replaces the held one, and rows past it stay loaded. Pages
// are read in order from the start and a mutation is never deleted (a dropped
// one changes status), so the loaded rows are always the first N. A row kept
// under a newer header remembers the revision it was read at (shownRevision).
export function mergeMutationPage<T extends PagedRequest>(current: T | null, page: T): T {
  const held = current && current.id === page.id ? current.mutations ?? [] : [];
  if (!held.length) return page;
  const incoming = page.mutations ?? [];
  const byId = new Map(incoming.map((mutation) => [mutation.id, mutation]));
  const heldAt = current?.revision;
  const keep = (mutation: MutationLike) => (heldAt === page.revision || mutation.shown_revision ? mutation : { ...mutation, shown_revision: heldAt });
  const merged = held.map((mutation) => byId.get(mutation.id) ?? keep(mutation));
  const known = new Set(held.map((mutation) => mutation.id));
  for (const mutation of incoming) if (!known.has(mutation.id)) merged.push(mutation);
  const total = page.mutation_count ?? merged.length;
  return {
    ...page,
    mutations: merged,
    mutations_page: { offset: 0, limit: merged.length, total, next_offset: merged.length < total ? merged.length : null },
  };
}

// The request's revision that one mutation on screen was read at: what an edit
// of it names, so an edit never overwrites a version nobody saw here.
export function shownRevision(request: PagedRequest, mutationId: string): number {
  const row = (request.mutations ?? []).find((mutation) => mutation.id === mutationId);
  return row?.shown_revision ?? request.revision ?? 0;
}

// The request after a change this phone made itself. PDW raises the revision by
// one for it; a larger step holds someone else's change too, which this screen
// has not shown, so it is never taken over.
export function withOwnChange<T extends PagedRequest>(request: T): T {
  return typeof request.revision === 'number' ? { ...request, revision: request.revision + 1 } : request;
}

// The request after an edit was saved: the change as it is stored now.
export function withSavedEdit<T extends PagedRequest>(request: T, saved: { mutation: MutationLike; revision: number }): T {
  const mutations = (request.mutations ?? []).map((mutation) => (mutation.id === saved.mutation.id ? saved.mutation : mutation));
  const next = { ...request, mutations };
  // An edit that changed nothing raises nothing.
  return saved.revision > (request.revision ?? 0) ? withOwnChange(next) : next;
}

// withMutationStatus applies what a drop answered — the status and revision —
// to the held row. The answer is the stored mutation, without the thread
// preview the review read enriched it with, so it must not replace the row.
export function withMutationStatus<T extends PagedRequest>(request: T, changed: { id: string; status?: string; revision?: number; error?: string }): T {
  let delta = 0;
  const mutations = (request.mutations ?? []).map((mutation) => {
    if (mutation.id !== changed.id) return mutation;
    const status = changed.status ?? mutation.status;
    if (mutation.status === 'pending_review' && status !== 'pending_review') delta = -1;
    if (mutation.status !== 'pending_review' && status === 'pending_review') delta = 1;
    const error = changed.error ?? (mutation as { error?: string }).error;
    return { ...mutation, status, error, revision: changed.revision ?? (mutation as { revision?: number }).revision };
  });
  // The approve button names the server's pending count, so a drop or a
  // restore moves it here too rather than waiting on a reload.
  const pending = typeof request.pending_mutation_count === 'number' ? { pending_mutation_count: Math.max(0, request.pending_mutation_count + delta) } : {};
  return { ...request, ...pending, mutations };
}


// --- Gmail filters and labels ------------------------------------------------
//
// Mirrors gmailSettingsView in the web app (app/internal/webapp/static/
// mutation_view.js). The server writes each rule as a sentence; a match
// preview it could not make reads as words, never as a zero.

export const GMAIL_SETTINGS_OPERATIONS = [
  'gmail.create_filter', 'gmail.replace_filter', 'gmail.delete_filter',
  'gmail.create_label', 'gmail.update_label', 'gmail.delete_label',
];

export function isGmailSettingsMutation(mutation: MutationLike): boolean {
  return mutation.provider === 'gmail' && GMAIL_SETTINGS_OPERATIONS.includes(text(mutation.operation));
}

export type GmailSettingsExample = { threadId: string; sender: string; address: string; subject: string; date: string };

export type GmailSettingsReview = {
  kind: 'filter' | 'label';
  heading: string;
  before: string;
  after: string;
  filterId: string;
  matchText: string;
  matchNote: string;
  examples: GmailSettingsExample[];
  existingMailNote: string;
  effect: string;
  name: string;
  newName: string;
  changes: string[];
  color: { background: string; text: string } | null;
  labelFacts: string;
  warnings: string[];
  resultNote: string;
};

function pluralCount(count: number, word: string): string {
  return `${count} ${word}${count === 1 ? '' : 's'}`;
}

function gmailMatchText(match: Record<string, unknown>): string {
  const status = text(match.status);
  if (!status) return '';
  if (status === 'unknown') return 'Match preview unknown';
  if (status === 'unavailable') return 'No match preview';
  const threads = Number(match.thread_count) || 0;
  const messages = Number(match.message_count) || 0;
  const days = Number(match.window_days) || 90;
  const bound = status === 'upper_bound' ? 'at most ' : '';
  return `Matched ${bound}~${pluralCount(threads, 'thread')} (${pluralCount(messages, 'message')}) in the last ${days} days`;
}

export function gmailSettingsReview(mutation: MutationLike): GmailSettingsReview {
  const payload = asRecord(mutation.payload);
  const preview = asRecord(mutation.preview);
  const result = asRecord(mutation.result);
  const operation = text(mutation.operation);
  const isFilter = operation.endsWith('_filter');
  const view = asRecord(isFilter ? preview.gmail_filter : preview.gmail_label);
  const warnings = list(view.warnings);
  if (!('warnings' in view)) warnings.push('The current Gmail labels and filters could not be checked against the warehouse.');
  const base: GmailSettingsReview = {
    kind: isFilter ? 'filter' : 'label', heading: '', before: '', after: '', filterId: text(payload.filter_id),
    matchText: '', matchNote: '', examples: [], existingMailNote: '', effect: text(view.effect),
    name: '', newName: text(payload.new_name), changes: list(view.changes), color: null, labelFacts: '',
    warnings,
    resultNote: result.already_existed ? 'Already existed' : result.already_deleted ? 'Already deleted'
      : result.already_replaced ? 'Already replaced' : result.already_applied ? 'Already looked like that' : '',
  };
  if (isFilter) {
    const rule = text(asRecord(view.rule).text);
    const previous = text(asRecord(view.previous_rule).text);
    const match = asRecord(view.match);
    const deleting = operation === 'gmail.delete_filter';
    return {
      ...base,
      heading: operation === 'gmail.create_filter' ? 'New Gmail filter' : operation === 'gmail.replace_filter' ? 'Change Gmail filter' : 'Delete Gmail filter',
      before: deleting ? rule : previous,
      after: deleting ? '' : rule,
      matchText: gmailMatchText(match),
      matchNote: text(match.note),
      examples: records(match.examples).map((example) => ({
        threadId: text(example.thread_id),
        sender: text(example.from_name) || text(example.from_address),
        address: text(example.from_address),
        subject: text(example.subject),
        date: text(example.date),
      })),
      existingMailNote: deleting ? '' : 'Applies to new mail only; mail already in the mailbox is not moved unless this request also moves it.',
    };
  }
  const current = asRecord(view.current);
  const name = text(current.name) || text(payload.label) || text(payload.name);
  const color = asRecord(payload.color);
  let labelFacts = '';
  if ('message_count' in view) {
    labelFacts = `On ${pluralCount(Number(view.message_count) || 0, 'message')} in ${pluralCount(Number(view.thread_count) || 0, 'thread')}`;
  }
  return {
    ...base,
    heading: operation === 'gmail.create_label' ? `New Gmail label "${text(payload.name)}"`
      : operation === 'gmail.update_label' ? `Change Gmail label "${name}"` : `Delete Gmail label "${name}"`,
    name,
    color: text(color.background_color) ? { background: text(color.background_color), text: text(color.text_color) } : null,
    labelFacts,
  };
}

// The mutation policy's decision on a request (request.policy): "would
// auto-approve" for a dry run, the approving policy for an enforced one, and
// why a policy did not cover it. Null when no policy could touch the request.
export type PolicyBadge = {
  decision: string;
  tone: 'ok' | 'info' | 'muted' | 'warn' | 'bad';
  label: string;
  reasons: string[];
};

const POLICY_TONES: Record<string, PolicyBadge['tone']> = {
  approved: 'ok',
  would_approve: 'info',
  review: 'muted',
  would_refuse: 'warn',
  refused: 'bad',
};

export function policyBadge(request: { policy?: unknown } | null | undefined): PolicyBadge | null {
  const policy = request && request.policy && typeof request.policy === 'object' ? (request.policy as Record<string, unknown>) : {};
  const decision = typeof policy.decision === 'string' ? policy.decision.trim() : '';
  if (!decision) return null;
  const reasons = Array.isArray(policy.reasons)
    ? policy.reasons.filter((line): line is string => typeof line === 'string' && line.trim() !== '').map((line) => line.trim())
    : [];
  const label = typeof policy.label === 'string' && policy.label.trim() ? policy.label.trim() : decision.replace(/_/g, ' ');
  return { decision, tone: POLICY_TONES[decision] ?? 'muted', label, reasons };
}

// What a step's precondition checks, in plain words.
export function preconditionText(precondition: unknown): string {
  const p = precondition && typeof precondition === 'object' ? (precondition as Record<string, unknown>) : {};
  const kind = typeof p.kind === 'string' ? p.kind.trim() : '';
  if (!kind) return '';
  if (kind === 'not_home') {
    const minutes = typeof p.within_minutes === 'number' ? p.within_minutes : NaN;
    return `Skipped if the phone was at home (or had no location) in the ${Number.isFinite(minutes) ? minutes : '?'} minutes before it runs`;
  }
  return `Precondition ${kind}`;
}

// One step's own "Runs at", deadline and precondition: a plan's steps each
// carry their own (a trip's away step and its return step).
export function mutationSchedule(mutation: { not_before?: string | null; not_after?: string | null; precondition?: unknown } | null | undefined): { runsAt: string; deadline: string; precondition: string } {
  return {
    runsAt: typeof mutation?.not_before === 'string' ? mutation.not_before.trim() : '',
    deadline: typeof mutation?.not_after === 'string' ? mutation.not_after.trim() : '',
    precondition: preconditionText(mutation?.precondition),
  };
}

// A scheduled request's "Runs at" and deadline (the API's not_before /
// not_after); empty strings when it runs once approved.
export function requestSchedule(request: { not_before?: string | null; not_after?: string | null } | null | undefined): { runsAt: string; deadline: string } {
  return {
    runsAt: typeof request?.not_before === 'string' ? request.not_before.trim() : '',
    deadline: typeof request?.not_after === 'string' ? request.not_after.trim() : '',
  };
}

// A pdw.mutation_policy change as Zach reads it: PDW's verdict (does it only
// narrow what runs without him?), why not, and the field-by-field diff.
export type PolicyChangeReview = {
  narrowing: boolean;
  summary: string;
  widens: string[];
  diff: { field: string; before: string; after: string; verdict: string }[];
};

export function policyChangeReview(mutation: { operation?: string; preview?: unknown }): PolicyChangeReview | null {
  if (mutation.operation !== 'pdw.mutation_policy') return null;
  const preview = mutation.preview && typeof mutation.preview === 'object' ? (mutation.preview as Record<string, unknown>) : {};
  const change = preview.policy_change && typeof preview.policy_change === 'object' ? (preview.policy_change as Record<string, unknown>) : {};
  const show = (value: unknown) => (value === null || value === undefined ? 'none' : typeof value === 'string' ? value : JSON.stringify(value));
  const diff = Array.isArray(change.diff) ? change.diff : [];
  return {
    narrowing: change.narrowing === true,
    summary: typeof change.summary === 'string' ? change.summary : '',
    widens: Array.isArray(change.widens) ? change.widens.filter((line): line is string => typeof line === 'string') : [],
    diff: diff
      .filter((line): line is Record<string, unknown> => !!line && typeof line === 'object')
      .map((line) => ({ field: String(line.field ?? ''), before: show(line.before), after: show(line.after), verdict: String(line.verdict ?? '') })),
  };
}
