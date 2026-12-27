# Slack

## Identity

Zach's Slack user id is `U09UE480JHH` (`name = zach`, workspace `T0266FRGM`). Do not
infer it from an older-looking `U02…` id or from a display name: a past session
filtered on the wrong id, reported "no messages from Zach", and had been reading
somebody else. Confirm any id you build a who-said-what query on from `base_slack.users`
(`real_name`, the `@handle` in `name`, and `display_name` are three different things).

## Relations

- `base_slack.messages` — keyed by `conversation_id` + `message_ts` (no `channel_id`, no bare
  `id`); the sender is `user_id` / `username` (no `user_name`; names are in `base_slack.users`,
  channel names in `base_slack.conversations.name`); time column `message_datetime`; `thread_ts` marks a reply;
  `subtype` carries Slack's own message kinds. A permalink is
  `https://<team_domain>.slack.com/archives/<conversation_id>/p<ts without the dot>`
  (with `?thread_ts=…&cid=…` for a reply); the team domain is in `base_slack.teams`.
- `base_slack.conversations` — `conversation_type` says im / mpim / private_channel /
  public_channel. **Render by kind, never by name**: a DM's `name` is the other user's
  id and a group DM's is `mpdm-a--b--c-1`.
- `base_slack.users`, `base_slack.conversation_members`, `base_slack.message_reactions`,
  `base_slack.files`, `base_slack.teams`, `base_slack.account_identities`.
- `marts_inbox.slack_items` — what is unread or waiting on Zach. Read state is refreshed
  on a ~30-minute rotation, so something he read in Slack minutes ago can still show unread.
- `marts_slack.huddles` — one row per huddle: `started_at`, `ended_at` (NULL while live),
  `duration_seconds`, `created_by`, `participant_user_ids`, `conversation_name`.
- `marts_slack.image_fingerprints` — perceptual hashes of Slack images; "who posted this
  picture" is a hash of the picture ranked by XOR distance, joined to `base_slack.users`.
- `derived_slack.inbox_items`, `derived_slack.conversation_stats`, `derived_slack.file_fingerprints`.

Search scope `slack` (and `slack_files`). A Slack hit's `timeline.context()` is its thread
when it is in one, otherwise the messages around it in its conversation. Public-channel
chatter not aimed at Zach is `noise` even in channels he is a member of; a DM, a real
`<@id>` ping or a conversational thread of his is `direct`; private team channels and
people talking about him in public are `cc`.

## What is synced, and the edges

- Everything Zach participates in — DMs, group DMs, private channels, his active member
  channels — is **polled**. A DM or group DM active in the last four hours every five
  minutes, within 30 days every ten minutes, within a year every four hours, older every
  twenty hours. A brand-new one is found by listing within five minutes, and so is the
  first message in one that was never written in (Slack moves its `updated`; unmarked ones
  fall back to a backstop: ten minutes in the conversation's first day, then twenty
  hours). Channels he is in go after DMs: warm private
  channels (within 30 days) and active member public channels (within their freshness
  window) every ten minutes (a private channel active in the last three hours every five),
  quieter warm member public channels every thirty minutes, cool channels every four hours,
  older every twenty. A DM that wakes after more than 30 days of quiet can take hours
  to land. DM landing latency
  is judged in `marts_ops.slack_conversation_health` (`landing_p95_seconds`); a wake-up
  landing inside its tier's interval is counted in `landing_wakeups_excluded_24h` instead.
- The ~15k public channels he is **not** in are swept on a rotation of one to two days. They
  were listed but never re-read between roughly May and 2026-08-27, so any answer drawn
  from a non-member public channel in that window came from a fraction of the corpus.
  `history_polled_fraction` in the health view says how much of the rotation is current.
- Group DMs and public channels created after 2026-05-18 were invisible until 2026-08-24
  (a discovery walk that restarted at page 1). A negative Slack result from before then
  is not evidence; re-run it.
- **Huddles: metadata yes, content never.** Slack exposes no huddle audio and no AI
  huddle notes, so nothing said in a huddle reaches PDW and nothing can make it. Zach
  makes real decisions in huddles: absence of a decision in the warehouse is never
  evidence it was not made — say so instead of reporting a confident negative.
- Slack file bytes: {{if .CLI}}`pdw call get_object --data '{"storage_file_id": "F…"}'`{{else}}`get_object` with the `F…` file id{{end}} resolves the file live
  through the workspace token and returns a signed download URL. The public
  `slack-files.com` permalink 404s unless the file was shared publicly; do not build a
  second fetch path.

## Health

`marts_ops.pipeline_health` rolls Slack up as one pipeline and ~19k public-channel
messages a day keep it `ok` through a total group-DM outage, so the per-type check is
`marts_ops.slack_conversation_health`: one row per conversation type with
`refreshed_fraction` (share of live conversations re-listed within a cycle — the number
that means something; ok ≥ 95%), `history_polled_fraction` (share polled within the
type's cycle; polling is the only way a message is found), the DM landing latency
columns, `history_start_status` (`late` or `stale` when conversations hold messages but
their first one stays unconfirmed, so older messages may be missing), and `status` as
the worst of them. The status is about the sync attempt, not
message volume: group DMs have legitimate zero-message days. Never capture or replay
Zach's Slack login from a script: that got him signed out of every device on
2026-09-29.

## Writing

Sending as Zach is a reviewed mutation, never a direct call: propose `slack.send_message`
(topic `mutations`) with the `conversation_id` you found on the timeline — or a `user_id`
from `base_slack.users` for a DM, or `thread_ts` to reply in a thread — and the message
posts through his own session only after he approves it in the review UI, where he can
still edit the words. Marking a conversation read is `slack.mark_conversation_read`.
