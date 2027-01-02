# Voice recordings

Moved out of AGENTS.md on 2026-10-01 so the file every session loads holds only the
contracts and the rules every change needs. Start at [AGENTS.md](../../AGENTS.md).

## Voice recordings (a multi-source domain, one pipeline)

Voice has **six** sources — `base_apple_voice_memos.files` (the Mac uploader),
`base_google_recorder.recordings` (Google Recorder on the Pixel, from 2026-10-23),
`base_android_call_recordings.recordings` (BCR phone calls),
`base_android_voicemails.voicemails` (the Pixel dialer's visual voicemails),
`base_alice_voice_recordings.recordings`, and the audio rows of
`base_apple_notes.attachments` (call recordings, voicemails and the Notes app's own
recorder; collapsed to one recording per attachment on its newest revision) — and exactly
one of everything downstream.
**Start at `marts_voice_memos.recordings`**: one row per recording from either source,
with the resolved title, summary, transcript, participants, action items and calendar
match as real columns. `marts_voice_memos.transcript_segments` holds the speaker-labelled
utterances.

```sql
SELECT source, recorded_at, title, summary
FROM marts_voice_memos.recordings
WHERE transcript IS NOT NULL ORDER BY recorded_at DESC LIMIT 20;
```

**The bytes are the identity, at both layers.** A recording is one row in the mart per
`content_sha256`, whichever source it arrived through: the copy ingested first keeps its
identity and a later copy with the same bytes (a phone migration that copies one phone's
memos into the next phone's recorder app, a memo saved into a note, a duplicated file) is
dropped from the mart, so it is never enriched again or landed twice. Below that, paid
transcription goes through `audio_transcripts.ContentAddressedTranscriber`: before audio is
downloaded or sent to AssemblyAI, `derived_enrichment.audio_transcripts` is checked for a
result keyed by (`content_sha256`, provider), and a hit is reused under any source, id,
filename or prompt version. The voice runner and the chat voice-message runners share it,
so a voice memo also forwarded in a chat is paid for once. Each pass still writes its own
run, segment or enrichment rows from the result. Until 2026-10-24 each pass keyed "already
transcribed" by its own ids: the Pixel's copies of the iPhone memos were transcribed
again under `google_recorder` ids, and an agent model change re-transcribed every chat
voice message although only the cleanup step had changed. Only byte-identical audio
matches; a transcoded copy is new bytes and is transcribed again.

**A short memo is a stored transcript ~30 s after it reaches the Mac, and that is measured.**
Measured 2026-10-16 over 30 days of Apple memos, end of recording to transcript was p50
9 min, and almost none of it was work: a 120 s file-age gate and the uploader's five-minute
tick, a 60 s inbox sensor and a Dagster run start, a 60 s transcription sensor and another
run start, then the five-minute `timeline_sync`. AssemblyAI itself took 7 s on a short memo
(18 s for 2-15 min, 41 s past 15 min). Now: the LaunchAgent fires on the store's WAL and the
Recordings directory (10 s throttle), the run waits out a 5 s settle itself, the app NOTIFYs
`pdw_voice_memo_landing` when it stores a sidecar, and the resident
`voice_memo_landing_worker` in the Dagster container runs the same ingest and transcription
functions the assets run (`DRIVE_INBOXES[...].ingest`, `transcribe_voice_recordings`), then the
timeline fast lane. AssemblyAI is polled every second for the first 30 s. Every voice asset
(ingest, transcription, enrichment) also lands what it wrote through the fast lane. The
sensors stay as the floor and the inbox is the durable queue, so a lost notification costs
latency, never a recording; `VOICE_MEMO_LANDING_WORKER_ENABLED=0` turns the worker off.
`marts_ops.voice_memo_landing_health` judges PDW's part (Mac file to transcript, memos under
two minutes) against a 30 s p50 and reports iCloud's phone-to-Mac delivery beside it, never
in the status: that leg is Apple's (p50 17 s, p90 10 min for short memos, 36 min once for a
20-minute memo). Semantic search still trails by the chunk (5 min) and embedding (10 min)
schedules; keyword search reads the timeline row at once. Each measured source (Apple, the
Pixel's Recorder, call recordings) has a row even with no memo in the 7 days: it reads
`quiet` and carries `last_active_pdw_landing_p50_seconds`, the PDW p50 of the 7 days ending at
its newest short transcribed memo. Before 2026-11-29 a quiet Apple library had no row, and its
pipeline's detector read `unknown`.

**`recorded_at` is the store's ZDATE, not the filename.** The filename stamp
(`20250610 203040-…`) is the recording device's wall clock in an unrecorded zone, and until
2026-10-16 the uploader parsed it as UTC, so every Apple memo was stored 4-5 hours early (231
of 262 calendar matches started ~4 h after the stored time; the file reached the Mac 4 h plus
the memo's length after it). Calendar matching survived only because enrichment searched both
readings, and that hedge assumed New York, so it broke on travel; it is gone. The uploader
reads `ZCLOUDRECORDING.ZDATE` (seconds since 2001-01-01 UTC), falling back to the filename in
the Mac's zone. The state file records the `recorded_at` each sidecar carried, and a landed
memo whose value changed gets a corrected sidecar only (no audio, no re-hash), 150 per run.
The app dedups a sidecar on (audio sha, `recorded_at`), not the audio sha alone, or the
correction would be dropped as a duplicate, and the Drive reader finds a corrected sidecar's
audio in the library. Memos no longer on the Mac keep the old, early time.
Voice Memos also renames files now and then (the stamp moves by hours; one was named in
Pacific time and renamed in Eastern), and the recording id is the stem. The old audio-hash
dedup had silently absorbed those renames, so the first correction pass landed three renamed
memos as new recordings, transcribed them again and queued them for enrichment; they were
removed by hand the same day. The Drive reader now keeps the recording id the warehouse
already holds for that audio (`_keep_known_recording_ids`), never for empty audio.

**A hung upload run is killed after 15 minutes.** On 2026-10-14 a run hung at "Scanning" for
10.9 hours, and launchd never starts a job that is still running, so two memos waited ~13
hours. `--max-run-seconds` (default 900 incremental, off for `--mode full`) exits with 124,
which the heartbeat reports as a failed run.

**A provider rejection is the transcription pipeline's state, and it reads `failing`.**
`derived_voice_memos.transcription_runs` records every AssemblyAI rejection as
`status = 'error'` with the response text, and `voice_memo_transcription` declares it as its
`StateSource`. On 2026-08-27 every call had returned `400 … account balance is negative` for
hours while the row read green and 45 recordings across three sources sat untranscribed,
attributed to a quiet uploader. A successful retry overwrites the error row, so the failure
clears itself; a persistent one is a billing or credential action, not a pipeline bug.

**A history table needs an `error_window`; a current-state table must never have one.**
`StateSource` was built for `ops.*_sync_state`, where ONE upserted row per scope IS that
scope's state today -- ageing a row out there would hide a live outage, which is why
`whoop` (26 hours hard-down reading `ok` once) has no window. `transcription_runs` is the
opposite shape: one row per attempt, never revisited. Measured 2026-08-27 after the
`rejected` split landed, two rows from **2026-05-02** still pinned the pipeline red --
`"Upload failed, please try again"`, a genuinely retryable message so correctly not
`rejected`, on recordings of `size_bytes = 0`, which the candidate query excludes, so
nothing would ever retry them and clear it. A live outage re-stamps `requested_at` on
every run and stays inside the window; an error that has stopped being re-stamped is
history, not state. Seven days, and the reported reason is windowed with the count so the
banner cannot quote a failure that no longer colours the row.

**A recording the provider will never accept is `rejected`, not `error`, and that
distinction is what keeps the row readable.** The error count behind
`state_error_rows` is over the WHOLE runs table with no time bound, so a single
permanently unacceptable recording pins `voice_memo_transcription` to `failing`
forever. Production had eleven of them -- "no spoken audio", "audio duration is too
short", "does not appear to contain audio", oldest 2026-05-01 -- which means the row
was **already red** when the balance outage arrived on 2026-08-27 and the StateSource
added to catch that outage could not have caught it. `rejected` is terminal for the
candidate query and sits outside `StateSource.error_statuses`, exactly as slack's
`gone` does. The classifier is an **allow-list** of recognised rejections
(`PERMANENT_VOICE_MEMO_TRANSCRIPTION_REJECTION_PATTERNS`), never "whatever is not
retryable": mistaking a permanent rejection for a transient one costs one wasted API
call, while mistaking a TRANSIENT failure for permanent silently retires the recording
and hides the outage. An unrecognised error stays `error` and stays red on purpose.

**"Out of credits" was the wrong account, and the balance alone cannot tell you which.**
The 2026-08-27 rejection was real, but it belonged to an AssemblyAI account whose balance
had gone negative -- while the account Zach was reading a positive balance on was a
*different* one, whose key production did not hold. Both statements were true at once, so
the disagreement is not evidence that the API is lying. The check that settles it takes one
call and names the account: post a transcript with the key production actually has and read
`project_id` off the response. Rotating the key is the repair, and it is only complete when
the value in the Coolify **Dagster** deployment changes -- the app deployment carries no
`ASSEMBLYAI_API_KEY`, so updating the repo `.env` alone fixes nothing in production.

**The speech model mishears "Hack Club" as "HackPad", and the transcript is left
alone on purpose.** Universal-3.5 Pro produces `HackPad` on some audio even though
`Hack Club` sits in `keyterms_prompt`, and AssemblyAI's `custom_spelling` cannot repair
it -- the API rejects a multi-word `to` field, and "Hack Club" is two words. Measured
2026-08-27 across seven recordings re-run through both models: `Hack Club` 29 -> 23 and
`HackPad` 0 -> 3, with **all** of the loss inside one acoustically hard recording and
five of seven preserving the term exactly. The corpus says which one is real -- 504 of
632 stored transcripts contain `Hack Club`, 12 contain `HackPad` -- so a `HackPad` hit
is almost always the mishearing rather than the defunct Dropbox product.

**No stored transcript is unreachable by this today, and that is a fact with a shelf
life.** Measured 2026-08-27, every one of the 12 transcripts containing `HackPad` also
contains `Hack Club` somewhere else, so a `Hack Club` search currently misses **zero**
recordings. What the mishearing costs is a *count*, not a document -- until a short
recording arrives whose every mention is misheard, at which point that one really does
become unreachable. Search both spellings when the answer depends on completeness. The repair is
deliberately NOT a rewrite of `transcript`: editing the provider's words would destroy
the evidence that the mishearing happened and would corrupt a genuine mention. Instead
`ASR_CONFUSION_HINTS` in `apple_voice_memos_enrichment.py` carries the (heard, intended,
why) triple, `enrichment_system_prompt()` hands it to the enrichment agent, and the
agent resolves the term in `title`, `summary`, `participants` and `action_items` while
leaving `transcript` untouched and recording what it did in `evidence`. Adding a future
mishearing is one tuple. A prompt version bump re-enriches nothing on its own: a recording
with any completed enrichment is not a candidate again unless the Dagster deployment sets
`VOICE_MEMOS_ENRICHMENT_FORCE_PROMPT_VERSION=1`, which re-enriches the whole corpus.
For a bounded backfill set `VOICE_MEMOS_ENRICHMENT_FORCE_PROMPT_VERSION_SINCE` to an ISO
date instead: only recordings made on or after it are re-enriched under the current prompt,
newest first, and they drop out of the queue once done, so the variable can stay set. Set to
`2026-09-14` on 2026-10-14 to bring the last 30 days (96 recordings) onto prompt v11
(`transcript_corrections`) after a 2026-10-12 recording kept "Gemma" for
a participant with a similar-sounding name.

**Universal-3.5 Pro is the model, with Universal-2 only as the language fallback.**
`ASSEMBLYAI_SPEECH_MODELS` is `("universal-3-5-pro", "universal-2")`, sent as the
`speech_models` fallback chain -- AssemblyAI's own default, where Universal-2 serves only a
language 3.5 Pro does not cover. Universal-3 Pro was dropped from the chain on 2026-10-04
once AssemblyAI stopped listing it. An unknown slug is a 400 that names the valid list, so
a typo fails loud instead of quietly transcribing at a lower quality. `speech_model_used`
on the response records which one ran, and it is what
`derived_voice_memos.transcription_runs.model` stores -- read that rather than assuming
the head of the chain served the request. The marts expose it too:
`marts_voice_memos.recordings.transcript_model` / `provider_transcript_id` for the
transcript the mart serves, and `marts_voice_memos.transcript_segments.transcript_model`
for the run that produced each speaker-labelled segment. The rest of the request
(speaker options, keyterms, language detection) is in that run's `raw_result_json`.

**Speakers: a wider ceiling for long recordings, and turn-level names from the agent.**
`max_speakers_expected` is a hard ceiling -- AssemblyAI merges every speaker past it into
an existing label -- so `assemblyai_speaker_options()` keeps the configured 8 for a
conversation and lifts it to 30 (AssemblyAI's own long-audio default) for a recording of
30 minutes or more. Diarization still merges stage speakers: the 5.7-hour stage-talks
recording of 2026-10-03 had ten identified speakers in five labels. So the enrichment
agent (prompt `...-agent-v8`) returns `speaker_turns` beside `speaker_map`: contiguous
`segment_index` ranges, each with one verified person, found from on-stage introductions,
handoffs and the event agenda. Local transcript assembly applies a turn at confidence
0.9 or more ahead of the label mapping, and `validate_enrichment_result` rejects reversed,
overlapping or out-of-range turns. A label the agent calls mixed or unresolved now stays
that way in the assembled transcript. The assembler used to read a name out of the label's
evidence ("mostly consistent with X"), which is how 302 turns of that event landed under
the organizer's name.

**A new transcript means a new enrichment.** An enrichment counts as done only when it was
created after the transcription run it read (`e.created_at >= r.completed_at` in
`load_enrichment_candidates`). Re-transcribing a recording therefore re-enriches it with
no prompt-version bump. The runner replaces the recording's segments
(`replace_voice_recording_transcript_segments`) instead of upserting over them, so a
shorter new transcript leaves no tail of the old one for the agent to read. The rule is about wall
time, so the runner also checks, just before writing, that the recording still has the
transcript the candidate was read from (`provider_transcript_id`); a run that started on
the old segments of a recording re-transcribed meanwhile writes nothing instead of landing
after the new transcript as if it were current (2026-10-04: an enrichment started at 17:28,
the re-transcription finished at 17:35).

**The ceiling, measured.** On 2026-10-04 the stage-talks recording was hand-labelled -- 14
identifiable speakers, 82 anchor moments whose speaker is certain -- and re-diarized under
several `speaker_options`, scored as pairwise "same person iff same label" F1:

| speaker_options | labels | pairwise F1 |
| --- | --- | --- |
| max 8 (the old ceiling) | 5 | 0.39 |
| max 30 | 14 | 0.84 |
| min 10, max 30 | 14 | 0.84 |
| max 50 | 13 | 0.80 |
| min 16, max 30 | 18 | 0.71 |
| min 20, max 40 | 19 | 0.69 |
| omitted entirely | 4 | 0.33 |

More room helps, forcing a floor hurts, and leaving `speaker_options` out does NOT get the
documented default. A 45-minute, twelve-person breakout from the day before came back as
**one utterance from one speaker** at max 8 and 108 utterances from 16 speakers at max 30.
The one merge max 30 still makes -- an interviewer and her guest on the same stage
microphones, one label and one 12-minute utterance -- survives every setting, so an
utterance longer than 20 seconds is stored one sentence per segment (`split_long_utterance`,
same label): a `speaker_turns` range can only split people at a segment boundary. Local
assembly merges a speaker's consecutive segments back into one paragraph, and
`segment_speaker_names` is the one place that decides each segment's printed name (the
benchmark harness scores through it).

**A `speaker_turns` entry may be scoped to one label.** With `speaker_label` set, an entry
names only that label's segments inside its range -- one entry says "label J is the guest for
the whole interview". With it empty, the entry is an exact turn and outranks a label-scoped
one, which is how a question on the guest's label goes to the interviewer. Without scoping,
covering a 3,000-segment recording meant listing every turn: one run left 2,299 segments
unresolved, including a whole 35-minute interview.

**The enrichment agent runs on the newest Astra, not the fleet model.**
`DEFAULT_VOICE_MEMOS_ENRICHMENT_MODEL` is `gpt-6.3-astra` (was `gpt-6-astra` from 2026-10-04
until 2026-12-14, when Codex listed 6.3 Astra as its most capable model);
`VOICE_MEMOS_ENRICHMENT_MODEL` /
`VOICE_MEMOS_ENRICHMENT_REASONING_EFFORT` override it per deployment, and the client builds
its own agent resource because the injected fleet one carries `AGENT_MODEL`. Neither the
model nor the prompt version is part of an enrichment's completion identity (unless
`VOICE_MEMOS_ENRICHMENT_FORCE_PROMPT_VERSION=1`), so the switch applies to new recordings and
to re-transcribed ones; re-enriching all ~775 existing recordings on Astra was judged not
worth ~40 hours of serial agent runs, most of them over the old 8-speaker diarization. The
2026-12-14 move to 6.3 Astra likewise re-enriches nothing on its own, and
`VOICE_MEMOS_ENRICHMENT_FORCE_PROMPT_VERSION_SINCE` cannot backfill it either: it selects
recordings whose enrichment is on an older prompt version, not an older model. A
`VOICE_MEMOS_ENRICHMENT_MODEL` set on the Dagster deployment outranks this default, so check
it is unset for the change to apply.

**A long recording is several sessions; the prompt (`...-agent-v10`) attributes per session.**
The agent splits the recording into sessions from introductions and handoffs, writes one
`speaker_turns` range per question and per answer when two people share a label, names a
speaker introduced by first name only by that first name rather than leaving every turn
unresolved (participants still need full names), and names the recording owner's
identifiable turns in side conversations. Every label that speaks for a minute or more must
be in `speaker_map`, and a recording of 20 minutes or more gets a sectioned summary sized to
its length (`summary_length_issues`). On the benchmark, the v7/Sol enrichment over the
8-speaker diarization named the WRONG person at 55 of 82 anchors -- every line the MC spoke
was attributed to Zach, every question the interviewer asked to her guest -- and summarized
5.7 hours in 720 characters. Over the max-30 diarization, v10 (sentence segments, label-scoped turns) got
73 of 82 right, zero wrong, the remaining nine almost all an interviewer nobody names;
v9 got 67 of 82 right with **zero** wrong names (a prototype of the same rules: 70 and 69), the rest
unresolved -- an interviewer nobody names, segments holding both a question and its answer,
and the owner's reception turns, the one gap still open -- with a 17,000-character sectioned
summary, in about ten minutes a run. Wrong names are worse than unresolved ones; that is the number to watch when this
prompt changes. The harness is `scripts/voice_memo_speaker_benchmark.py`; its hand labels
name real people and live outside the repo in `~/.config/pdw/voice-benchmark/`.

**The enrichment error budget is per transcript.** `max_error_attempts` counts failures
newer than the recording's current transcription run, not every failure ever: two
recordings that failed five times in April and then succeeded were shut out of the queue
for good when they were re-transcribed to repair a corrupted transcript on 2026-10-04.

**Name canonicalization rewrote domain words for months.** After the agent returns, a fuzzy
pass (`canonicalize_text_verified_name_mentions`) corrects near-miss spellings of verified
names everywhere in the result. Its only guard was string similarity, so a "name" one edit
away from a common word rewrote that word everywhere: an audit on 2026-10-04 found 27
recordings whose enriched transcript had lost every "Hack Club" (to "Hacker Club", "Jack
Club", "Hackle Club", "Zack Club"), 12 that lost "OpenAI", and "Congressional App Challenge"
stored with its last word replaced by a participant's name. The "names" came from a participant
spelled Zack, a participant whose name is close to a common word, and ASR variants the agent had named in its evidence ("the ASR
rendered Hacker Club"), which local assembly harvests as people. The pass now never touches
a word of a known domain term (`protected_domain_words`, from the keyterms and the confusion
hints), a word the same text also uses in lowercase, or a different first letter unless it
makes the same sound (Kristen/Cristen). The source transcript was never affected; repair is
re-enrichment.

**Contact nicknames are candidate hints, never a source of truth or a rewrite rule (2026-11-23).**
Until `...-agent-v12`, `load_contact_alias_hints` queried only `marts_contacts.contacts.nicknames`
and hid every contact whose actual `given_name` matched the spoken name, the prompt steered the
agent to prefer a contact nickname over exact contact matches, and `apply_contact_alias_corrections`
blindly regex-replaced every bare occurrence of any matched nickname across the entire result JSON
(`title`, `summary`, `transcript`, `evidence`, and even `transcript_corrections.original`). Whenever
a common first name was stored as another contact's nickname, every recording mentioning a colleague
with that first name was misattributed and rewritten into the nickname holder's legal given name.
`apply_contact_alias_corrections` is removed, `load_contact_alias_hints` now returns competing
`given_name` contacts (ranked by 180-day interaction counts across messages, Gmail, and calendar
before applying the display cap, with `recent_interaction_count` on both the nickname holder and
each competing contact) and an `is_ambiguous` flag alongside each nickname match, and `...-agent-v12`
uses topic-specific evidence, recent interaction counts, and any explicit prior clarification from
Zach in `timeline.events` — keeping a spoken first name as spoken when ambiguity remains.

**The identity hints read the timeline search, not the raw Slack heap.**
`load_event_identity_hints` gives the agent messages that name the event and a person.
Until 2026-10-27 the Slack part ILIKE-scanned `base_slack.messages` across the 104-day
window (90 days before the memo, 14 after): 4-10 GB and 20-48 s a call, 144 GB in 19 hours,
which evicted the search indexes and was the largest single cause of slow agent searches
that day ([search/performance-contract.md](search/performance-contract.md#performance-contract)). It now asks
`timeline.search_text` for 50 BM25 candidates scoped to `slack` since the window start, and
keeps those that name an event term and a person or team term inside the window, newest
first. A hint's text is the timeline search document, so it starts with the channel.

**Validation issues never reach the agent.** `validate_enrichment_result` runs after the
agent returns, and its issues are stored on the row (`raw_result_json.__validation_issues`)
rather than sent back for a retry, so a check there is a measurement, not a guard. The
agent sees only the JSON schema (`$PDW_VALIDATE_JSON`). A rule that must hold belongs in the
prompt or in local post-processing.

**That mart is the INPUT to transcription and enrichment, not only an output.** Both
passes (`defs/apple_voice_memos_transcription.py`, `defs/apple_voice_memos_enrichment.py`)
take their candidates from it, so a new voice source is transcribed and enriched by
existing code the day its raw table lands. They used to scan
`base_apple_voice_memos.files` by name, and the mart hardcoded `NULL` transcript/summary
for the other branch, which made the NULLs self-fulfilling: Alice sat at 53 recordings, 0
transcripts and 0 summaries while every ENFORCED registry passed. See C5.

**A recording whose audio never landed is asked for again, not skipped.** The Alice poller
archives the metadata sidecar even when the media download fails (deliberately — the
recording is at least known), and until 2026-09-09 that sidecar alone was the incremental
skip test, so a recording that failed once was never downloaded again: production held 8
of 53 Alice recordings at `size_bytes = 0` with no audio object while every daily poll read
green and the contract audit graded them "untranscribable". The skip now requires BOTH the
audio object and the sidecar; a `size_bytes = 0` row with a live source id is a fetch
failure to investigate, never a quiet source.

**An Alice recording with no audio but a mailed transcript is transcribed from the document
(2026-11-11).** The Gmail recovery pass archives the `.transcript-formatted.docx` Alice mails
as a `voice_recording_transcript` artifact, and for a recording whose audio Alice no longer
serves that document is the only copy of what was said; a meeting could sit with 0 audio
bytes and no transcript beside its stored transcript. The
`alice_voice_recordings_transcript_import` asset (in the daily Alice job, after the Drive
ingest) copies the document's text into `derived_voice_memos.transcription_runs` under
provider `alice_transcript_document`, one segment per paragraph, verbatim: speaker names and
timestamps stay in the text for the enrichment agent to read, not parsed out. Enrichment reads
whichever transcript the mart serves (`transcript_provider`), so calendar matching and
continuity follow. A recording with audio is never imported this way; AssemblyAI transcribes
the audio. A zero-byte Alice row can have neither: Alice reports `media_file_ready = false`,
`transcript_ready = false` and the media URL answers 404 on every daily poll, and no Alice
email names it, so it is an empty upstream stub.

The three derived tables — `derived_voice_memos.transcription_runs`, `.transcript_segments`
and `.enrichments` — are keyed by **`source` first**, because a `recording_id` is unique
only inside its own source. Without that column a second source's run upserts onto the
first source's row, so the domain could not have stored a second transcript even if
something had produced one.

One timeline adapter (`voice_memo`, source `voice_memos`, kind `voice_memo`, priority
`self`) covers every source over the mart; `timeline.events.metadata->>'voice_source'`
says which one, and `source_pk` carries `{source, account, recording_id}`. Search scopes
them together under `sources => ARRAY['transcript']`.

**A memo stopped and restarted is one event: `marts_voice_memos.sessions`.** Added
2026-10-20 at Zach's request ("if I stop a memo and then start another one, it'll cleanly be
able to transition them over"; it must understand the content, not guess from timing). The
`voice_memo_continuity` asset runs after enrichment (hourly :47 plus a two-minute backlog
sensor; `VOICE_MEMO_CONTINUITY_ENABLED=0` turns it off). Step one: every pair of consecutive
recordings with speech of one source and account that sit within 30 minutes
(`VOICE_MEMO_CONTINUITY_MAX_GAP_SECONDS`) goes to the fleet agent with the end of the first
transcript, the start of the second and both summaries; it answers `same_event` or `separate`
with a confidence and reason, stored per pair in `derived_voice_memos.continuity_judgments`
and asked again when either transcript changes. Time only proposes: measured over 60 days,
the window holds every real restart (a lecture split by 3 s, a demo session by 8 s) and
dozens of unrelated task memos a minute apart. A recording with an empty transcript (a
pocket clip, a provider rejection) is skipped when pairing, never a seam: until 2026-11-11
one between two halves of an event hid the pair, so back-to-back pairs went unjudged. It
stays a session of one. Step two: a run of recordings joined by
`same_event` at confidence 0.7 or more is a session, and a session of two or more gets one
enrichment written over all its members (`derived_voice_memos.session_enrichments`, keyed by
the member list, redone when a member is re-enriched). A session that ended inside the window
with nothing recorded after it waits, so three restarts merge once. The view gives every
recording exactly one session (a lone recording is a session of one with its own
enrichment); `merge_status` is `single`, `pending` (joined, merged record not written yet:
the first member's title stands in) or `merged`. Each member recording keeps its own row in
`marts_voice_memos.recordings` and on the timeline; sessions are not a timeline source yet.

**Continuity health is its run, not its output (2026-11-11).** A judgment is written only when
Zach records two memos back to back, so data age says nothing about whether the pass works:
the newest back-to-back pair is often over 14 days old while the pass is healthy. In
`marts_ops.pipeline_health` `voice_memo_continuity` is usage-driven (data reads `quiet`), and every run posts a heartbeat to `ops.uploader_heartbeats` (device `dagster`),
judged on the hourly cadence. The heartbeat reads `error` when a judgment or merge failed, or
when an eligible pair (consecutive recordings with speech, both enriched over 2 h ago) still has
no current judgment although the run had room for it. That check
(`count_unjudged_eligible_pairs`) deliberately does not reuse the candidate query, so a
candidate bug or a pair abandoned after three agent failures stays red until someone looks.

## Google Recorder on the Pixel

Zach carries a Pixel from 2026-10-23, so new memos are Google Recorder recordings (a
press and hold of the power button starts and stops one; sysadmin
`pichu/2026-10-23-power-button-voice-memo.md`). Recorder keeps its recordings and
its `recording_database` in its private data directory, and the phone is rooted, so the
uploader runs **on the phone, as root**: `pdw ingest google-recorder`, the release
linux/arm64 build, started by the `pdw-google-recorder` Magisk module
(`ops/android/pdw-google-recorder/service.sh`, wrapper `bin/google-recorder-upload-android`,
deployed by the sysadmin repo's `scripts/install-pixel-recorder-upload`). Nothing waits on
a Mac or on iCloud: from the end of a recording every second is PDW's, and
`marts_ops.voice_memo_landing_health` judges `google_recorder` from the end of the
recording against the same 30 s p50.

- **What it sends.** The ordinary uploader sends each recording whose `recording_state` is 3 (finished), as the
  `.m4a` Recorder wrote plus a sidecar: Recorder's uuid (`recording_id`), title,
  `created_time` (epoch milliseconds, UTC, so there is no zone to guess, unlike the Apple
  filename stamp), duration in ms, place name and coordinates, account and device. The app
  files both under `google-recorder/inbox/` (`/ingest/google-recorder/audio/resumable`,
  `/ingest/google-recorder/metadata`, which NOTIFYs the voice landing worker), and
  `google_recorder_drive_inbox_sensor` / the landing worker promote them into
  `base_google_recorder.recordings`. From there the mart, transcription, enrichment,
  continuity and the timeline treat it like every other source.
- **Recovering state-4 recordings.** Pass `--recover-state4-file <path>` with one reviewed
  Recorder UUID per line. Recovery selects only those state-4 recordings with local audio
  and original timestamps more than 48 hours old, outside the live workflow feed window.
  It preserves each original UUID and timestamp and sends a state-3 sidecar. Use the same
  ledger as ordinary sync so a retry or later Recorder promotion does not resend unchanged
  audio or metadata.
- **It never opens Recorder's live database.** Recorder holds it in WAL mode under its
  own uid; a root reader that created the `-shm` or `-wal` beside it would leave a file
  Recorder cannot write. The uploader copies the database and its WAL (not the `-shm`)
  to its own scratch directory, runs `quick_check` on the copy and reads that.
- **A rename sends a new sidecar; an edit sends the new audio.** The ledger
  (`/data/misc_ce/0/pdw-google-recorder/google-recorder-upload-state.sqlite`) keeps, per uuid,
  the audio sha, the file stat it was taken at and the sidecar's dedup sha (the sidecar
  without `uploaded_at`), and the app dedups on the same shas. The row's `sync_version` is
  the sidecar's upload time, so the newest sidecar wins. A recording deleted in Recorder
  is NOT tombstoned yet: its row stays.
- **Triggered, and awake.** `inotifyd` watches Recorder's `databases/` and
  `files/recordings/`; each write marks a run due and takes a 60 s auto-expiring kernel
  wakelock, because a memo stopped with the screen off is otherwise followed by suspend
  within a second or two and the upload would wait for the next wake. Runs are at least
  2 s apart after the preceding run finishes (Recorder writes while it records),
  with a run every 5 minutes as the recovery floor. Each
  successful run reporting finished-but-unsettled audio marks another run due,
  even if no further filesystem write arrives. The five-second audio settling
  check stays in place, and uploads remain serial. Each run holds its own wakelock
  and is cut at 960 s: the timeout's TERM stops pdw and the
  helpers it started (`pdw_run_stoppable` in `bin/_pdw-upload-lib.sh`, shared by every
  Android uploader), and the wakelock lasts 30 s longer so the phone stays awake until
  they exit. A run cut that way is recorded locally as `exit_code=143` and not posted.
  The heartbeat (`google_recorder` in `ops.uploader_heartbeats`) is posted on a failure, on a run that sent something, and
  otherwise at most every four minutes. It uploads on any network: a memo is ~22 MB an
  hour, and the screen timelapse's Wi-Fi-only rule exists for frames, not memos.
- **DNS and TLS roots.** Android has no `/etc/resolv.conf`, so Go's resolver asked
  `[::1]:53` and every lookup failed; and Android 14+ keeps its trusted roots in the
  Conscrypt APEX, which Go's Linux certificate list does not name, so every request then
  failed "certificate signed by unknown authority". `internal/androidnet` (called first
  in pdw's `main`, a no-op elsewhere) asks 1.1.1.1, 8.8.8.8 and MagicDNS in turn when
  that file is missing (`PDW_DNS_SERVERS` overrides) and sets `SSL_CERT_DIR` to
  `/apex/com.android.conscrypt/cacerts` and `/system/etc/security/cacerts`.
- **The upload guard is the app preflight only** (`common.PreflightGuard`). The Mac
  uploaders' tethering policy blocks cellular, which is the phone's normal network, and
  Android's policy routing leaves `/proc/net/route` with no default route, so the full
  guard deferred every run.
- **The state directory is credential-encrypted** (`/data/misc_ce/0/pdw-google-recorder`):
  its `config/pdw/config.json` holds the warehouse master secret (ingest uploads are
  HMAC-signed with it), and with the bootloader unlocked `/data/adb` is readable before
  the PIN is entered. Before the first unlock after a reboot neither it nor Recorder's
  storage exists, and the service waits for both. An OTA that drops root stops the uploader with
  everything else that needs root (sysadmin `pichu/README.md`).

On the phone (`ssh pichu`): logs and heartbeat in
`/data/misc_ce/0/pdw-google-recorder/logs/`, `touch /data/misc_ce/0/pdw-google-recorder/paused` to
stop uploads, and a manual run is
`sh /data/adb/modules/pdw-google-recorder/bin/google-recorder-upload-android`.

## The screen as a Pixel memo starts

Zach (2026-11-19): when he starts a memo on the phone, take a screenshot so whoever
processes the memo can see what he was looking at, which may or may not be related.

- **Capture (phone, sysadmin repository).** The volume-up gesture
  (`pixel-volume-memo`) runs the screen timelapse loop's one-shot capture
  (`pixel-screen-timelapse/service.sh capture-now`) as it starts a recording, only
  when the screen was awake and unlocked. Recorder records on a hidden display, so the
  main screen is still Zach's app. The one-shot capture applies every timelapse
  privacy rule (Telegram, incognito, the `paused` switch) and writes an ordinary
  `phone-screenshot-<stamp>` moment with its tree.
- **Upload.** The capture runs `bin/screen-timelapse-upload-wake` of the
  `pdw-screen-timelapse` module (`ops/android/pdw-screen-timelapse/`), which leaves
  `due` in its state directory; the service runs the uploader 7 s later instead of at
  its five-minute floor. The Android wrapper passes `--settle-age 5s --no-tree-wait 5s`
  (the Mac's two- and ten-minute waits exist because it gzips its tree in place after
  the image; the phone renames each file into place whole, the tree first), so the
  frame and its card-number guard run within seconds, well before a memo's
  transcript lands.
- **Link.** `marts_voice_memos.start_screenshots` pairs each `google_recorder`
  recording with the newest frame of its `device` from 15 s before `recorded_at` to
  2 s after it. Stamps are whole seconds, and on the first live tests (2026-11-19)
  the gesture frame's stamp read 0.10-0.14 s after Recorder's `created_time`, so
  `seconds_before_start` can be slightly negative; Recorder is on its hidden display
  then. A later frame is never used. A memo
  started locked, with the screen off or from Recorder's own screen has no row and is
  processed exactly as before. The periodic frames alone often leave no frame in the
  seconds before a memo, which is why the gesture captures its own.
- **Consumer.** The Intelligence "Voice Memo Received" workflow's prompt tells its
  orchestrator to look the recording up there and open the image
  (`get_object(storage_file_id)`), as context only.
- The frame is screen timelapse data like any other: deleting it is
  `screen_timelapse.purge_moment`, and it never leaves the warehouse except to the
  agent reading it.

## Local Voice Memos Upload Scheduler

This Mac is intended to run the local Voice Memos uploader through a user LaunchAgent:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.voice-memos-upload`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.voice-memos-upload.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.voice-memos-upload.plist`
- Wrapper script: `bin/voice-memos-upload-launchd`
- Run cadence: on every change to `CloudRecordings.db-wal` or the Recordings directory
  (`WatchPaths`, 10 s `ThrottleInterval`), and every 300 seconds with `RunAtLoad` as the floor
- Command: `pdw ingest voice-memos --mode incremental` (native Go in the signed pdw binary; the wrapper runs nothing else — no uv, no Python)
- Main run log: `~/Library/Logs/personal-data-warehouse/voice-memos-upload.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/voice-memos-upload.heartbeat`
- Status helper: `bin/voice-memos-upload-status`

**A quiet Mac library reads `quiet`, not `late` (2026-11-11).** Since the Pixel replaced the
iPhone, new memos are Google Recorder recordings and a Mac memo is occasional, so
`apple_voice_memos` is usage-driven in `marts_ops.pipeline_health` (`freshness_escalates=False`):
past its 7-day interval the data age reads `quiet` and the uploader heartbeat colours the row.
That is a real detector: the uploader exits non-zero when a settled, nonempty memo in the
Recordings folder fails to upload, and a stopped LaunchAgent reads `late`/`stale` on run age.
What it cannot see is a memo iCloud never materializes on the Mac (deferred with exit 0).

Each run also performs the **enriched-title write-back**: memos that still carry an
app-assigned name ("New Recording N" / geocoded location names — detected by the
`0x1000` auto-named bit in `ZFLAGS`, or the literal `New Recording N` pattern for
pre-flag-era rows) are renamed in the Voice Memos app to the newest completed
`derived_voice_memos.enrichments` title. Hand-typed titles are never overwritten (the
gate is enforced at plan time and re-checked inside the write transaction). The rename
is a proper Core Data save against `CloudRecordings.db` by a small Swift helper
(`app/internal/uploaders/voicememos/macos/VoiceMemosWriteback.swift`, embedded in the pdw
binary and compiled on demand with `swiftc`, the same arrangement as the photos exporter;
driven by `writeback.go` + `storewriter.go`): the model comes from the store's own
`Z_MODELCACHE`, migration is disabled (incompatible future stores fail loudly), and the
save records persistent history under the author
`com.zachlatta.pdw.voice-memo-writeback`, which `voicememod` exports to CloudKit so the
rename syncs to all devices. Kill switch: `VOICE_MEMOS_WRITEBACK_ENABLED=0`. Manual
runs: `pdw ingest voice-memos --writeback-only [--writeback-dry-run] [--writeback-limit N]`,
`--no-writeback` for upload-only. Titles are fetched from the app's `/api/tools/sql`
endpoint with the same `PDW_API_URL`/`PDW_SECRET_TOKEN` the uploader already uses.

Use these commands when inspecting or repairing it:

```bash
bin/voice-memos-upload-status
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.voice-memos-upload
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.voice-memos-upload
tail -80 ~/Library/Logs/personal-data-warehouse/voice-memos-upload.run.log
cat ~/Library/Logs/personal-data-warehouse/voice-memos-upload.heartbeat
```

If the plist changes, reinstall it with:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.voice-memos-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.voice-memos-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.voice-memos-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.voice-memos-upload
```

Do not replace this with cron unless there is a specific reason. On current macOS, LaunchAgents
behave better for user-session jobs and are easier to inspect with `launchctl`.

If the run log shows `PermissionError: [Errno 1] Operation not permitted` for
`~/Library/Group Containers/group.com.apple.VoiceMemos.shared/Recordings`, the LaunchAgent is
loaded correctly but macOS Full Disk Access is blocking the background process. Grant Full Disk
Access to the executable chain used by the job: `/bin/zsh` and the `pdw` binary
(`~/.local/bin/pdw`). Nothing else is in the chain any more — no `uv`, no venv python, and
therefore no uv-python path drift to re-check. The grant survives `pdw update` because release
binaries are signed with a stable identity; if it breaks anyway, `codesign -d --verbose=2
~/.local/bin/pdw` must show `Identifier=com.zachlatta.pdw` (a local `go build` is ad-hoc signed
and does NOT inherit the grant — install a release with `pdw update --force`). Then kickstart
the LaunchAgent again.

## Android call recordings

`pdw ingest android-call-recordings` runs as root on Android and sends BCR audio/JSON
pairs from `Recordings/Calls` after both files settle for ten seconds. OGG/Opus is sent
unchanged; no codec switch or phone transcoding is needed. The signed resumable audio
and metadata endpoints use `android-call-recordings/inbox/`. The inbox sensor and resident
voice landing worker promote pairs into `base_android_call_recordings.recordings` only
after both stored objects exist. The base row keeps the BCR JSON verbatim in
`raw_metadata_json` under `bcr_raw_json`; parsed fields are copies.

Calls enter `marts_voice_memos.recordings` as `android_call_recordings`. All shared passes
apply: content-addressed AssemblyAI transcription, speaker segments, agent enrichment,
calendar matching, continuity and the external voice feed. The mart exposes
`call_metadata_json` to enrichment: direction, contacts, caller names and numbers are
evidence, not permission to invent identities. The existing voice timeline adapter emits
`self` events and `android_call_recordings` is a search alias for `transcript`.

`marts_ops.voice_memo_landing_health` measures calls from their end against 30 s p50.
`marts_ops.android_call_recordings_health` compares the uploader's newest finished call
with the newest landed call per device and fails after a five-minute gap, or a stale
uploader heartbeat while calls are pending. An empty local inventory means nothing is
pending, but only a run that worked can say so: see
[a failed run](pipeline-health/source-sla.md#a-failed-uploader-run-and-the-recording-detectors). The
recordings folder must exist: a run that finds none fails, and an empty one succeeds. Each run posts one
heartbeat with the uploader's resolved device and current inventory, including an empty
inventory after reaping. Before the first heartbeat there is no inventory verdict.

`ops/android/pdw-call-recordings/service.sh` waits for first unlock, watches the directory
with inotifyd (60 s event wakelock), and runs every five minutes as a floor. Credentials,
ledger and logs stay in root-only `/data/misc_ce/0/pdw-call-recordings`.
`bin/call-recordings-upload-android` invokes the sysadmin reaper after successful runs,
when installed. Only that reaper deletes local files after querying stored hash and size.
Neither uploader nor promotion tombstones missing files: `is_deleted` remains bigint 0
and the stored object remains available after phone cleanup.

## Android voicemails

Zach asked for the phone's voicemails on 2026-12-04. Android keeps them in the call log
provider, not in a folder: each visual voicemail is a row of
`/data/data/com.android.providers.contacts/databases/calllog.db` `calls` with `type = 4`
(`CallLog.Calls.VOICEMAIL_TYPE`), and its audio is the file the row's `_data` names in the
provider's `app_voicemail-data/`. On the Pixel the dialer is Google's Phone app
(`com.google.android.dialer`) over OMTP visual voicemail: AMR-NB (`audio/amr`) files, a
row reads `has_content = 1` once its audio is downloaded, and the dialer's own
transcription column is usually empty, so AssemblyAI transcribes them like every other
voice source.

`pdw ingest android-voicemails` runs as root on the phone, from the `pdw-voicemails` Magisk
module (`ops/android/pdw-voicemails/service.sh`, wrapper `bin/voicemails-upload-android`,
state and token in root-only `/data/misc_ce/0/pdw-voicemails`). It never opens the live
database: it copies `calllog.db` to its scratch directory, refuses a copy taken while the
provider's journal is non-empty, runs `quick_check` on the copy and reads that, three
attempts a run. Each voicemail whose audio the dialer has downloaded and that has not
changed for ten seconds goes through the shared paired-audio ledger and queue
(`recordingupload`): the AMR file unchanged plus a sidecar with the parsed fields and the
provider's row verbatim (`calllog_raw_json`, BLOB columns dropped). `recording_id` is
`<date ms>-<call log _id>`. A voicemail marked read, or transcribed later by the dialer,
sends a new sidecar only. A voicemail deleted on the phone is skipped and never
tombstoned. `inotifyd` on `app_voicemail-data` marks a run due (60 s wakelock) and the
loop runs every five minutes as the floor; read-state changes land on the floor run.

The app files both objects under `android-voicemails/inbox/`
(`/ingest/android-voicemails/audio/resumable`, `/ingest/android-voicemails/metadata`,
which NOTIFYs the voice landing worker), and `android_voicemails_drive_inbox_sensor` /
the worker promote them into `base_android_voicemails.voicemails`. From there they enter
`marts_voice_memos.recordings` as `android_voicemails`, with `call_metadata_json` carrying
`kind = 'voicemail'`, `direction = 'in'` and the caller's number and cached contact name,
and every shared pass applies: content-addressed transcription, enrichment (prompt v13
tells the agent a voicemail is the caller alone and to title it Voicemail from the
caller), continuity, the external voice feed. The one voice timeline adapter emits a
voicemail as priority `direct` with the caller as `actor` (contact name, else number,
else `unknown caller`); every other voice recording stays `self`. Changing those two
expressions re-walks the voice adapter's rows once (a small source).
A re-downloaded voicemail (new call log id, same bytes) is the same recording in the mart.

Voicemails are not in `marts_ops.voice_memo_landing_health`'s 30 s target: when a message
reaches the phone is the carrier's leg. `marts_ops.android_voicemails_health` is the C11
detector: the uploader's newest settled voicemail per device (`newest_finished_at` on its
heartbeat, the message's time plus its length) against the newest one landed. A device
whose last run failed reads `failing`
([a failed run](pipeline-health/source-sla.md#a-failed-uploader-run-and-the-recording-detectors)); one
whose last successful run reported no voicemail reads `ok`. Once it has reported one, the row
reads `failing` when that heartbeat is more than 30 minutes old (whether or not anything
is pending), or when the reported voicemail is more than five minutes old and newer than
anything landed. In
`marts_ops.pipeline_health` the source is usage-driven (`freshness_escalates=False`,
14-day interval): voicemails arrive irregularly, with gaps of days, so a quiet stretch
reads `quiet` and the heartbeat colours the row.

On the phone (`ssh pichu`): logs and heartbeat in `/data/misc_ce/0/pdw-voicemails/logs/`,
`touch /data/misc_ce/0/pdw-voicemails/paused` to stop uploads, and a manual run is
`sh /data/adb/modules/pdw-voicemails/bin/voicemails-upload-android`.

Deploying the module touches four files in a private repo (the phone's host-ops
repository, where the other Pixel module installers live), all of which must change
together:

- `scripts/install-pixel-voicemails-upload`, the installer (modelled on
  `install-pixel-call-recordings-upload`, without the reaper): it assembles the module
  from this repository's `ops/android/pdw-voicemails/` and `bin/` files plus the release
  linux/arm64 `pdw`, and writes the root-only state directory with the pdw config and
  `.env`. The release must include `pdw ingest android-voicemails`, so deploy the app and
  publish the release first.
- `scripts/pichu-pdw-flows`: `pdw-voicemails` in `KNOWN_MODULES`, or the flow audit
  reports it as an unknown module.
- `pichu/security-baseline/magisk-modules.txt`: the module's entry with the first 16 hex
  of `sha256sum ops/android/pdw-voicemails/service.sh`, or the weekly security audit
  reports it as new. A change to `service.sh` changes that hash.
- `scripts/pixel-baseline`: a voicemails section (supervisor running, `paused`, last
  run's exit code).

## External voice-memo feed

`/external-feeds` in the web app manages dedicated read-only keys for
`GET /api/external-feeds/voice-memos`. See [access tokens](access-tokens.md#external-feeds)
for authentication, polling and pagination. This reads the unified recordings mart,
so all voice sources share its deduplication and resolved contents. Eligibility
requires completed transcription AND current completed recording enrichment
(`enriched_at >= transcribed_at`), a nonempty
transcript, a nondeleted recording, and a recording timestamp in the last 48 hours.
One case does not wait for enrichment: a Google Recorder or Apple Voice Memos memo with
exactly one speaker label is listed once transcribed, with its raw transcript, source title
and NULL enrichment fields, then delivered again when enriched.
Calendar matching is part of recording enrichment: an unmatched outcome is eligible.
Session continuity and merged-session enrichment are separate passes and do not
hold back individual recordings; a later recording can change a session's membership.
A consumer may therefore receive parts of a stopped-and-restarted memo separately.
A new transcription hides the old enrichment until re-enrichment completes (a one-speaker
memo re-qualifies at once, with its new raw transcript and no enrichment).
When it re-qualifies, the memo is delivered again at a new cursor position;
consumers should upsert/deduplicate by `(source, account, recording_id)`.
Disappearing or aged-out memos produce no deletion notices or tombstones.
Use `next_cursor` as `?since=` to read new arrivals without skipping recordings
when new enrichments land between pages. This is a recording feed, not a merged-session feed.
